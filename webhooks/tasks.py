"""Celery tasks for the asynchronous processing plane."""

from __future__ import annotations

import logging
from typing import Any, Optional

from celery import shared_task
from django.conf import settings
from django.db import IntegrityError, transaction

from .models import RawStatus, RawWebhookEvent
from .normalizer import NormalizationError, get_normalizer
from .schemas import CanonicalEvent, CanonicalState
from .selectors import (EntityIdentifierSelector, EntitySelector,
                        NormalizedEventSelector, RawWebhookEventSelector)
from .services import (EntityIdentifierService, EntityService,
                       NormalizedEventService, RawWebhookEventService)
from .state_machine import compute_current_state, is_transition_valid

logger = logging.getLogger(__name__)

_RETRY_BACKOFF = 5
_RETRY_BACKOFF_MAX = 60
_MAX_TASK_RETRIES = 3


@shared_task(
    bind=True,
    acks_late=True,
    max_retries=_MAX_TASK_RETRIES,
    default_retry_delay=_RETRY_BACKOFF,
)
def process_webhook_event(self, raw_event_id: str) -> dict[str, Any]:
    """Classify, normalize and persist a single raw webhook event."""
    try:
        raw = RawWebhookEventSelector.get_by_id(raw_event_id)
    except RawWebhookEvent.DoesNotExist:
        logger.error("process_webhook_event: raw event %s not found", raw_event_id)
        return {"status": "not_found", "id": raw_event_id}

    if raw.status == RawStatus.PROCESSED:
        logger.info(
            "process_webhook_event: %s already processed, skipping", raw_event_id
        )
        return {"status": "already_processed", "id": raw_event_id}

    RawWebhookEventService.mark_processing(raw)

    try:
        canonical = _normalize(raw)
        result = _persist(raw, canonical)
        RawWebhookEventService.mark_processed(raw)
        return {"status": "processed", "id": raw_event_id, **result}

    except NormalizationError as exc:
        logger.error(
            "process_webhook_event: normalization failed for %s: %s", raw_event_id, exc
        )
        RawWebhookEventService.mark_dead_letter(raw, str(exc))
        return {"status": "dead_letter", "id": raw_event_id, "error": str(exc)}

    except Exception as exc:
        logger.warning(
            "process_webhook_event: transient failure %s (attempt %d): %s",
            raw_event_id,
            raw.attempts,
            exc,
        )
        RawWebhookEventService.reset_to_received(raw)
        raise self.retry(
            exc=exc,
            countdown=min(
                _RETRY_BACKOFF * (2 ** (self.request.retries)), _RETRY_BACKOFF_MAX
            ),
        )


def _normalize(raw: RawWebhookEvent) -> CanonicalEvent:
    return get_normalizer().normalize(raw.raw_payload)


@transaction.atomic
def _persist(raw: RawWebhookEvent, canonical: CanonicalEvent) -> dict[str, Any]:
    """Resolve entity, persist NormalizedEvent, recompute projection."""
    entity = None
    if canonical.event_type != "UNCLASSIFIED":
        entity = _resolve_or_create_entity(canonical)

    event_state_val = (
        canonical.canonical_state.value if canonical.canonical_state else None
    )

    try:
        with transaction.atomic():
            norm = NormalizedEventService.create(
                raw_event=raw,
                entity=entity,
                event_type=canonical.event_type,
                canonical_state=event_state_val,
                event_at=canonical.event_at,
                confidence=canonical.confidence,
                extracted=canonical.model_dump(mode="json"),
                llm_model=settings.LLM_MODEL,
            )
    except IntegrityError:
        logger.info(
            "_persist: semantic duplicate for entity %s state %s at %s – skipping",
            entity.id if entity else None,
            event_state_val,
            canonical.event_at,
        )
        return {"entity_id": str(entity.id) if entity else None, "deduped": True}

    if entity:
        _reproject_entity(entity)

    return {
        "entity_id": str(entity.id) if entity else None,
        "normalized_event_id": str(norm.id),
        "event_type": canonical.event_type,
        "canonical_state": event_state_val,
    }


def _resolve_or_create_entity(canonical: CanonicalEvent):
    entity_type = canonical.event_type

    for ident in canonical.identifiers:
        try:
            ei = EntityIdentifierSelector.get_by_kind_value(ident.kind, ident.value)
            if ei.entity.entity_type == entity_type:
                entity = EntitySelector.get_by_id_for_update(str(ei.entity_id))
                _register_identifiers(entity, canonical)
                return entity
        except Exception:
            continue

    entity = EntityService.create(entity_type)
    _register_identifiers(entity, canonical)
    return entity


def _register_identifiers(entity, canonical: CanonicalEvent) -> None:
    for ident in canonical.identifiers:
        EntityIdentifierService.get_or_create(ident.kind, ident.value, entity)


def _reproject_entity(entity) -> None:
    events = NormalizedEventSelector.get_events_for_projection(entity)

    state_times = [
        (CanonicalState(state), event_at) for _, state, event_at in events if state
    ]
    result = compute_current_state(entity.entity_type, state_times)

    if result:
        new_state, new_state_at = result
        EntityService.update_state(
            entity, new_state.value if new_state else None, new_state_at
        )
    else:
        EntityService.update_state(entity, None, None)

    prev_state: Optional[CanonicalState] = None
    for event_id, state_str, _ in events:
        state = CanonicalState(state_str)
        anomalous = not is_transition_valid(entity.entity_type, prev_state, state)
        NormalizedEventService.update_anomalous(event_id, anomalous)
        if not anomalous:
            prev_state = state
