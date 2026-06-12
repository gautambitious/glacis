"""Write database access — services own all mutations.

One class per model; all methods are classmethods so callers never instantiate.
Transaction management stays with the caller — service methods do not wrap
themselves in atomic blocks so the caller controls savepoint boundaries.
"""

from __future__ import annotations

from typing import Any

from .models import (Entity, EntityIdentifier, NormalizedEvent, RawStatus,
                     RawWebhookEvent, Vendor)


class VendorService:
    @classmethod
    def create(cls, slug: str, name: str, description: str = "") -> Vendor:
        return Vendor.objects.create(slug=slug, name=name, description=description)


class RawWebhookEventService:
    @classmethod
    def create(
        cls, vendor: str, idempotency_key: str, raw_payload: dict[str, Any]
    ) -> RawWebhookEvent:
        return RawWebhookEvent.objects.create(
            vendor=vendor,
            idempotency_key=idempotency_key,
            raw_payload=raw_payload,
        )

    @classmethod
    def mark_processing(cls, raw: RawWebhookEvent) -> None:
        raw.status = RawStatus.PROCESSING
        raw.attempts += 1
        raw.save(update_fields=["status", "attempts"])

    @classmethod
    def mark_processed(cls, raw: RawWebhookEvent) -> None:
        raw.status = RawStatus.PROCESSED
        raw.save(update_fields=["status"])

    @classmethod
    def mark_dead_letter(cls, raw: RawWebhookEvent, error: str) -> None:
        raw.status = RawStatus.DEAD_LETTER
        raw.error = error
        raw.save(update_fields=["status", "error"])

    @classmethod
    def reset_to_received(cls, raw: RawWebhookEvent) -> None:
        raw.status = RawStatus.RECEIVED
        raw.save(update_fields=["status"])


class EntityService:
    @classmethod
    def create(cls, entity_type: str) -> Entity:
        return Entity.objects.create(entity_type=entity_type, attributes={})

    @classmethod
    def update_state(cls, entity: Entity, state: str | None, state_at: Any) -> None:
        entity.current_state = state
        entity.current_state_at = state_at
        entity.save(update_fields=["current_state", "current_state_at", "last_updated"])


class EntityIdentifierService:
    @classmethod
    def get_or_create(
        cls, kind: str, value: str, entity: Entity
    ) -> tuple[EntityIdentifier, bool]:
        return EntityIdentifier.objects.get_or_create(
            kind=kind,
            value=value,
            defaults={"entity": entity},
        )


class NormalizedEventService:
    @classmethod
    def create(
        cls,
        *,
        raw_event: RawWebhookEvent,
        entity: Entity | None,
        event_type: str,
        canonical_state: str | None,
        event_at: Any,
        confidence: float,
        extracted: dict[str, Any],
        llm_model: str,
    ) -> NormalizedEvent:
        return NormalizedEvent.objects.create(
            raw_event=raw_event,
            entity=entity,
            event_type=event_type,
            canonical_state=canonical_state,
            event_at=event_at,
            confidence=confidence,
            extracted=extracted,
            llm_model=llm_model,
        )

    @classmethod
    def update_anomalous(cls, event_id: Any, is_anomalous: bool) -> None:
        NormalizedEvent.objects.filter(id=event_id).update(is_anomalous=is_anomalous)
