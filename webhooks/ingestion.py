"""Synchronous ingestion helpers — fast path, no LLM calls.

Vendor must be registered before ingestion (enforced at the view layer).
The idempotency key is always SHA-256 of the canonical (sorted-keys) JSON,
so any arbitrary payload is deduplicated correctly on exact retransmission
regardless of key order in the body.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from django.db import IntegrityError, transaction

from .models import RawWebhookEvent
from .selectors import RawWebhookEventSelector
from .services import RawWebhookEventService


def _content_hash(payload: dict[str, Any]) -> str:
    """SHA-256 of the payload with keys sorted recursively."""
    canonical = json.dumps(
        payload, sort_keys=True, ensure_ascii=False, separators=(",", ":")
    )
    return hashlib.sha256(canonical.encode()).hexdigest()


def ingest_payload(
    payload: dict[str, Any],
    vendor: str,
) -> tuple[RawWebhookEvent, bool]:
    """Persist a raw webhook event with Layer-1 duplicate detection.

    Returns (raw_event, created).  When created=False the original row is
    returned so the caller can echo its UUID back to the vendor (idempotent 202).
    """
    key = _content_hash(payload)

    try:
        with transaction.atomic():
            event = RawWebhookEventService.create(vendor, key, payload)
        return event, True
    except IntegrityError:
        event = RawWebhookEventSelector.get_by_vendor_key(vendor, key)
        return event, False
