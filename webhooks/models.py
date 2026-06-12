"""Django ORM models for the webhook ingestion service."""

import uuid

from django.db import models


class Vendor(models.Model):
    """A registered webhook source.

    Vendors must be registered before they can ingest payloads.
    The slug is the stable identifier used in the URL path.
    """

    slug = models.SlugField(max_length=64, unique=True)
    name = models.CharField(max_length=255)
    description = models.TextField(blank=True, default="")
    created_at = models.DateTimeField(auto_now_add=True)

    def __str__(self) -> str:
        return self.slug


class RawStatus(models.TextChoices):
    RECEIVED = "RECEIVED", "Received"
    PROCESSING = "PROCESSING", "Processing"
    PROCESSED = "PROCESSED", "Processed"
    DEAD_LETTER = "DEAD_LETTER", "Dead Letter"


class RawWebhookEvent(models.Model):
    """Immutable store of every inbound vendor payload.

    Persisted before the 202 ack is sent.  Never mutated after insert except
    to advance *status* and record *error*.

    Layer-1 dedup: unique(vendor, idempotency_key) where idempotency_key is
    SHA-256 of the canonical (sorted-keys) JSON.  Exact retransmissions of the
    same payload produce the same hash and are silently deduplicated.
    """

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    received_at = models.DateTimeField(auto_now_add=True, db_index=True)
    vendor = models.CharField(max_length=64, db_index=True)
    idempotency_key = models.CharField(max_length=64)  # SHA-256 hex digest
    raw_payload = models.JSONField()
    status = models.CharField(
        max_length=16,
        choices=RawStatus.choices,
        default=RawStatus.RECEIVED,
        db_index=True,
    )
    attempts = models.PositiveSmallIntegerField(default=0)
    error = models.TextField(blank=True, default="")

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["vendor", "idempotency_key"],
                name="uniq_transport_dedup",
            ),
        ]

    def __str__(self) -> str:
        return f"RawWebhookEvent({self.vendor}, {self.idempotency_key[:12]}…, {self.status})"


class Entity(models.Model):
    """A logical business entity: a single shipment or invoice lifecycle."""

    class EntityType(models.TextChoices):
        SHIPMENT = "SHIPMENT", "Shipment"
        INVOICE = "INVOICE", "Invoice"

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    entity_type = models.CharField(
        max_length=16, choices=EntityType.choices, db_index=True
    )
    current_state = models.CharField(max_length=32, null=True, blank=True)
    current_state_at = models.DateTimeField(null=True, blank=True)
    first_seen = models.DateTimeField(auto_now_add=True)
    last_updated = models.DateTimeField(auto_now=True)
    attributes = models.JSONField(default=dict)

    def __str__(self) -> str:
        return f"Entity({self.entity_type}, {self.current_state}, id={self.id})"


class EntityIdentifier(models.Model):
    """Business identifier index used for entity resolution."""

    class Kind(models.TextChoices):
        BILL_OF_LADING = "BILL_OF_LADING", "Bill of Lading"
        CONTAINER = "CONTAINER", "Container"
        INVOICE_DOC_REF = "INVOICE_DOC_REF", "Invoice Doc Ref"
        OTHER = "OTHER", "Other"

    entity = models.ForeignKey(
        Entity, on_delete=models.CASCADE, related_name="identifiers"
    )
    kind = models.CharField(max_length=32, choices=Kind.choices)
    value = models.CharField(max_length=128, db_index=True)

    class Meta:
        constraints = [
            models.UniqueConstraint(fields=["kind", "value"], name="uniq_identifier"),
        ]

    def __str__(self) -> str:
        return f"{self.kind}:{self.value}"


class NormalizedEvent(models.Model):
    """Post-LLM normalized record for one RawWebhookEvent.

    Layer-2 semantic dedup: unique(entity, canonical_state, event_at) collapses
    logically-identical events whose payload differed enough to slip through
    Layer-1 (e.g. vendor injected a nonce).
    """

    id = models.UUIDField(primary_key=True, default=uuid.uuid4, editable=False)
    raw_event = models.OneToOneField(
        RawWebhookEvent, on_delete=models.CASCADE, related_name="normalized"
    )
    entity = models.ForeignKey(
        Entity, null=True, blank=True, on_delete=models.SET_NULL, related_name="events"
    )
    event_type = models.CharField(max_length=16, db_index=True)
    canonical_state = models.CharField(max_length=32, null=True, blank=True)
    event_at = models.DateTimeField(db_index=True)
    confidence = models.FloatField()
    is_anomalous = models.BooleanField(default=False)
    extracted = models.JSONField()
    llm_model = models.CharField(max_length=64)

    class Meta:
        constraints = [
            models.UniqueConstraint(
                fields=["entity", "canonical_state", "event_at"],
                name="uniq_semantic_dedup",
            ),
        ]
        ordering = ["event_at"]

    def __str__(self) -> str:
        return (
            f"NormalizedEvent({self.event_type}, {self.canonical_state}, "
            f"{self.event_at.isoformat() if self.event_at else '?'})"
        )
