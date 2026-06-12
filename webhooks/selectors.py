"""Read-only database access — selectors return model instances or querysets.

One class per model; all methods are classmethods so callers never instantiate.
"""

from __future__ import annotations

from django.db.models import QuerySet

from .models import (Entity, EntityIdentifier, NormalizedEvent,
                     RawWebhookEvent, Vendor)


class VendorSelector:
    @classmethod
    def exists(cls, slug: str) -> bool:
        return Vendor.objects.filter(slug=slug).exists()

    @classmethod
    def get_by_slug(cls, slug: str) -> Vendor:
        return Vendor.objects.get(slug=slug)

    @classmethod
    def list_all(cls) -> QuerySet[Vendor]:
        return Vendor.objects.order_by("slug")


class RawWebhookEventSelector:
    @classmethod
    def get_by_id(cls, event_id: str) -> RawWebhookEvent:
        return RawWebhookEvent.objects.get(id=event_id)

    @classmethod
    def get_by_vendor_key(cls, vendor: str, idempotency_key: str) -> RawWebhookEvent:
        return RawWebhookEvent.objects.get(
            vendor=vendor, idempotency_key=idempotency_key
        )


class EntitySelector:
    @classmethod
    def get_by_id(cls, entity_id: str) -> Entity:
        return Entity.objects.prefetch_related("identifiers", "events").get(
            id=entity_id
        )

    @classmethod
    def get_by_id_for_update(cls, entity_id: str) -> Entity:
        return Entity.objects.select_for_update().get(id=entity_id)


class EntityIdentifierSelector:
    @classmethod
    def get_by_kind_value(cls, kind: str, value: str) -> EntityIdentifier:
        return EntityIdentifier.objects.select_related("entity").get(
            kind=kind, value=value
        )

    @classmethod
    def list_for_entity(cls, entity: Entity) -> list[dict]:
        return list(entity.identifiers.values("kind", "value"))


class NormalizedEventSelector:
    @classmethod
    def get_by_raw_event(cls, raw_event: RawWebhookEvent) -> NormalizedEvent:
        return raw_event.normalized  # raises NormalizedEvent.DoesNotExist if absent

    @classmethod
    def get_timeline_for_entity(cls, entity: Entity) -> QuerySet:
        return entity.events.order_by("event_at").values(
            "id",
            "event_type",
            "canonical_state",
            "event_at",
            "confidence",
            "is_anomalous",
            "llm_model",
        )

    @classmethod
    def get_events_for_projection(cls, entity: Entity) -> list[tuple]:
        return list(
            NormalizedEvent.objects.filter(entity=entity)
            .exclude(canonical_state__isnull=True)
            .order_by("event_at")
            .values_list("id", "canonical_state", "event_at")
        )
