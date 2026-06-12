"""Django admin registrations for ops triage of raw events, entities, and dead-letters."""

from django.contrib import admin

from .models import (Entity, EntityIdentifier, NormalizedEvent,
                     RawWebhookEvent, Vendor)


@admin.register(Vendor)
class VendorAdmin(admin.ModelAdmin):
    list_display = ("slug", "name", "created_at")
    search_fields = ("slug", "name")
    readonly_fields = ("created_at",)
    ordering = ("slug",)


@admin.register(RawWebhookEvent)
class RawWebhookEventAdmin(admin.ModelAdmin):
    list_display = ("id", "vendor", "status", "attempts", "received_at")
    list_filter = ("status", "vendor")
    search_fields = ("vendor", "idempotency_key")
    readonly_fields = ("id", "received_at", "raw_payload")
    ordering = ("-received_at",)


class EntityIdentifierInline(admin.TabularInline):
    model = EntityIdentifier
    extra = 0
    readonly_fields = ("kind", "value")


class NormalizedEventInline(admin.TabularInline):
    model = NormalizedEvent
    extra = 0
    readonly_fields = (
        "event_type",
        "canonical_state",
        "event_at",
        "confidence",
        "is_anomalous",
    )
    ordering = ("event_at",)


@admin.register(Entity)
class EntityAdmin(admin.ModelAdmin):
    list_display = (
        "id",
        "entity_type",
        "current_state",
        "current_state_at",
        "last_updated",
    )
    list_filter = ("entity_type", "current_state")
    readonly_fields = ("id", "first_seen", "last_updated")
    inlines = [EntityIdentifierInline, NormalizedEventInline]


@admin.register(NormalizedEvent)
class NormalizedEventAdmin(admin.ModelAdmin):
    list_display = (
        "id",
        "event_type",
        "canonical_state",
        "event_at",
        "confidence",
        "is_anomalous",
    )
    list_filter = ("event_type", "canonical_state", "is_anomalous")
    readonly_fields = ("id", "raw_event", "entity", "extracted")
    ordering = ("-event_at",)
