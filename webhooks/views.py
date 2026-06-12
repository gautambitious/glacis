"""DRF views for the webhook ingestion service."""

from __future__ import annotations

import json
import logging
import re
from typing import Any

from drf_spectacular.utils import (OpenApiExample, OpenApiParameter,
                                   OpenApiResponse, OpenApiTypes,
                                   extend_schema, inline_serializer)
from rest_framework import serializers, status
from rest_framework.decorators import api_view
from rest_framework.request import Request
from rest_framework.response import Response

from .ingestion import ingest_payload
from .models import Entity, NormalizedEvent, RawWebhookEvent, Vendor
from .selectors import (EntityIdentifierSelector, EntitySelector,
                        NormalizedEventSelector, RawWebhookEventSelector,
                        VendorSelector)
from .services import VendorService
from .tasks import process_webhook_event

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Schema stubs (used by drf-spectacular only)
# ---------------------------------------------------------------------------

_VendorResponse = inline_serializer(
    name="VendorResponse",
    fields={
        "slug": serializers.SlugField(),
        "name": serializers.CharField(),
        "description": serializers.CharField(),
        "created_at": serializers.DateTimeField(),
    },
)

_VendorRequest = inline_serializer(
    name="VendorRequest",
    fields={
        "slug": serializers.SlugField(
            help_text="URL-safe identifier, e.g. 'maersk' or 'globalfreightpay'"
        ),
        "name": serializers.CharField(help_text="Human-readable display name"),
        "description": serializers.CharField(
            required=False, help_text="Optional notes"
        ),
    },
)

_IngestResponse = inline_serializer(
    name="IngestResponse",
    fields={
        "id": serializers.UUIDField(help_text="Raw event UUID — echo this on retries"),
        "status": serializers.CharField(help_text="Always 'accepted'"),
    },
)

_ErrorResponse = inline_serializer(
    name="ErrorResponse",
    fields={"error": serializers.CharField()},
)

_EntityResponse = inline_serializer(
    name="EntityResponse",
    fields={
        "id": serializers.UUIDField(),
        "entity_type": serializers.ChoiceField(choices=["SHIPMENT", "INVOICE"]),
        "current_state": serializers.CharField(allow_null=True),
        "current_state_at": serializers.DateTimeField(allow_null=True),
        "first_seen": serializers.DateTimeField(),
        "last_updated": serializers.DateTimeField(),
        "attributes": serializers.DictField(),
        "identifiers": serializers.ListField(child=serializers.DictField()),
        "timeline": serializers.ListField(child=serializers.DictField()),
    },
)

_EventResponse = inline_serializer(
    name="EventResponse",
    fields={
        "id": serializers.UUIDField(),
        "vendor": serializers.CharField(),
        "received_at": serializers.DateTimeField(),
        "status": serializers.ChoiceField(
            choices=["RECEIVED", "PROCESSING", "PROCESSED", "DEAD_LETTER"]
        ),
        "attempts": serializers.IntegerField(),
        "error": serializers.CharField(allow_null=True),
        "raw_payload": serializers.DictField(),
        "normalized": serializers.DictField(allow_null=True),
    },
)


# ---------------------------------------------------------------------------
# Vendor registration
# ---------------------------------------------------------------------------


@extend_schema(
    operation_id="list_vendors",
    summary="List registered vendors",
    responses={
        200: OpenApiResponse(response=_VendorResponse, description="Vendor list")
    },
    tags=["Vendors"],
)
@extend_schema(
    methods=["POST"],
    operation_id="register_vendor",
    summary="Register a new webhook vendor",
    request=_VendorRequest,
    responses={
        201: OpenApiResponse(response=_VendorResponse, description="Vendor registered"),
        400: OpenApiResponse(
            response=_ErrorResponse, description="Invalid slug or missing fields"
        ),
        409: OpenApiResponse(
            response=_ErrorResponse, description="Slug already registered"
        ),
    },
    examples=[
        OpenApiExample(
            "Register Maersk",
            value={
                "slug": "maersk",
                "name": "Maersk Line",
                "description": "Container shipping webhooks",
            },
            request_only=True,
        ),
    ],
    tags=["Vendors"],
)
@api_view(["GET", "POST"])
def vendor_list(request: Request) -> Response:
    """List all registered vendors or register a new one."""
    if request.method == "GET":
        vendors = VendorSelector.list_all().values(
            "slug", "name", "description", "created_at"
        )
        return Response(list(vendors))

    # POST — register new vendor
    body: dict[str, Any] = request.data  # type: ignore[assignment]
    slug = str(body.get("slug", "")).strip()
    name = str(body.get("name", "")).strip()
    description = str(body.get("description", ""))

    if not slug or not name:
        return Response(
            {"error": "slug and name are required"}, status=status.HTTP_400_BAD_REQUEST
        )

    if not re.fullmatch(r"[a-zA-Z0-9_-]+", slug):
        return Response(
            {
                "error": "slug may only contain letters, numbers, hyphens, and underscores"
            },
            status=status.HTTP_400_BAD_REQUEST,
        )

    if len(slug) > 64:
        return Response(
            {"error": "slug must be 64 characters or fewer"},
            status=status.HTTP_400_BAD_REQUEST,
        )

    if VendorSelector.exists(slug):
        return Response(
            {"error": f"vendor '{slug}' is already registered"},
            status=status.HTTP_409_CONFLICT,
        )

    vendor = VendorService.create(slug, name, description)
    logger.info("VENDOR REGISTERED  slug=%s  name=%s", vendor.slug, vendor.name)
    return Response(
        {
            "slug": vendor.slug,
            "name": vendor.name,
            "description": vendor.description,
            "created_at": vendor.created_at,
        },
        status=status.HTTP_201_CREATED,
    )


@extend_schema(
    operation_id="get_vendor",
    summary="Get a registered vendor",
    parameters=[
        OpenApiParameter("slug", location=OpenApiParameter.PATH, type=OpenApiTypes.STR),
    ],
    responses={
        200: OpenApiResponse(response=_VendorResponse, description="Vendor found"),
        404: OpenApiResponse(response=_ErrorResponse, description="Vendor not found"),
    },
    tags=["Vendors"],
)
@api_view(["GET"])
def vendor_detail(request: Request, slug: str) -> Response:
    """Get details for a single registered vendor."""
    try:
        v = VendorSelector.get_by_slug(slug)
    except Vendor.DoesNotExist:
        return Response({"error": "Vendor not found"}, status=status.HTTP_404_NOT_FOUND)
    return Response(
        {
            "slug": v.slug,
            "name": v.name,
            "description": v.description,
            "created_at": v.created_at,
        }
    )


# ---------------------------------------------------------------------------
# Ingestion
# ---------------------------------------------------------------------------


@extend_schema(
    operation_id="ingest_webhook",
    summary="Ingest a vendor webhook payload",
    description=(
        "Accepts **any** JSON body and returns `202 Accepted` in < 50 ms.  "
        "The vendor slug must be registered via `POST /v1/vendors/` first.\n\n"
        "**Idempotency:** the payload is hashed (SHA-256 of sorted keys) so "
        "re-posting the same body returns `202` with the original event UUID — "
        "no duplicate processing occurs regardless of key order."
    ),
    parameters=[
        OpenApiParameter(
            "vendor",
            location=OpenApiParameter.PATH,
            required=True,
            type=OpenApiTypes.STR,
            description="Registered vendor slug, e.g. `maersk`.",
        ),
    ],
    request=OpenApiTypes.OBJECT,
    responses={
        202: OpenApiResponse(response=_IngestResponse, description="Payload accepted"),
        400: OpenApiResponse(
            response=_ErrorResponse, description="Body is not valid JSON"
        ),
        404: OpenApiResponse(
            response=_ErrorResponse, description="Vendor not registered"
        ),
    },
    examples=[
        OpenApiExample(
            "Maersk gate-in",
            value={
                "carrier_scac": "MAEU",
                "event_msg_id": "MAEU-EVT-2026-04-19-0042",
                "transport_doc": {"type": "MBL", "number": "MAEU240498712"},
                "container": "MSKU7748112",
                "milestone": "Full container received at origin terminal",
                "milestone_at": "2026-04-19T11:15:00+08:00",
                "port": {"code": "CNSHA", "name": "Shanghai"},
            },
            request_only=True,
        ),
        OpenApiExample(
            "202 Accepted",
            value={"id": "3fa85f64-5717-4562-b3fc-2c963f66afa6", "status": "accepted"},
            response_only=True,
            status_codes=["202"],
        ),
    ],
    tags=["Ingestion"],
)
@api_view(["POST"])
def ingest_webhook(request: Request, vendor: str) -> Response:
    """Ingest endpoint — vendor slug must be registered."""
    if not VendorSelector.exists(vendor):
        return Response(
            {"error": f"vendor '{vendor}' is not registered — POST /v1/vendors/ first"},
            status=status.HTTP_404_NOT_FOUND,
        )

    try:
        payload = (
            request.data if isinstance(request.data, dict) else json.loads(request.body)
        )
    except (json.JSONDecodeError, Exception):
        return Response(
            {"error": "Request body must be valid JSON"},
            status=status.HTTP_400_BAD_REQUEST,
        )

    raw_event, created = ingest_payload(payload, vendor=vendor)

    if created:
        logger.info(
            "RAW SAVED   raw_event=%s vendor=%s  (enqueuing…)", raw_event.id, vendor
        )
        try:
            result = process_webhook_event.delay(str(raw_event.id))  # type: ignore[operator]
            logger.info(
                "ENQUEUED    raw_event=%s  celery_task=%s", raw_event.id, result.id
            )
        except Exception as exc:
            logger.error(
                "ENQUEUE FAILED  raw_event=%s  error=%s  (raw payload safe, replay when broker is up)",
                raw_event.id,
                exc,
            )
    else:
        logger.debug(
            "DUPLICATE   raw_event=%s vendor=%s  (skipped)", raw_event.id, vendor
        )

    return Response(
        {"id": str(raw_event.id), "status": "accepted"}, status=status.HTTP_202_ACCEPTED
    )


# ---------------------------------------------------------------------------
# Debug / ops endpoints
# ---------------------------------------------------------------------------


@extend_schema(
    operation_id="get_entity",
    summary="Get entity state and event timeline",
    parameters=[
        OpenApiParameter(
            "entity_id", location=OpenApiParameter.PATH, type=OpenApiTypes.UUID
        ),
    ],
    responses={
        200: OpenApiResponse(response=_EntityResponse, description="Entity found"),
        404: OpenApiResponse(response=_ErrorResponse, description="Entity not found"),
    },
    tags=["Entities & Events"],
)
@api_view(["GET"])
def get_entity(request: Request, entity_id: str) -> Response:
    """Return an entity's current state and its ordered event timeline."""
    try:
        entity = EntitySelector.get_by_id(entity_id)
    except Entity.DoesNotExist:
        return Response({"error": "Entity not found"}, status=status.HTTP_404_NOT_FOUND)

    events = NormalizedEventSelector.get_timeline_for_entity(entity)

    return Response(
        {
            "id": str(entity.id),
            "entity_type": entity.entity_type,
            "current_state": entity.current_state,
            "current_state_at": entity.current_state_at,
            "first_seen": entity.first_seen,
            "last_updated": entity.last_updated,
            "attributes": entity.attributes,
            "identifiers": EntityIdentifierSelector.list_for_entity(entity),
            "timeline": [
                {**e, "id": str(e["id"]), "event_at": e["event_at"].isoformat()}
                for e in events
            ],
        }
    )


@extend_schema(
    operation_id="get_event",
    summary="Get raw and normalized data for one webhook event",
    parameters=[
        OpenApiParameter(
            "event_id", location=OpenApiParameter.PATH, type=OpenApiTypes.UUID
        ),
    ],
    responses={
        200: OpenApiResponse(response=_EventResponse, description="Event found"),
        404: OpenApiResponse(response=_ErrorResponse, description="Event not found"),
    },
    tags=["Entities & Events"],
)
@api_view(["GET"])
def get_event(request: Request, event_id: str) -> Response:
    """Return the raw + normalized data for a single webhook event."""
    try:
        raw = RawWebhookEventSelector.get_by_id(event_id)
    except RawWebhookEvent.DoesNotExist:
        return Response({"error": "Event not found"}, status=status.HTTP_404_NOT_FOUND)

    normalized = None
    try:
        norm = NormalizedEventSelector.get_by_raw_event(raw)
        normalized = {
            "id": str(norm.id),
            "entity_id": str(norm.entity_id) if norm.entity_id else None,  # type: ignore[attr-defined]
            "event_type": norm.event_type,
            "canonical_state": norm.canonical_state,
            "event_at": norm.event_at.isoformat(),
            "confidence": norm.confidence,
            "is_anomalous": norm.is_anomalous,
            "extracted": norm.extracted,
            "llm_model": norm.llm_model,
        }
    except NormalizedEvent.DoesNotExist:
        pass

    return Response(
        {
            "id": str(raw.id),
            "vendor": raw.vendor,
            "received_at": raw.received_at.isoformat(),
            "status": raw.status,
            "attempts": raw.attempts,
            "error": raw.error or None,
            "raw_payload": raw.raw_payload,
            "normalized": normalized,
        }
    )
