"""Test suite for the AI Webhook Ingestion Service."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from unittest.mock import MagicMock, patch

from django.test import TestCase
from rest_framework.test import APIClient

from .ingestion import _content_hash, ingest_payload
from .models import (Entity, EntityIdentifier, NormalizedEvent, RawStatus,
                     RawWebhookEvent, Vendor)
from .normalizer import NormalizationError
from .schemas import (CanonicalEvent, CanonicalState, Identifier,
                      InvoiceDetails, ShipmentDetails)
from .state_machine import compute_current_state, is_transition_valid
from .tasks import process_webhook_event

# ---------------------------------------------------------------------------
# Sample payloads
# ---------------------------------------------------------------------------

MAERSK_GATE_IN = {
    "carrier_scac": "MAEU",
    "event_msg_id": "MAEU-EVT-2026-04-19-0042",
    "transport_doc": {"type": "MBL", "number": "MAEU240498712"},
    "container": "MSKU7748112",
    "milestone": "Empty container released to shipper; full container received at origin terminal",
    "milestone_at": "2026-04-19T11:15:00+08:00",
    "port": {"code": "CNSHA", "name": "Shanghai"},
    "shipper_ref": "ACME-IND-PO-2026-9921",
}

MAERSK_SAILED = {
    "carrier_scac": "MAEU",
    "event_msg_id": "MAEU-EVT-2026-04-22-0001",
    "transport_doc": {"type": "MBL", "number": "MAEU240498712"},
    "container": "MSKU7748112",
    "vessel": {"name": "MAERSK GUATEMALA", "imo": "9778120", "voyage": "424W"},
    "milestone": "Loaded onboard and sailed",
    "milestone_at": "2026-04-21T22:47:00+08:00",
    "port": {"code": "CNSHA", "name": "Shanghai"},
}

GFP_ISSUED = {
    "source": "globalfreightpay.api",
    "channel": "carrier_billing",
    "doc_ref": "GFP-INV-2026-Q2-08821",
    "carrier": "Hapag-Lloyd AG",
    "linked_bl": "HLCU2604OCEAN221",
    "transaction": {
        "kind": "freight invoice raised",
        "issued_at": "2026-04-15T09:00:00+02:00",
        "amount": "EUR 24.350,75",
        "due_at": "2026-05-15T00:00:00+02:00",
        "line_items": [
            {"desc": "Ocean freight", "amt": "EUR 21.000,00"},
            {"desc": "THC", "amt": "EUR 1.850,75"},
            {"desc": "BAF", "amt": "EUR 1.500,00"},
        ],
    },
}

GFP_PAID = {
    "source": "globalfreightpay.api",
    "channel": "carrier_billing",
    "doc_ref": "GFP-INV-2026-Q2-08821",
    "carrier": "Hapag-Lloyd AG",
    "linked_bl": "HLCU2604OCEAN221",
    "transaction": {
        "kind": "settled in full",
        "settled_at": "2026-04-22 18:47:11+02:00",
        "amount": "EUR 24.350,75",
        "remitter": "ACME Logistics GmbH",
        "memo": "Ocean freight + THC + BAF",
    },
}

ONE_DELIVERED = {
    "carrier": "Ocean Network Express",
    "carrier_scac": "ONEY",
    "event_id": "ONE-2026-04-28-114",
    "house_bl": "ONEYJKTHKG2604113",
    "master_bl": "ONEYMBLHKG260499",
    "container_no": "TLLU2890442",
    "consignee": "ACME Manufacturing PT.",
    "milestone_text": "Cargo released to consignee at consignee facility",
    "milestone_local_time": "28/04/2026 09:42 WIB",
    "port_of_discharge": "IDJKT",
    "delivery_order_no": "DO-IDJKT-26044881",
}

MARINE_ADVISORY = {
    "issuer": "marine-traffic-advisory",
    "advisory_id": "MTA-2026-04-26-EU-007",
    "severity": "AMBER",
    "issued_at": "2026-04-26T06:00:00Z",
    "subject": "Ongoing congestion at Port of Antwerp-Bruges",
    "body": "Vessel waiting times have increased to 4-6 days.",
    "affected_services": ["AE7", "FAL3"],
    "expires_at": "2026-05-03T00:00:00Z",
}


# ---------------------------------------------------------------------------
# Helper
# ---------------------------------------------------------------------------


def _make_canonical(
    event_type: str,
    state,
    event_at: str,
    vendor: str,
    identifiers=None,
    shipment=None,
    invoice=None,
    confidence: float = 0.95,
    summary: str = "test event",
) -> CanonicalEvent:
    return CanonicalEvent(
        event_type=event_type,
        canonical_state=state,
        event_at=datetime.fromisoformat(event_at).astimezone(timezone.utc),
        vendor=vendor,
        confidence=confidence,
        identifiers=identifiers or [],
        shipment=shipment,
        invoice=invoice,
        summary=summary,
    )


# ---------------------------------------------------------------------------
# State machine unit tests
# ---------------------------------------------------------------------------


class StateMachineTests(TestCase):

    def test_shipment_forward_valid(self):
        pairs = [
            (None, CanonicalState.PICKED_UP),
            (CanonicalState.PICKED_UP, CanonicalState.IN_TRANSIT),
            (CanonicalState.IN_TRANSIT, CanonicalState.DELIVERED),
        ]
        for f, t in pairs:
            self.assertTrue(is_transition_valid("SHIPMENT", f, t))

    def test_shipment_backward_invalid(self):
        self.assertFalse(
            is_transition_valid(
                "SHIPMENT", CanonicalState.DELIVERED, CanonicalState.PICKED_UP
            )
        )

    def test_invoice_valid_transitions(self):
        self.assertTrue(is_transition_valid("INVOICE", None, CanonicalState.ISSUED))
        self.assertTrue(
            is_transition_valid("INVOICE", CanonicalState.ISSUED, CanonicalState.PAID)
        )
        self.assertTrue(
            is_transition_valid("INVOICE", CanonicalState.ISSUED, CanonicalState.VOIDED)
        )
        self.assertTrue(
            is_transition_valid("INVOICE", CanonicalState.PAID, CanonicalState.REFUNDED)
        )

    def test_invoice_invalid_transitions(self):
        self.assertFalse(
            is_transition_valid("INVOICE", CanonicalState.VOIDED, CanonicalState.PAID)
        )
        self.assertFalse(
            is_transition_valid(
                "INVOICE", CanonicalState.REFUNDED, CanonicalState.ISSUED
            )
        )

    def test_shipment_out_of_order_projection(self):
        t_early = datetime(2026, 4, 21, 14, 0, tzinfo=timezone.utc)
        t_late = datetime(2026, 4, 28, 2, 42, tzinfo=timezone.utc)
        events = [
            (CanonicalState.IN_TRANSIT, t_early),
            (CanonicalState.DELIVERED, t_late),
        ]
        result = compute_current_state("SHIPMENT", events)
        self.assertEqual(result[0], CanonicalState.DELIVERED)

    def test_invoice_paid_before_issued_in_business_time(self):
        t_issued = datetime(2026, 4, 15, 7, 0, tzinfo=timezone.utc)
        t_paid = datetime(2026, 4, 22, 16, 47, tzinfo=timezone.utc)
        events = [
            (CanonicalState.ISSUED, t_issued),
            (CanonicalState.PAID, t_paid),
        ]
        result = compute_current_state("INVOICE", events)
        self.assertEqual(result[0], CanonicalState.PAID)

    def test_invoice_voided_branch(self):
        t1 = datetime(2026, 4, 15, 7, 0, tzinfo=timezone.utc)
        t2 = datetime(2026, 4, 16, 9, 0, tzinfo=timezone.utc)
        events = [(CanonicalState.ISSUED, t1), (CanonicalState.VOIDED, t2)]
        result = compute_current_state("INVOICE", events)
        self.assertEqual(result[0], CanonicalState.VOIDED)


# ---------------------------------------------------------------------------
# Schema validation tests
# ---------------------------------------------------------------------------


class SchemaTests(TestCase):

    def test_invalid_currency_rejected(self):
        from pydantic import ValidationError

        with self.assertRaises(ValidationError):
            InvoiceDetails(amount_minor_units=100, currency="XXX")

    def test_negative_amount_rejected(self):
        from pydantic import ValidationError

        with self.assertRaises(ValidationError):
            InvoiceDetails(amount_minor_units=-1, currency="EUR")

    def test_event_at_converted_to_utc(self):
        event = _make_canonical(
            "SHIPMENT", CanonicalState.IN_TRANSIT, "2026-04-21T22:47:00+08:00", "maeu"
        )
        self.assertEqual(event.event_at.tzinfo, timezone.utc)
        self.assertEqual(event.event_at.hour, 14)


# ---------------------------------------------------------------------------
# Ingestion / Layer-1 dedup tests
# ---------------------------------------------------------------------------


class IngestionTests(TestCase):
    """Content-hash idempotency key and Layer-1 duplicate detection."""

    def test_content_hash_is_key_order_independent(self):
        # Same logical payload, different key insertion order → same hash
        p1 = {"a": 1, "b": 2, "c": {"x": 10, "y": 20}}
        p2 = {"c": {"y": 20, "x": 10}, "b": 2, "a": 1}
        self.assertEqual(_content_hash(p1), _content_hash(p2))

    def test_different_payloads_have_different_hashes(self):
        self.assertNotEqual(_content_hash({"a": 1}), _content_hash({"a": 2}))

    def test_layer1_dedup(self):
        e1, created1 = ingest_payload(MAERSK_GATE_IN, "maeu")
        e2, created2 = ingest_payload(MAERSK_GATE_IN, "maeu")
        self.assertTrue(created1)
        self.assertFalse(created2)
        self.assertEqual(e1.id, e2.id)

    def test_layer1_dedup_key_order_independent(self):
        # Key order in the body must not affect dedup — same event either way
        p1 = {"z": "last", "a": "first"}
        p2 = {"a": "first", "z": "last"}
        e1, created1 = ingest_payload(p1, "v")
        e2, created2 = ingest_payload(p2, "v")
        self.assertTrue(created1)
        self.assertFalse(created2)
        self.assertEqual(e1.id, e2.id)

    def test_different_vendor_same_payload_not_deduped(self):
        e1, _ = ingest_payload(MAERSK_GATE_IN, "vendor_a")
        e2, created = ingest_payload(MAERSK_GATE_IN, "vendor_b")
        self.assertTrue(created)
        self.assertNotEqual(e1.id, e2.id)

    def test_different_payload_same_vendor_not_deduped(self):
        e1, _ = ingest_payload(GFP_ISSUED, "gfp")
        e2, created = ingest_payload(GFP_PAID, "gfp")
        self.assertTrue(created)
        self.assertNotEqual(e1.id, e2.id)


# ---------------------------------------------------------------------------
# Vendor registration tests
# ---------------------------------------------------------------------------


class VendorRegistrationTests(TestCase):

    def setUp(self):
        self.client = APIClient()

    def test_register_vendor(self):
        resp = self.client.post(
            "/v1/vendors/",
            data=json.dumps({"slug": "maersk", "name": "Maersk Line"}),
            content_type="application/json",
        )
        self.assertEqual(resp.status_code, 201)
        self.assertEqual(resp.json()["slug"], "maersk")
        self.assertTrue(Vendor.objects.filter(slug="maersk").exists())

    def test_register_vendor_with_description(self):
        resp = self.client.post(
            "/v1/vendors/",
            data=json.dumps(
                {
                    "slug": "gfp",
                    "name": "GlobalFreightPay",
                    "description": "Invoice webhooks",
                }
            ),
            content_type="application/json",
        )
        self.assertEqual(resp.status_code, 201)
        self.assertEqual(resp.json()["description"], "Invoice webhooks")

    def test_register_duplicate_slug_returns_409(self):
        Vendor.objects.create(slug="maersk", name="Maersk Line")
        resp = self.client.post(
            "/v1/vendors/",
            data=json.dumps({"slug": "maersk", "name": "Maersk Again"}),
            content_type="application/json",
        )
        self.assertEqual(resp.status_code, 409)

    def test_register_missing_name_returns_400(self):
        resp = self.client.post(
            "/v1/vendors/",
            data=json.dumps({"slug": "maersk"}),
            content_type="application/json",
        )
        self.assertEqual(resp.status_code, 400)

    def test_register_invalid_slug_returns_400(self):
        resp = self.client.post(
            "/v1/vendors/",
            data=json.dumps({"slug": "has spaces", "name": "Bad Slug"}),
            content_type="application/json",
        )
        self.assertEqual(resp.status_code, 400)

    def test_list_vendors(self):
        Vendor.objects.create(slug="alpha", name="Alpha Co")
        Vendor.objects.create(slug="beta", name="Beta Co")
        resp = self.client.get("/v1/vendors/")
        self.assertEqual(resp.status_code, 200)
        slugs = [v["slug"] for v in resp.json()]
        self.assertIn("alpha", slugs)
        self.assertIn("beta", slugs)

    def test_get_vendor(self):
        Vendor.objects.create(slug="oney", name="Ocean Network Express")
        resp = self.client.get("/v1/vendors/oney/")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json()["name"], "Ocean Network Express")

    def test_get_unknown_vendor_returns_404(self):
        resp = self.client.get("/v1/vendors/nope/")
        self.assertEqual(resp.status_code, 404)


# ---------------------------------------------------------------------------
# Processing task tests (LLM mocked)
# ---------------------------------------------------------------------------


class ProcessingTaskTests(TestCase):

    def _process(self, payload, vendor, canonical):
        raw, _ = ingest_payload(payload, vendor=vendor)
        with patch("webhooks.tasks._normalize", return_value=canonical):
            process_webhook_event(str(raw.id))
        raw.refresh_from_db()
        return raw

    def test_maersk_gate_in_picked_up(self):
        canonical = _make_canonical(
            "SHIPMENT",
            CanonicalState.PICKED_UP,
            "2026-04-19T03:15:00Z",
            "MAEU",
            identifiers=[
                Identifier(kind="BILL_OF_LADING", value="MAEU240498712"),
                Identifier(kind="CONTAINER", value="MSKU7748112"),
            ],
            shipment=ShipmentDetails(carrier="MAEU", origin_port="CNSHA"),
        )
        raw = self._process(MAERSK_GATE_IN, "maeu", canonical)
        self.assertEqual(raw.status, RawStatus.PROCESSED)
        norm = NormalizedEvent.objects.get(raw_event=raw)
        self.assertEqual(norm.event_type, "SHIPMENT")
        self.assertEqual(norm.canonical_state, "PICKED_UP")
        self.assertEqual(norm.entity.current_state, "PICKED_UP")
        self.assertTrue(
            norm.entity.identifiers.filter(
                kind="BILL_OF_LADING", value="MAEU240498712"
            ).exists()
        )
        self.assertTrue(
            norm.entity.identifiers.filter(
                kind="CONTAINER", value="MSKU7748112"
            ).exists()
        )

    def test_maersk_sailed_correlated_to_same_entity(self):
        gate_in_c = _make_canonical(
            "SHIPMENT",
            CanonicalState.PICKED_UP,
            "2026-04-19T03:15:00Z",
            "MAEU",
            identifiers=[Identifier(kind="BILL_OF_LADING", value="MAEU240498712")],
        )
        sailed_c = _make_canonical(
            "SHIPMENT",
            CanonicalState.IN_TRANSIT,
            "2026-04-21T14:47:00Z",
            "MAEU",
            identifiers=[Identifier(kind="BILL_OF_LADING", value="MAEU240498712")],
        )
        raw1, _ = ingest_payload(MAERSK_GATE_IN, "maeu")
        raw2, _ = ingest_payload(MAERSK_SAILED, "maeu")
        with patch("webhooks.tasks._normalize", return_value=gate_in_c):
            process_webhook_event(str(raw1.id))
        with patch("webhooks.tasks._normalize", return_value=sailed_c):
            process_webhook_event(str(raw2.id))

        n1 = NormalizedEvent.objects.get(raw_event=raw1)
        n2 = NormalizedEvent.objects.get(raw_event=raw2)
        self.assertEqual(n1.entity_id, n2.entity_id)
        n1.entity.refresh_from_db()
        self.assertEqual(n1.entity.current_state, "IN_TRANSIT")

    def test_gfp_invoice_issued_amount_and_currency(self):
        canonical = _make_canonical(
            "INVOICE",
            CanonicalState.ISSUED,
            "2026-04-15T07:00:00Z",
            "gfp",
            identifiers=[
                Identifier(kind="INVOICE_DOC_REF", value="GFP-INV-2026-Q2-08821")
            ],
            invoice=InvoiceDetails(
                doc_ref="GFP-INV-2026-Q2-08821",
                amount_minor_units=2435075,
                currency="EUR",
                issued_at=datetime(2026, 4, 15, 7, 0, tzinfo=timezone.utc),
            ),
        )
        raw = self._process(GFP_ISSUED, "gfp", canonical)
        self.assertEqual(raw.status, RawStatus.PROCESSED)
        norm = NormalizedEvent.objects.get(raw_event=raw)
        self.assertEqual(norm.canonical_state, "ISSUED")
        self.assertEqual(norm.extracted["invoice"]["amount_minor_units"], 2435075)
        self.assertEqual(norm.extracted["invoice"]["currency"], "EUR")

    def test_gfp_invoice_paid_correlates_to_issued(self):
        issued_c = _make_canonical(
            "INVOICE",
            CanonicalState.ISSUED,
            "2026-04-15T07:00:00Z",
            "gfp",
            identifiers=[
                Identifier(kind="INVOICE_DOC_REF", value="GFP-INV-2026-Q2-08821")
            ],
        )
        paid_c = _make_canonical(
            "INVOICE",
            CanonicalState.PAID,
            "2026-04-22T16:47:11Z",
            "gfp",
            identifiers=[
                Identifier(kind="INVOICE_DOC_REF", value="GFP-INV-2026-Q2-08821")
            ],
        )
        raw1, _ = ingest_payload(GFP_ISSUED, "gfp")
        raw2, _ = ingest_payload(GFP_PAID, "gfp")
        with patch("webhooks.tasks._normalize", return_value=issued_c):
            process_webhook_event(str(raw1.id))
        with patch("webhooks.tasks._normalize", return_value=paid_c):
            process_webhook_event(str(raw2.id))

        n1 = NormalizedEvent.objects.get(raw_event=raw1)
        n2 = NormalizedEvent.objects.get(raw_event=raw2)
        self.assertEqual(n1.entity_id, n2.entity_id)
        n1.entity.refresh_from_db()
        self.assertEqual(n1.entity.current_state, "PAID")

    def test_one_delivered(self):
        canonical = _make_canonical(
            "SHIPMENT",
            CanonicalState.DELIVERED,
            "2026-04-28T02:42:00Z",
            "ONEY",
            identifiers=[
                Identifier(kind="BILL_OF_LADING", value="ONEYJKTHKG2604113"),
                Identifier(kind="CONTAINER", value="TLLU2890442"),
            ],
        )
        raw = self._process(ONE_DELIVERED, "oney", canonical)
        norm = NormalizedEvent.objects.get(raw_event=raw)
        self.assertEqual(norm.canonical_state, "DELIVERED")
        self.assertEqual(norm.entity.current_state, "DELIVERED")

    def test_marine_advisory_unclassified(self):
        canonical = _make_canonical(
            "UNCLASSIFIED",
            None,
            "2026-04-26T06:00:00Z",
            "marine-traffic-advisory",
            summary="Port congestion advisory",
        )
        raw = self._process(MARINE_ADVISORY, "marine", canonical)
        norm = NormalizedEvent.objects.get(raw_event=raw)
        self.assertEqual(norm.event_type, "UNCLASSIFIED")
        self.assertIsNone(norm.entity)

    def test_layer1_dedup_single_normalized_event(self):
        canonical = _make_canonical(
            "SHIPMENT",
            CanonicalState.PICKED_UP,
            "2026-04-19T03:15:00Z",
            "MAEU",
            identifiers=[Identifier(kind="BILL_OF_LADING", value="BL-DEDUP-001")],
        )
        raw1, _ = ingest_payload(MAERSK_GATE_IN, "maeu_d1")
        ingest_payload(MAERSK_GATE_IN, "maeu_d1")  # duplicate — not enqueued
        with patch("webhooks.tasks._normalize", return_value=canonical):
            process_webhook_event(str(raw1.id))
        self.assertEqual(NormalizedEvent.objects.filter(raw_event=raw1).count(), 1)

    def test_layer2_semantic_dedup(self):
        """Two payloads with a nonce differ at Layer-1 (different hashes) but
        produce the same (entity, state, event_at) → Layer-2 collapses them."""
        payload_a = {**GFP_PAID, "received_nonce": "aaa"}
        payload_b = {**GFP_PAID, "received_nonce": "bbb"}
        raw1, created1 = ingest_payload(payload_a, "gfp_l2")
        raw2, created2 = ingest_payload(payload_b, "gfp_l2")
        self.assertTrue(created1)
        self.assertTrue(created2)
        self.assertNotEqual(raw1.id, raw2.id)

        canonical = _make_canonical(
            "INVOICE",
            CanonicalState.PAID,
            "2026-04-22T16:47:11Z",
            "gfp_l2",
            identifiers=[Identifier(kind="INVOICE_DOC_REF", value="INV-SEMANTIC-001")],
        )
        with patch("webhooks.tasks._normalize", return_value=canonical):
            process_webhook_event(str(raw1.id))
            process_webhook_event(str(raw2.id))

        entity = NormalizedEvent.objects.get(raw_event=raw1).entity
        self.assertEqual(NormalizedEvent.objects.filter(entity=entity).count(), 1)

    def test_out_of_order_stays_delivered(self):
        delivered_c = _make_canonical(
            "SHIPMENT",
            CanonicalState.DELIVERED,
            "2026-04-28T02:42:00Z",
            "ONEY",
            identifiers=[Identifier(kind="BILL_OF_LADING", value="OOO-BL-001")],
        )
        in_transit_c = _make_canonical(
            "SHIPMENT",
            CanonicalState.IN_TRANSIT,
            "2026-04-21T14:00:00Z",
            "ONEY",
            identifiers=[Identifier(kind="BILL_OF_LADING", value="OOO-BL-001")],
        )
        raw1, _ = ingest_payload(ONE_DELIVERED, "oney_ooo")
        raw2, _ = ingest_payload(MAERSK_SAILED, "oney_ooo")
        with patch("webhooks.tasks._normalize", return_value=delivered_c):
            process_webhook_event(str(raw1.id))
        with patch("webhooks.tasks._normalize", return_value=in_transit_c):
            process_webhook_event(str(raw2.id))

        entity = NormalizedEvent.objects.get(raw_event=raw1).entity
        entity.refresh_from_db()
        self.assertEqual(entity.current_state, "DELIVERED")
        self.assertEqual(NormalizedEvent.objects.filter(entity=entity).count(), 2)
        norm2 = NormalizedEvent.objects.get(raw_event=raw2)
        self.assertFalse(norm2.is_anomalous)

    def test_invoice_voided(self):
        issued_c = _make_canonical(
            "INVOICE",
            CanonicalState.ISSUED,
            "2026-04-15T07:00:00Z",
            "gfp_v",
            identifiers=[Identifier(kind="INVOICE_DOC_REF", value="INV-VOIDED-001")],
        )
        voided_c = _make_canonical(
            "INVOICE",
            CanonicalState.VOIDED,
            "2026-04-16T09:00:00Z",
            "gfp_v",
            identifiers=[Identifier(kind="INVOICE_DOC_REF", value="INV-VOIDED-001")],
        )
        raw1, _ = ingest_payload(GFP_ISSUED, "gfp_v")
        raw2, _ = ingest_payload({**GFP_ISSUED, "voided": True}, "gfp_v")
        with patch("webhooks.tasks._normalize", return_value=issued_c):
            process_webhook_event(str(raw1.id))
        with patch("webhooks.tasks._normalize", return_value=voided_c):
            process_webhook_event(str(raw2.id))

        entity = NormalizedEvent.objects.get(raw_event=raw1).entity
        entity.refresh_from_db()
        self.assertEqual(entity.current_state, "VOIDED")

    def test_invoice_refunded(self):
        steps = [
            (
                CanonicalState.ISSUED,
                "2026-04-15T07:00:00Z",
                {**GFP_ISSUED, "_s": "issued"},
            ),
            (CanonicalState.PAID, "2026-04-22T16:47:00Z", {**GFP_ISSUED, "_s": "paid"}),
            (
                CanonicalState.REFUNDED,
                "2026-04-30T12:00:00Z",
                {**GFP_ISSUED, "_s": "refunded"},
            ),
        ]
        for state, t, payload in steps:
            raw, _ = ingest_payload(payload, "gfp_r")
            c = _make_canonical(
                "INVOICE",
                state,
                t,
                "gfp_r",
                identifiers=[
                    Identifier(kind="INVOICE_DOC_REF", value="INV-REFUND-001")
                ],
            )
            with patch("webhooks.tasks._normalize", return_value=c):
                process_webhook_event(str(raw.id))

        entity = EntityIdentifier.objects.get(
            kind="INVOICE_DOC_REF", value="INV-REFUND-001"
        ).entity
        entity.refresh_from_db()
        self.assertEqual(entity.current_state, "REFUNDED")

    def test_normalization_failure_dead_letters(self):
        raw, _ = ingest_payload(MARINE_ADVISORY, "marine_fail")
        with patch(
            "webhooks.tasks._normalize", side_effect=NormalizationError("LLM choked")
        ):
            process_webhook_event(str(raw.id))
        raw.refresh_from_db()
        self.assertEqual(raw.status, RawStatus.DEAD_LETTER)
        self.assertIn("LLM choked", raw.error)
        self.assertEqual(raw.raw_payload, MARINE_ADVISORY)

    def test_dead_letter_no_normalized_record(self):
        raw, _ = ingest_payload(MARINE_ADVISORY, "marine_fail2")
        with patch(
            "webhooks.tasks._normalize", side_effect=NormalizationError("bad output")
        ):
            process_webhook_event(str(raw.id))
        self.assertFalse(NormalizedEvent.objects.filter(raw_event=raw).exists())

    def test_already_processed_is_idempotent(self):
        canonical = _make_canonical(
            "UNCLASSIFIED", None, "2026-04-26T06:00:00Z", "marine"
        )
        raw, _ = ingest_payload(MARINE_ADVISORY, "marine_idem")
        with patch("webhooks.tasks._normalize", return_value=canonical):
            process_webhook_event(str(raw.id))
        with patch("webhooks.tasks._normalize") as mock_norm:
            process_webhook_event(str(raw.id))
            mock_norm.assert_not_called()


# ---------------------------------------------------------------------------
# API endpoint tests
# ---------------------------------------------------------------------------


class IngestEndpointTests(TestCase):

    def setUp(self):
        self.client = APIClient()
        Vendor.objects.create(slug="maersk", name="Maersk Line")

    def test_valid_json_returns_202(self):
        with patch("webhooks.views.process_webhook_event") as mock_task:
            mock_task.delay = MagicMock()
            resp = self.client.post(
                "/v1/webhooks/maersk/",
                data=json.dumps(MAERSK_GATE_IN),
                content_type="application/json",
            )
        self.assertEqual(resp.status_code, 202)
        self.assertEqual(resp.json()["status"], "accepted")

    def test_non_json_returns_400(self):
        resp = self.client.post(
            "/v1/webhooks/maersk/",
            data="not json",
            content_type="text/plain",
        )
        self.assertEqual(resp.status_code, 400)

    def test_unregistered_vendor_returns_404(self):
        resp = self.client.post(
            "/v1/webhooks/unknown-vendor/",
            data=json.dumps({"foo": "bar"}),
            content_type="application/json",
        )
        self.assertEqual(resp.status_code, 404)

    def test_duplicate_returns_202_same_id(self):
        with patch("webhooks.views.process_webhook_event") as mock_task:
            mock_task.delay = MagicMock()
            r1 = self.client.post(
                "/v1/webhooks/maersk/",
                data=json.dumps(MAERSK_SAILED),
                content_type="application/json",
            )
            r2 = self.client.post(
                "/v1/webhooks/maersk/",
                data=json.dumps(MAERSK_SAILED),
                content_type="application/json",
            )
        self.assertEqual(r1.json()["id"], r2.json()["id"])
        self.assertEqual(mock_task.delay.call_count, 1)

    def test_key_order_does_not_affect_dedup(self):
        p1 = {"b": 2, "a": 1}
        p2 = {"a": 1, "b": 2}
        with patch("webhooks.views.process_webhook_event") as mock_task:
            mock_task.delay = MagicMock()
            r1 = self.client.post(
                "/v1/webhooks/maersk/",
                data=json.dumps(p1),
                content_type="application/json",
            )
            r2 = self.client.post(
                "/v1/webhooks/maersk/",
                data=json.dumps(p2),
                content_type="application/json",
            )
        self.assertEqual(r1.json()["id"], r2.json()["id"])
        self.assertEqual(mock_task.delay.call_count, 1)


class DebugEndpointTests(TestCase):

    def setUp(self):
        self.client = APIClient()

    def _create(self):
        raw, _ = ingest_payload(MAERSK_GATE_IN, "maeu_dbg")
        c = _make_canonical(
            "SHIPMENT",
            CanonicalState.PICKED_UP,
            "2026-04-19T03:15:00Z",
            "MAEU",
            identifiers=[Identifier(kind="BILL_OF_LADING", value="BL-DBG-001")],
        )
        with patch("webhooks.tasks._normalize", return_value=c):
            process_webhook_event(str(raw.id))
        raw.refresh_from_db()
        norm = NormalizedEvent.objects.get(raw_event=raw)
        return norm.entity, norm, raw

    def test_get_entity_200(self):
        entity, _, _ = self._create()
        resp = self.client.get(f"/v1/entities/{entity.id}/")
        self.assertEqual(resp.status_code, 200)
        body = resp.json()
        self.assertEqual(body["current_state"], "PICKED_UP")
        self.assertEqual(len(body["timeline"]), 1)

    def test_get_entity_404(self):
        resp = self.client.get(f"/v1/entities/{uuid.uuid4()}/")
        self.assertEqual(resp.status_code, 404)

    def test_get_event_200(self):
        _, _, raw = self._create()
        resp = self.client.get(f"/v1/events/{raw.id}/")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json()["normalized"]["canonical_state"], "PICKED_UP")

    def test_get_event_404(self):
        resp = self.client.get(f"/v1/events/{uuid.uuid4()}/")
        self.assertEqual(resp.status_code, 404)
