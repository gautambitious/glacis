"""Pydantic canonical schemas.

The LLM is constrained to emit exactly a CanonicalEvent via structured output /
tool-use.  All downstream code works with these typed objects, never raw dicts.
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Literal, Optional

from pydantic import BaseModel, Field, field_validator

# ---------------------------------------------------------------------------
# Enumerations
# ---------------------------------------------------------------------------


class CanonicalState(str, Enum):
    # Shipment lifecycle
    PICKED_UP = "PICKED_UP"
    IN_TRANSIT = "IN_TRANSIT"
    OUT_FOR_DELIVERY = "OUT_FOR_DELIVERY"
    DELIVERED = "DELIVERED"
    # Invoice lifecycle
    ISSUED = "ISSUED"
    PAID = "PAID"
    VOIDED = "VOIDED"
    REFUNDED = "REFUNDED"


# Shipment states in lifecycle order (rank-monotonic progression)
SHIPMENT_ORDER: list[CanonicalState] = [
    CanonicalState.PICKED_UP,
    CanonicalState.IN_TRANSIT,
    CanonicalState.OUT_FOR_DELIVERY,
    CanonicalState.DELIVERED,
]

# Valid invoice transitions: {from_state: {valid_to_states}}
INVOICE_TRANSITIONS: dict[Optional[CanonicalState], set[CanonicalState]] = {
    None: {CanonicalState.ISSUED},
    CanonicalState.ISSUED: {CanonicalState.PAID, CanonicalState.VOIDED},
    CanonicalState.PAID: {CanonicalState.REFUNDED},
    CanonicalState.VOIDED: set(),
    CanonicalState.REFUNDED: set(),
}

# ISO-4217 codes we accept (non-exhaustive but covers common logistics currencies)
VALID_CURRENCIES = {
    "USD",
    "EUR",
    "GBP",
    "JPY",
    "CNY",
    "SGD",
    "HKD",
    "AUD",
    "CAD",
    "CHF",
    "INR",
    "KRW",
    "THB",
    "MYR",
    "IDR",
    "VND",
    "BRL",
    "ZAR",
    "AED",
    "SAR",
}


# ---------------------------------------------------------------------------
# Sub-schemas
# ---------------------------------------------------------------------------


class Identifier(BaseModel):
    """A business identifier extracted from a vendor payload."""

    kind: Literal["BILL_OF_LADING", "CONTAINER", "INVOICE_DOC_REF", "OTHER"]
    value: str


class ShipmentDetails(BaseModel):
    """Shipment-specific normalized fields."""

    carrier: Optional[str] = None
    origin_port: Optional[str] = None
    destination_port: Optional[str] = None
    # Raw vendor phrasing kept verbatim for audit
    milestone_description: Optional[str] = None


class InvoiceDetails(BaseModel):
    """Invoice-specific normalized fields.

    amount_minor_units is always an integer (e.g. EUR 24,350.75 → 2435075)
    to avoid float-precision errors in financial data.
    """

    doc_ref: Optional[str] = None
    amount_minor_units: Optional[int] = None
    currency: Optional[str] = None
    issued_at: Optional[datetime] = None
    due_at: Optional[datetime] = None
    settled_at: Optional[datetime] = None
    counterparty: Optional[str] = None
    linked_shipment_ref: Optional[str] = None

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, v: Optional[str]) -> Optional[str]:
        if v is not None and v.upper() not in VALID_CURRENCIES:
            raise ValueError(f"Unrecognised ISO-4217 currency code: {v!r}")
        return v.upper() if v else v

    @field_validator("amount_minor_units")
    @classmethod
    def validate_amount(cls, v: Optional[int]) -> Optional[int]:
        if v is not None and v < 0:
            raise ValueError("amount_minor_units must be non-negative")
        return v


# ---------------------------------------------------------------------------
# Top-level envelope
# ---------------------------------------------------------------------------


class CanonicalEvent(BaseModel):
    """The envelope the LLM must emit for every inbound webhook.

    confidence drives routing: below LLM_CONFIDENCE_THRESHOLD the event is
    forced to UNCLASSIFIED regardless of what the LLM classified it as.
    """

    event_type: Literal["SHIPMENT", "INVOICE", "UNCLASSIFIED"]
    canonical_state: Optional[CanonicalState] = None  # None for UNCLASSIFIED
    event_at: datetime  # always UTC
    vendor: str
    confidence: float = Field(ge=0.0, le=1.0)
    identifiers: list[Identifier] = Field(default_factory=list)
    shipment: Optional[ShipmentDetails] = None
    invoice: Optional[InvoiceDetails] = None
    # Human-readable summary used for UNCLASSIFIED triage and ops review
    summary: str = ""

    @field_validator("event_at")
    @classmethod
    def ensure_utc(cls, v: datetime) -> datetime:
        """Convert timezone-aware datetimes to UTC; accept naive as UTC."""
        if v.tzinfo is not None:
            from datetime import timezone

            return v.astimezone(timezone.utc)
        return v
