"""LLM normalization layer.

Defines a Normalizer interface so the LLM backend can be swapped without
touching any other code.  Two implementations are provided:

- OpenAINormalizer  (default): uses OpenAI function-calling to force the
  response into CanonicalEvent.  Works with any OpenAI-compatible model.
- AnthropicNormalizer: uses Claude's tool-use mode.

Use get_normalizer() to get the right implementation for the configured
LLM_PROVIDER setting.
"""

from __future__ import annotations

import json
import logging
from abc import ABC, abstractmethod
from typing import Any

from django.conf import settings
from pydantic import ValidationError

from .schemas import CanonicalEvent

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Shared system prompt
# ---------------------------------------------------------------------------

SYSTEM_PROMPT = """\
You are a logistics-data normalization service.

Given an arbitrary vendor webhook JSON payload, you must:
1. CLASSIFY it as one of: SHIPMENT, INVOICE, or UNCLASSIFIED.
   - SHIPMENT: any update about a physical parcel or container moving through a logistics network.
   - INVOICE: any financial document (freight invoice, billing notice, payment confirmation).
   - UNCLASSIFIED: anything that does not clearly belong to either category (e.g. port advisories, traffic alerts).

2. NORMALIZE it into the canonical schema provided in the tool/function definition.

Key normalization rules:
- event_at must be converted to UTC ISO-8601. Resolve timezone abbreviations (WIB=+07:00, CET/CEST, etc.).
- Vendor milestone phrases must map to canonical states:
    SHIPMENT states (in order): PICKED_UP → IN_TRANSIT → OUT_FOR_DELIVERY → DELIVERED
    - "empty container received at origin terminal", "gate in", "full container received", "picked up" → PICKED_UP
    - "loaded onboard", "sailed", "vessel departed", "in transit", "on the way" → IN_TRANSIT
    - "out for delivery", "with courier", "last mile" → OUT_FOR_DELIVERY
    - "delivered", "released to consignee", "handed to recipient", "cargo released", "delivery complete" → DELIVERED

    INVOICE states: ISSUED → PAID (or VOIDED/REFUNDED as terminal branches)
    - "freight invoice raised", "invoice issued", "billed" → ISSUED
    - "settled in full", "payment received", "paid" → PAID
    - "cancelled", "voided" → VOIDED
    - "refunded", "payment reversed", "chargeback" → REFUNDED

- Extract identifiers: bill-of-lading numbers (MBL/HBL/BL fields), container numbers, invoice doc refs.
- For invoices: convert amount strings like "EUR 24.350,75" or "EUR 24,350.75" to integer minor units (2435075).
  European format uses period as thousand separator and comma as decimal separator.
- confidence: your certainty in the classification and normalization (0.0–1.0).
  Use < 0.6 if the payload is ambiguous or you are unsure.
- summary: one sentence describing what happened, used for human triage.
- For UNCLASSIFIED events, canonical_state should be null and identifiers may be empty.
- vendor: infer from payload fields (carrier_scac, source, issuer, carrier name).

Emit ONLY the tool/function call. Do not add commentary.
"""

TOOL_NAME = "emit_canonical_event"

# Shared JSON schema for the tool/function — identical across providers
TOOL_PARAMETERS: dict[str, Any] = {
    "type": "object",
    "properties": {
        "event_type": {
            "type": "string",
            "enum": ["SHIPMENT", "INVOICE", "UNCLASSIFIED"],
            "description": "Classification of the webhook.",
        },
        "canonical_state": {
            "type": ["string", "null"],
            "enum": [
                "PICKED_UP",
                "IN_TRANSIT",
                "OUT_FOR_DELIVERY",
                "DELIVERED",
                "ISSUED",
                "PAID",
                "VOIDED",
                "REFUNDED",
                None,
            ],
            "description": "Canonical lifecycle state. Null for UNCLASSIFIED.",
        },
        "event_at": {
            "type": "string",
            "description": "Event timestamp in UTC ISO-8601 format.",
        },
        "vendor": {
            "type": "string",
            "description": "Vendor name or SCAC code.",
        },
        "confidence": {
            "type": "number",
            "minimum": 0,
            "maximum": 1,
            "description": "Confidence in classification and normalization.",
        },
        "identifiers": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "kind": {
                        "type": "string",
                        "enum": [
                            "BILL_OF_LADING",
                            "CONTAINER",
                            "INVOICE_DOC_REF",
                            "OTHER",
                        ],
                    },
                    "value": {"type": "string"},
                },
                "required": ["kind", "value"],
            },
        },
        "shipment": {
            "type": ["object", "null"],
            "properties": {
                "carrier": {"type": ["string", "null"]},
                "origin_port": {"type": ["string", "null"]},
                "destination_port": {"type": ["string", "null"]},
                "milestone_description": {"type": ["string", "null"]},
            },
        },
        "invoice": {
            "type": ["object", "null"],
            "properties": {
                "doc_ref": {"type": ["string", "null"]},
                "amount_minor_units": {"type": ["integer", "null"]},
                "currency": {"type": ["string", "null"]},
                "issued_at": {"type": ["string", "null"]},
                "due_at": {"type": ["string", "null"]},
                "settled_at": {"type": ["string", "null"]},
                "counterparty": {"type": ["string", "null"]},
                "linked_shipment_ref": {"type": ["string", "null"]},
            },
        },
        "summary": {
            "type": "string",
            "description": "One-sentence human-readable summary of the event.",
        },
    },
    "required": [
        "event_type",
        "canonical_state",
        "event_at",
        "vendor",
        "confidence",
        "identifiers",
        "summary",
    ],
}


# ---------------------------------------------------------------------------
# Interface
# ---------------------------------------------------------------------------


class NormalizationError(Exception):
    """Raised when normalization fails after all retries."""


class Normalizer(ABC):
    """Abstract normalizer — swap LLM backends without touching call sites."""

    @abstractmethod
    def normalize(self, payload: dict[str, Any]) -> CanonicalEvent:
        """Classify and normalize an arbitrary vendor payload.

        Raises:
            NormalizationError: on terminal failure after retries.
        """

    # ------------------------------------------------------------------
    # Shared helpers
    # ------------------------------------------------------------------

    def _apply_confidence_gate(self, event: CanonicalEvent) -> CanonicalEvent:
        """Demote to UNCLASSIFIED when confidence is below the threshold."""
        threshold = getattr(settings, "LLM_CONFIDENCE_THRESHOLD", 0.6)
        if event.confidence < threshold:
            logger.warning(
                "Low confidence %.2f for %s – forcing UNCLASSIFIED",
                event.confidence,
                event.event_type,
            )
            return event.model_copy(
                update={
                    "event_type": "UNCLASSIFIED",
                    "canonical_state": None,
                    "summary": f"[Low confidence {event.confidence:.2f}] "
                    + event.summary,
                }
            )
        return event

    @staticmethod
    def _parse_and_validate(raw: dict[str, Any]) -> CanonicalEvent:
        return CanonicalEvent.model_validate(raw)


# ---------------------------------------------------------------------------
# OpenAI implementation (default)
# ---------------------------------------------------------------------------


class OpenAINormalizer(Normalizer):
    """Uses OpenAI function-calling to force structured output into CanonicalEvent.

    Compatible with any OpenAI-API-compatible model (gpt-4o, gpt-4o-mini, etc.).
    Temperature is fixed at 0 for repeatability.  Validation errors are fed back
    to the model as tool results for a self-correcting retry loop.
    """

    def __init__(
        self,
        api_key: str | None = None,
        model: str | None = None,
        max_retries: int | None = None,
    ) -> None:
        from openai import OpenAI  # lazy import

        self._client = OpenAI(api_key=api_key or settings.OPENAI_API_KEY)
        self.model = model or settings.LLM_MODEL
        self.max_retries = (
            max_retries if max_retries is not None else settings.LLM_MAX_RETRIES
        )

    def normalize(self, payload: dict[str, Any]) -> CanonicalEvent:
        payload_json = json.dumps(payload, ensure_ascii=False, indent=2)
        messages: list[dict] = [
            {"role": "system", "content": SYSTEM_PROMPT},
            {
                "role": "user",
                "content": f"Normalize this vendor webhook payload:\n\n{payload_json}",
            },
        ]

        last_error: Exception | None = None
        last_raw: dict[str, Any] = {}

        for attempt in range(1, self.max_retries + 1):
            try:
                raw, tool_call_id = self._call_llm(messages)
                last_raw = raw
                event = self._parse_and_validate(raw)
                return self._apply_confidence_gate(event)
            except (ValidationError, ValueError, KeyError) as exc:
                last_error = exc
                logger.warning(
                    "OpenAI normalization attempt %d/%d failed: %s",
                    attempt,
                    self.max_retries,
                    exc,
                )
                if attempt < self.max_retries:
                    # Append the assistant's tool call and the error result so the
                    # model can correct itself in the next turn
                    messages.append(
                        {
                            "role": "assistant",
                            "tool_calls": [
                                {
                                    "id": tool_call_id,
                                    "type": "function",
                                    "function": {
                                        "name": TOOL_NAME,
                                        "arguments": json.dumps(last_raw),
                                    },
                                }
                            ],
                        }
                    )
                    messages.append(
                        {
                            "role": "tool",
                            "tool_call_id": tool_call_id,
                            "content": f"Validation error – please correct and resubmit: {exc}",
                        }
                    )

        raise NormalizationError(
            f"OpenAI failed to normalize after {self.max_retries} attempts: {last_error}"
        ) from last_error

    def _call_llm(self, messages: list[dict]) -> tuple[dict[str, Any], str]:
        """Make the API call and return (parsed_args_dict, tool_call_id)."""
        response = self._client.chat.completions.create(
            model=self.model,
            temperature=0,
            tools=[
                {
                    "type": "function",
                    "function": {
                        "name": TOOL_NAME,
                        "description": "Emit the canonical normalized event for the given vendor webhook.",
                        "parameters": TOOL_PARAMETERS,
                    },
                }
            ],
            tool_choice={"type": "function", "function": {"name": TOOL_NAME}},
            messages=messages,
        )
        tool_calls = response.choices[0].message.tool_calls
        if not tool_calls:
            raise ValueError("OpenAI did not emit the expected function call")
        tc = tool_calls[0]
        return json.loads(tc.function.arguments), tc.id


# ---------------------------------------------------------------------------
# Anthropic implementation
# ---------------------------------------------------------------------------


class AnthropicNormalizer(Normalizer):
    """Uses Claude's tool-use mode to force structured output into CanonicalEvent.

    Temperature is fixed at 0 for repeatability.  Validation errors are fed back
    as tool results for a self-correcting retry loop.
    """

    def __init__(
        self,
        api_key: str | None = None,
        model: str | None = None,
        max_retries: int | None = None,
    ) -> None:
        import anthropic  # lazy import

        self._client = anthropic.Anthropic(
            api_key=api_key or settings.ANTHROPIC_API_KEY
        )
        self.model = model or settings.LLM_MODEL
        self.max_retries = (
            max_retries if max_retries is not None else settings.LLM_MAX_RETRIES
        )

    @staticmethod
    def _tool_definition() -> dict[str, Any]:
        return {
            "name": TOOL_NAME,
            "description": "Emit the canonical normalized event for the given vendor webhook.",
            "input_schema": TOOL_PARAMETERS,
        }

    def normalize(self, payload: dict[str, Any]) -> CanonicalEvent:
        payload_json = json.dumps(payload, ensure_ascii=False, indent=2)
        messages: list[dict] = [
            {
                "role": "user",
                "content": f"Normalize this vendor webhook payload:\n\n{payload_json}",
            }
        ]

        last_error: Exception | None = None
        last_raw: dict[str, Any] = {}

        for attempt in range(1, self.max_retries + 1):
            try:
                raw = self._call_llm(messages)
                last_raw = raw
                event = self._parse_and_validate(raw)
                return self._apply_confidence_gate(event)
            except (ValidationError, ValueError, KeyError) as exc:
                last_error = exc
                logger.warning(
                    "Anthropic normalization attempt %d/%d failed: %s",
                    attempt,
                    self.max_retries,
                    exc,
                )
                if attempt < self.max_retries:
                    messages.append(
                        {
                            "role": "assistant",
                            "content": [
                                {
                                    "type": "tool_use",
                                    "id": f"retry_{attempt}",
                                    "name": TOOL_NAME,
                                    "input": last_raw,
                                }
                            ],
                        }
                    )
                    messages.append(
                        {
                            "role": "user",
                            "content": [
                                {
                                    "type": "tool_result",
                                    "tool_use_id": f"retry_{attempt}",
                                    "content": f"Validation error – please correct and resubmit: {exc}",
                                    "is_error": True,
                                }
                            ],
                        }
                    )

        raise NormalizationError(
            f"Anthropic failed to normalize after {self.max_retries} attempts: {last_error}"
        ) from last_error

    def _call_llm(self, messages: list[dict]) -> dict[str, Any]:
        response = self._client.messages.create(
            model=self.model,
            max_tokens=1024,
            temperature=0,
            system=SYSTEM_PROMPT,
            tools=[self._tool_definition()],
            tool_choice={"type": "tool", "name": TOOL_NAME},
            messages=messages,
        )
        for block in response.content:
            if block.type == "tool_use" and block.name == TOOL_NAME:
                return block.input  # type: ignore[return-value]
        raise ValueError("Anthropic did not emit the expected tool call")


# ---------------------------------------------------------------------------
# Factory
# ---------------------------------------------------------------------------


def get_normalizer() -> Normalizer:
    """Return the configured normalizer based on LLM_PROVIDER in settings.

    Raises:
        ValueError: if LLM_PROVIDER names an unsupported provider.
    """
    provider = getattr(settings, "LLM_PROVIDER", "openai").lower()
    if provider == "openai":
        return OpenAINormalizer()
    if provider == "anthropic":
        return AnthropicNormalizer()
    raise ValueError(
        f"Unsupported LLM_PROVIDER {provider!r}. Choose 'openai' or 'anthropic'."
    )
