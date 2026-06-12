"""State machine and projection logic.

Given an entity's full NormalizedEvent log (sorted by event_at), computes the
correct current_state.  Out-of-order arrival is handled naturally: we always
fold in business-time order, so a late earlier-stage event is recorded but
does not regress a later-stage state.
"""

from __future__ import annotations

from typing import Optional

from .schemas import INVOICE_TRANSITIONS, SHIPMENT_ORDER, CanonicalState


def is_shipment_transition_valid(
    from_state: Optional[CanonicalState],
    to_state: CanonicalState,
) -> bool:
    """Shipment transitions are rank-monotonic; any forward move is valid."""
    if to_state not in SHIPMENT_ORDER:
        return False
    if from_state is None:
        return True
    if from_state not in SHIPMENT_ORDER:
        return False
    return SHIPMENT_ORDER.index(to_state) >= SHIPMENT_ORDER.index(from_state)


def is_invoice_transition_valid(
    from_state: Optional[CanonicalState],
    to_state: CanonicalState,
) -> bool:
    """Invoice transitions follow an explicit DAG."""
    valid = INVOICE_TRANSITIONS.get(from_state, set())
    return to_state in valid


def is_transition_valid(
    entity_type: str,
    from_state: Optional[CanonicalState],
    to_state: Optional[CanonicalState],
) -> bool:
    """Return True if the transition is legal for the given entity type."""
    if to_state is None:
        return True  # UNCLASSIFIED events have no state transition
    if entity_type == "SHIPMENT":
        return is_shipment_transition_valid(from_state, to_state)
    if entity_type == "INVOICE":
        return is_invoice_transition_valid(from_state, to_state)
    return False


def project_shipment_state(
    states_with_times: list[tuple[CanonicalState, object]],
) -> Optional[tuple[CanonicalState, object]]:
    """Return the furthest-progressed (rank-max) state and its timestamp.

    Out-of-order events are silently skipped in projection (still recorded in
    the log for audit).
    """
    best: Optional[tuple[CanonicalState, object]] = None
    best_rank = -1
    for state, event_at in states_with_times:
        if state not in SHIPMENT_ORDER:
            continue
        rank = SHIPMENT_ORDER.index(state)
        if rank > best_rank:
            best_rank = rank
            best = (state, event_at)
    return best


def project_invoice_state(
    states_with_times: list[tuple[CanonicalState, object]],
) -> Optional[tuple[CanonicalState, object]]:
    """Fold invoice events in business-time order through the transition DAG.

    Returns the terminal (or last valid) state and its timestamp.
    Events that would create an invalid transition are skipped in projection.
    """
    # states_with_times is already sorted by event_at ascending
    current: Optional[CanonicalState] = None
    current_at: Optional[object] = None
    for state, event_at in states_with_times:
        if is_invoice_transition_valid(current, state):
            current = state
            current_at = event_at
    if current is None:
        return None
    return (current, current_at)


def compute_current_state(
    entity_type: str,
    events: list[tuple[CanonicalState, object]],
) -> Optional[tuple[Optional[CanonicalState], object]]:
    """Compute the projected current state from a business-time-sorted event list.

    *events* is a list of (canonical_state, event_at) tuples, sorted ascending
    by event_at.  Returns (state, event_at) or None if no valid events.
    """
    if not events:
        return None
    if entity_type == "SHIPMENT":
        return project_shipment_state(events)
    if entity_type == "INVOICE":
        return project_invoice_state(events)
    return None
