"""Unified deterministic event projection dispatcher."""

from datetime import date
from uuid import NAMESPACE_DNS, UUID, uuid5

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.gift_cards import (
    apply_giftcard_issued,
    apply_giftcard_lease_granted,
    apply_giftcard_redeem,
)
from pos_ledger.domain.loyalty import apply_loyalty_burn, apply_loyalty_earn
from pos_ledger.domain.models import EventType, LedgerEvent, LedgerState
from pos_ledger.domain.totals import apply_day_closed, apply_return, apply_sale, apply_void


def deterministic_day_close_event_id(store_id: str, business_day: date) -> UUID:
    """Return a stable UUIDv5 for idempotent store-day close events."""
    return uuid5(NAMESPACE_DNS, f"pos-ledger:day-close:{store_id}:{business_day.isoformat()}")


def apply_event(
    state: LedgerState,
    event: LedgerEvent,
    config: LedgerConfig,
    *,
    dedup: bool = True,
) -> bool:
    """Apply a single LedgerEvent deterministically to state; returns True if applied."""
    if dedup and event.event_id in state.seen_event_ids:
        return False

    _dispatch_event(state, event, config)
    if dedup:
        state.seen_event_ids.add(event.event_id)
    if event.ingest_seq > state.max_ingest_seq:
        state.max_ingest_seq = event.ingest_seq
    return True


def _dispatch_event(state: LedgerState, event: LedgerEvent, config: LedgerConfig) -> None:
    """Route an event to its pure domain transition handler."""
    etype = event.event_type
    if etype == EventType.SALE:
        apply_sale(state, event)
    elif etype == EventType.RETURN:
        apply_return(state, event)
    elif etype == EventType.VOID:
        apply_void(state, event)
    elif etype == EventType.DAY_CLOSED:
        apply_day_closed(state, event)
    elif etype == EventType.GIFTCARD_ISSUED:
        apply_giftcard_issued(state, event, config)
    elif etype == EventType.GIFTCARD_LEASE_GRANTED:
        apply_giftcard_lease_granted(state, event)
    elif etype == EventType.GIFTCARD_REDEEM:
        apply_giftcard_redeem(state, event, config)
    elif etype == EventType.LOYALTY_EARN:
        apply_loyalty_earn(state, event)
    elif etype == EventType.LOYALTY_BURN:
        apply_loyalty_burn(state, event, grace_floor=config.loyalty_negative_grace_floor)
