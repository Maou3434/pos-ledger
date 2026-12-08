"""Deterministic advisory lock ordering for concurrent PostgreSQL transactions."""

from uuid import UUID

from pos_ledger.domain.models import EventType, LedgerEvent

LOCK_NS_STORE = 1
LOCK_NS_CARD = 2
LOCK_NS_LOYALTY = 3
LOCK_NS_SALE = 4
LOCK_NS_REBUILD = 99


def _extract_sale_lock_key(ev: LedgerEvent) -> str | None:
    """Canonicalize sale_id UUID for advisory locking, safely ignoring malformed inputs."""
    if "sale_id" not in ev.payload:
        return str(ev.event_id) if ev.event_type == EventType.SALE else None
    raw = ev.payload.get("sale_id")
    if isinstance(raw, UUID):
        return str(raw)
    if isinstance(raw, str):
        try:
            return str(UUID(raw))
        except ValueError:
            return None
    return None


def _add_event_lock_keys(ev: LedgerEvent, pairs: set[tuple[int, str]]) -> None:
    """Collect entity advisory lock keys for a single LedgerEvent."""
    pairs.add((LOCK_NS_STORE, ev.store_id))
    if ev.event_type in (EventType.SALE, EventType.RETURN, EventType.VOID):
        sale_key = _extract_sale_lock_key(ev)
        if sale_key is not None:
            pairs.add((LOCK_NS_SALE, sale_key))
        return

    if ev.event_type in (
        EventType.GIFTCARD_ISSUED,
        EventType.GIFTCARD_LEASE_GRANTED,
        EventType.GIFTCARD_REDEEM,
    ):
        card_id = ev.payload.get("card_id")
        if isinstance(card_id, str) and card_id.strip():
            pairs.add((LOCK_NS_CARD, card_id.strip()))
        return

    if ev.event_type in (EventType.LOYALTY_EARN, EventType.LOYALTY_BURN):
        acc_id = ev.payload.get("account_id")
        if isinstance(acc_id, str) and acc_id.strip():
            pairs.add((LOCK_NS_LOYALTY, acc_id.strip()))


def collect_sorted_lock_keys(events: list[LedgerEvent]) -> tuple[list[int], list[str]]:
    """Collect deduplicated, canonically sorted (namespace, key) pairs for a batch."""
    pairs: set[tuple[int, str]] = set()
    for ev in events:
        _add_event_lock_keys(ev, pairs)

    ordered = sorted(pairs)
    return [ns for ns, _ in ordered], [key for _, key in ordered]
