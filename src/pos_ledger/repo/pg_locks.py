"""Deterministic advisory lock ordering for concurrent PostgreSQL transactions."""

from pos_ledger.domain.models import EventType, LedgerEvent

LOCK_NS_STORE = 1
LOCK_NS_CARD = 2
LOCK_NS_LOYALTY = 3
LOCK_NS_REBUILD = 99


def collect_sorted_lock_keys(events: list[LedgerEvent]) -> tuple[list[int], list[str]]:
    """Collect deduplicated, canonically sorted (namespace, key) pairs for a batch."""
    pairs: set[tuple[int, str]] = set()
    for ev in events:
        pairs.add((LOCK_NS_STORE, ev.store_id))
        if ev.event_type in (
            EventType.GIFTCARD_ISSUED,
            EventType.GIFTCARD_LEASE_GRANTED,
            EventType.GIFTCARD_REDEEM,
        ):
            card_id = ev.payload.get("card_id")
            if isinstance(card_id, str) and card_id.strip():
                pairs.add((LOCK_NS_CARD, card_id.strip()))
        elif ev.event_type in (EventType.LOYALTY_EARN, EventType.LOYALTY_BURN):
            acc_id = ev.payload.get("account_id")
            if isinstance(acc_id, str) and acc_id.strip():
                pairs.add((LOCK_NS_LOYALTY, acc_id.strip()))

    ordered = sorted(pairs)
    return [ns for ns, _ in ordered], [key for _, key in ordered]
