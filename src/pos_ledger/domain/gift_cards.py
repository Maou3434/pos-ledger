"""Pure hybrid offline/online gift-card protection and reconciliation rules."""

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.models import (
    EntityNotFoundError,
    GiftCardLease,
    GiftCardOverspend,
    GiftCardState,
    InsufficientFundsError,
    InvalidEventError,
    LeaseLimitExceededError,
    LedgerEvent,
    LedgerState,
    OfflineAuthDecision,
)


def compute_offline_allowance(
    card: GiftCardState,
    lease: GiftCardLease | None,
    max_concurrent_unleased_stores: int,
) -> int:
    """Compute the maximum offline spend allowed for a card at a given store."""
    if lease is not None and lease.leased_minor > lease.spent_minor:
        return lease.leased_minor - lease.spent_minor
    divisor = max(1, max_concurrent_unleased_stores)
    fallback_budget = card.max_offline_overspend_minor // divisor
    return min(card.per_store_offline_cap_minor, fallback_budget)


def authorize_offline_redemption(
    allowance_minor: int,
    already_spent_offline_minor: int,
    amount_minor: int,
) -> OfflineAuthDecision:
    """Pure terminal rule determining whether an offline gift-card spend is permitted."""
    if amount_minor <= 0:
        return OfflineAuthDecision(False, allowance_minor, "amount_must_be_positive")
    if already_spent_offline_minor + amount_minor > allowance_minor:
        return OfflineAuthDecision(False, allowance_minor, "exceeds_offline_allowance")
    return OfflineAuthDecision(True, allowance_minor, "approved_within_offline_allowance")


def _positive_int_payload(event: LedgerEvent, key: str, allow_zero: bool = False) -> int:
    """Extract and validate an integer field in minor units."""
    val = event.payload.get(key)
    min_val = 0 if allow_zero else 1
    if isinstance(val, bool) or not isinstance(val, int) or val < min_val:
        raise InvalidEventError(f"{event.event_type} invalid integer field {key}")
    return val


def _required_str_payload(event: LedgerEvent, key: str) -> str:
    """Extract a required non-empty string field from payload."""
    val = event.payload.get(key)
    if not isinstance(val, str) or not val.strip():
        raise InvalidEventError(f"{event.event_type} missing string field {key}")
    return val.strip()


def apply_giftcard_issued(state: LedgerState, event: LedgerEvent, config: LedgerConfig) -> None:
    """Create or initialize a gift card in the projection state."""
    card_id = _required_str_payload(event, "card_id")
    balance_minor = _positive_int_payload(event, "balance_minor", allow_zero=True)
    max_over = event.payload.get(
        "max_offline_overspend_minor", config.gift_card_max_offline_overspend_minor
    )
    per_cap = event.payload.get(
        "per_store_offline_cap_minor", config.gift_card_per_store_offline_cap_minor
    )
    if (
        isinstance(max_over, bool)
        or not isinstance(max_over, int)
        or max_over < 0
        or isinstance(per_cap, bool)
        or not isinstance(per_cap, int)
        or per_cap < 0
    ):
        raise InvalidEventError("Invalid gift-card limit configuration in payload")

    existing = state.gift_cards.get(card_id)
    if existing is None:
        state.gift_cards[card_id] = GiftCardState(
            card_id=card_id,
            balance_minor=balance_minor,
            max_offline_overspend_minor=max_over,
            per_store_offline_cap_minor=per_cap,
        )
        return
    existing.balance_minor += balance_minor


def apply_giftcard_lease_granted(state: LedgerState, event: LedgerEvent) -> None:
    """Grant or top up a store-level escrow lease against available card funds."""
    card_id = _required_str_payload(event, "card_id")
    amount_minor = _positive_int_payload(event, "leased_minor")
    card = state.gift_cards.get(card_id)
    if card is None:
        raise EntityNotFoundError(f"Gift card {card_id} not found")
    available = card.balance_minor - card.leased_total_minor
    if amount_minor > available:
        raise LeaseLimitExceededError(
            f"Requested lease {amount_minor} exceeds available {available} for {card_id}"
        )

    card.leased_total_minor += amount_minor
    key = (card_id, event.store_id)
    lease = state.gift_card_leases.get(key)
    if lease is None:
        state.gift_card_leases[key] = GiftCardLease(
            card_id=card_id,
            store_id=event.store_id,
            leased_minor=amount_minor,
        )
    else:
        lease.leased_minor += amount_minor


def apply_giftcard_redeem(
    state: LedgerState,
    event: LedgerEvent,
    config: LedgerConfig,
) -> GiftCardOverspend | None:
    """Apply an online (strict) or offline (bounded + flagged) gift-card redemption."""
    card_id = _required_str_payload(event, "card_id")
    amount_minor = _positive_int_payload(event, "amount_minor")
    mode = str(event.payload.get("mode", "offline")).lower()

    card = state.gift_cards.get(card_id)
    if card is None:
        if mode == "online":
            raise EntityNotFoundError(f"Gift card {card_id} not found")
        card = GiftCardState(
            card_id=card_id,
            balance_minor=0,
            max_offline_overspend_minor=config.gift_card_max_offline_overspend_minor,
            per_store_offline_cap_minor=config.gift_card_per_store_offline_cap_minor,
        )
        state.gift_cards[card_id] = card

    if mode == "online":
        available = card.balance_minor - card.leased_total_minor
        if amount_minor > available:
            raise InsufficientFundsError(
                f"Insufficient online funds on {card_id}: "
                f"requested {amount_minor}, have {available}"
            )
        card.balance_minor -= amount_minor
        return None

    return _apply_offline_debit(state, card, event, amount_minor)


def _apply_offline_debit(
    state: LedgerState,
    card: GiftCardState,
    event: LedgerEvent,
    amount_minor: int,
) -> GiftCardOverspend | None:
    """Debit an offline spend, consuming store lease if present and flagging overspends."""
    lease = state.gift_card_leases.get((card.card_id, event.store_id))
    if lease is not None and lease.leased_minor > lease.spent_minor:
        remaining = lease.leased_minor - lease.spent_minor
        consumed = min(amount_minor, remaining)
        lease.spent_minor += consumed
        card.leased_total_minor = max(0, card.leased_total_minor - consumed)

    prev_balance = card.balance_minor
    card.balance_minor -= amount_minor
    if card.balance_minor >= 0:
        return None

    incremental_overspend = -card.balance_minor - max(0, -prev_balance)
    card.flagged_overspend = True
    card.overspend_minor = -card.balance_minor
    overspend = GiftCardOverspend(
        card_id=card.card_id,
        store_id=event.store_id,
        event_id=event.event_id,
        overspend_minor=incremental_overspend,
        detected_at=event.occurred_at,
    )
    state.gift_card_overspends.append(overspend)
    return overspend
