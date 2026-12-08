"""Pure hybrid offline/online gift-card protection and reconciliation rules."""

from typing import Any
from uuid import UUID

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.models import (
    EntityNotFoundError,
    EventType,
    GiftCardLease,
    GiftCardOfflineUsage,
    GiftCardOverspend,
    GiftCardState,
    InsufficientFundsError,
    InvalidEventError,
    LeaseLimitExceededError,
    LedgerEvent,
    LedgerState,
    OfflineAuthDecision,
    QuarantinedEvent,
    QuarantineReason,
    deterministic_lease_id,
    deterministic_quarantine_id,
)


def compute_offline_allowance(
    card: GiftCardState,
    lease: GiftCardLease | None,
    max_concurrent_unleased_stores: int,
    offline_usage_spent_minor: int = 0,
) -> int:
    """Compute the remaining offline spend allowed for a card at a given store."""
    if lease is not None and lease.leased_minor > 0:
        return max(0, lease.leased_minor - lease.spent_minor)
    divisor = max(1, max_concurrent_unleased_stores)
    fallback_budget = card.max_offline_overspend_minor // divisor
    per_store_cap = min(card.per_store_offline_cap_minor, fallback_budget)
    return max(0, per_store_cap - max(0, offline_usage_spent_minor))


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


def _parse_redeem_mode(event: LedgerEvent) -> str:
    """Validate and normalize gift-card redemption mode ('online' or 'offline')."""
    raw_mode = event.payload.get("mode", "offline")
    if not isinstance(raw_mode, str) or raw_mode.lower() not in ("online", "offline"):
        raise InvalidEventError(f"Invalid gift-card redeem mode: {raw_mode!r}")
    return raw_mode.lower()


def _parse_uuid_value(raw: Any) -> UUID:
    """Parse a UUID from a UUID object or canonical string."""
    if isinstance(raw, UUID):
        return raw
    if isinstance(raw, str):
        return UUID(raw)
    raise ValueError(f"Invalid UUID value: {raw!r}")


def _record_gc_quarantine(
    state: LedgerState,
    event: LedgerEvent,
    reason: QuarantineReason,
    detail: str,
    amount_minor: int,
) -> None:
    """Record a non-mutating quarantined gift-card event with deterministic detected_at."""
    card_id = str(event.payload.get("card_id", "")).strip()
    state.quarantined_events[event.event_id] = QuarantinedEvent(
        quarantine_id=deterministic_quarantine_id(event.event_id),
        event_id=event.event_id,
        event_type=str(EventType.GIFTCARD_REDEEM),
        store_id=event.store_id,
        entity_id=card_id,
        reason_code=str(reason),
        detail=detail,
        amount_minor=amount_minor,
        detected_at=event.occurred_at,
        resolved=False,
    )


def apply_giftcard_issued(state: LedgerState, event: LedgerEvent, config: LedgerConfig) -> None:
    """Create or top up a gift card in the projection state."""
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
            fallback_epoch=0,
        )
        return

    existing.balance_minor += balance_minor
    if existing.balance_minor < 0:
        existing.overspend_minor = -existing.balance_minor
    elif balance_minor > 0:
        existing.overspend_minor = 0
        existing.fallback_epoch += 1


def apply_giftcard_lease_granted(state: LedgerState, event: LedgerEvent) -> None:
    """Grant or top up a store-level escrow lease against available card funds."""
    card_id = _required_str_payload(event, "card_id")
    amount_minor = _positive_int_payload(event, "leased_minor")
    raw_lease_id = event.payload.get("lease_id")
    parsed_lease_id: UUID | None = None
    if raw_lease_id is not None:
        try:
            parsed_lease_id = _parse_uuid_value(raw_lease_id)
        except ValueError as exc:
            raise InvalidEventError(f"Invalid lease_id UUID: {raw_lease_id!r}") from exc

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
            spent_minor=0,
            lease_id=parsed_lease_id or deterministic_lease_id(card_id, event.store_id, 1),
            lease_epoch=1,
        )
        return

    if lease.lease_id is None:
        lease.lease_id = parsed_lease_id or deterministic_lease_id(
            card_id, event.store_id, lease.lease_epoch
        )
    lease.leased_minor += amount_minor


def apply_giftcard_redeem(
    state: LedgerState,
    event: LedgerEvent,
    config: LedgerConfig,
) -> GiftCardOverspend | None:
    """Apply an online (strict) or offline (centrally enforced or quarantined) redemption."""
    card_id = _required_str_payload(event, "card_id")
    amount_minor = _positive_int_payload(event, "amount_minor")
    mode = _parse_redeem_mode(event)

    card = state.gift_cards.get(card_id)
    if mode == "online":
        if card is None:
            raise EntityNotFoundError(f"Gift card {card_id} not found")
        available = card.balance_minor - card.leased_total_minor
        if amount_minor > available:
            raise InsufficientFundsError(
                f"Insufficient online funds on {card_id}: "
                f"requested {amount_minor}, have {available}"
            )
        card.balance_minor -= amount_minor
        return None

    if card is None:
        _record_gc_quarantine(
            state,
            event,
            QuarantineReason.GC_UNKNOWN_CARD,
            f"Offline redemption for unknown gift card {card_id}",
            amount_minor,
        )
        return None

    lease = state.gift_card_leases.get((card_id, event.store_id))
    if lease is not None and lease.leased_minor > 0:
        return _apply_leased_offline_redeem(state, card, lease, event, amount_minor)
    return _apply_unleased_offline_redeem(state, card, event, config, amount_minor)


def _validate_leased_auth_evidence(
    state: LedgerState,
    card: GiftCardState,
    lease: GiftCardLease,
    event: LedgerEvent,
    amount_minor: int,
) -> bool:
    """Require and validate lease_id for leased offline gift-card redemptions."""
    raw_lease_id = event.payload.get("lease_id")
    if raw_lease_id is None:
        _record_gc_quarantine(
            state,
            event,
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE,
            f"Missing lease_id for leased store {event.store_id} on {card.card_id}",
            amount_minor,
        )
        return False
    try:
        supplied_id = _parse_uuid_value(raw_lease_id)
    except ValueError:
        _record_gc_quarantine(
            state,
            event,
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE,
            f"Malformed lease_id {raw_lease_id!r} for {card.card_id}",
            amount_minor,
        )
        return False
    expected_id = lease.lease_id or deterministic_lease_id(
        card.card_id, event.store_id, lease.lease_epoch
    )
    if supplied_id != expected_id:
        _record_gc_quarantine(
            state,
            event,
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE,
            f"Mismatched lease_id {supplied_id} for {card.card_id} at {event.store_id}",
            amount_minor,
        )
        return False
    return True


def _apply_leased_offline_redeem(
    state: LedgerState,
    card: GiftCardState,
    lease: GiftCardLease,
    event: LedgerEvent,
    amount_minor: int,
) -> GiftCardOverspend | None:
    """Validate mandatory lease_id and consume from store escrow lease without fallback."""
    if not _validate_leased_auth_evidence(state, card, lease, event, amount_minor):
        return None

    if lease.spent_minor + amount_minor > lease.leased_minor:
        _record_gc_quarantine(
            state,
            event,
            QuarantineReason.GC_EXCEEDS_LEASE_ALLOWANCE,
            f"Lease allowance exceeded for {card.card_id} at {event.store_id}",
            amount_minor,
        )
        return None

    prev_balance = card.balance_minor
    lease.spent_minor += amount_minor
    card.leased_total_minor = max(0, card.leased_total_minor - amount_minor)
    card.balance_minor -= amount_minor
    return _record_overspend_if_negative(state, card, event, prev_balance)


def _validate_unleased_auth_evidence(
    state: LedgerState,
    card: GiftCardState,
    event: LedgerEvent,
    amount_minor: int,
) -> bool:
    """Validate unleased auth evidence; quarantine and return False on mismatch."""
    if event.payload.get("lease_id") is not None:
        _record_gc_quarantine(
            state,
            event,
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE,
            f"Supplied lease_id for unleased store {event.store_id} on {card.card_id}",
            amount_minor,
        )
        return False

    raw_epoch = event.payload.get("auth_epoch")
    if (
        isinstance(raw_epoch, bool)
        or not isinstance(raw_epoch, int)
        or raw_epoch != card.fallback_epoch
    ):
        _record_gc_quarantine(
            state,
            event,
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE,
            f"Missing or invalid auth_epoch {raw_epoch!r} "
            f"(expected {card.fallback_epoch}) for {card.card_id}",
            amount_minor,
        )
        return False
    return True


def _apply_unleased_offline_redeem(
    state: LedgerState,
    card: GiftCardState,
    event: LedgerEvent,
    config: LedgerConfig,
    amount_minor: int,
) -> GiftCardOverspend | None:
    """Validate unleased auth evidence, cumulative fallback cap, and hard overspend bound."""
    if not _validate_unleased_auth_evidence(state, card, event, amount_minor):
        return None

    usage_key = (card.card_id, event.store_id, card.fallback_epoch)
    usage = state.offline_usage.get(usage_key)
    spent_so_far = usage.spent_minor if usage is not None else 0
    remaining = compute_offline_allowance(
        card,
        None,
        config.gift_card_max_concurrent_unleased_stores,
        offline_usage_spent_minor=spent_so_far,
    )
    if amount_minor > remaining:
        _record_gc_quarantine(
            state,
            event,
            QuarantineReason.GC_EXCEEDS_FALLBACK_ALLOWANCE,
            f"Unleased fallback allowance exceeded for {card.card_id} at {event.store_id}",
            amount_minor,
        )
        return None

    projected_unleased = card.balance_minor - card.leased_total_minor - amount_minor
    if max(0, -projected_unleased) > card.max_offline_overspend_minor:
        _record_gc_quarantine(
            state,
            event,
            QuarantineReason.GC_EXCEEDS_HARD_OVERSPEND_BOUND,
            f"Hard overspend bound {card.max_offline_overspend_minor} exceeded for {card.card_id}",
            amount_minor,
        )
        return None

    if usage is None:
        usage = GiftCardOfflineUsage(
            card_id=card.card_id,
            store_id=event.store_id,
            fallback_epoch=card.fallback_epoch,
            spent_minor=0,
        )
        state.offline_usage[usage_key] = usage
    prev_balance = card.balance_minor
    usage.spent_minor += amount_minor
    card.balance_minor -= amount_minor
    return _record_overspend_if_negative(state, card, event, prev_balance)


def _record_overspend_if_negative(
    state: LedgerState,
    card: GiftCardState,
    event: LedgerEvent,
    prev_balance: int,
) -> GiftCardOverspend | None:
    """Flag card and record incremental overspend audit entry if balance dipped negative."""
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
