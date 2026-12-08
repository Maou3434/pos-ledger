"""Pure commutative PN-Counter loyalty rules and negative-balance policy."""

from pos_ledger.domain.models import (
    InvalidEventError,
    LedgerEvent,
    LedgerState,
    LoyaltyAccount,
    LoyaltyNegativeEvent,
)


def _ensure_loyalty_account(state: LedgerState, account_id: str) -> LoyaltyAccount:
    """Return existing loyalty account or create a zeroed PN-Counter account."""
    account = state.loyalty_accounts.get(account_id)
    if account is None:
        account = LoyaltyAccount(account_id=account_id)
        state.loyalty_accounts[account_id] = account
    return account


def _parse_loyalty_payload(event: LedgerEvent) -> tuple[str, int]:
    """Validate and return (account_id, points) for loyalty earn/burn events."""
    account_id = event.payload.get("account_id")
    points = event.payload.get("points")
    if not isinstance(account_id, str) or not account_id.strip():
        raise InvalidEventError(f"{event.event_type} requires non-empty account_id")
    if isinstance(points, bool) or not isinstance(points, int) or points <= 0:
        raise InvalidEventError(f"{event.event_type} requires positive integer points")
    return account_id.strip(), points


def apply_loyalty_earn(state: LedgerState, event: LedgerEvent) -> LoyaltyAccount:
    """Apply a commutative earn delta and unfreeze burning once debt is repaid."""
    account_id, points = _parse_loyalty_payload(event)
    account = _ensure_loyalty_account(state, account_id)
    account.earned_total += points
    account.balance = account.earned_total - account.burned_total
    if account.balance >= 0:
        account.burn_frozen = False
    return account


def apply_loyalty_burn(
    state: LedgerState,
    event: LedgerEvent,
    grace_floor: int = -500,
) -> LoyaltyNegativeEvent | None:
    """Apply a commutative burn delta and enforce negative-balance debt/freeze policy."""
    account_id, points = _parse_loyalty_payload(event)
    account = _ensure_loyalty_account(state, account_id)
    account.burned_total += points
    account.balance = account.earned_total - account.burned_total
    if account.balance >= 0:
        return None

    account.burn_frozen = True
    if account.balance < grace_floor:
        account.fraud_flagged = True

    neg_event = LoyaltyNegativeEvent(
        account_id=account.account_id,
        store_id=event.store_id,
        event_id=event.event_id,
        resulting_balance=account.balance,
        fraud_flagged=account.fraud_flagged,
        occurred_at=event.occurred_at,
    )
    state.loyalty_negative_events.append(neg_event)
    return neg_event
