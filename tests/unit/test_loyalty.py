"""Unit tests for commutative PN-Counter loyalty balances and negative policy."""

import random
from datetime import UTC, date, datetime
from uuid import uuid4

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.models import EventType, LedgerEvent, LedgerState
from pos_ledger.domain.projector import apply_event

DAY = date(2026, 12, 8)
CFG = LedgerConfig(loyalty_negative_grace_floor=-500)


def _loy_ev(etype: EventType, store_id: str, account_id: str, points: int, seq: int) -> LedgerEvent:
    return LedgerEvent(
        event_id=uuid4(),
        event_type=etype,
        store_id=store_id,
        terminal_id="T-1",
        occurred_at=datetime(2026, 12, 8, 12, 0, tzinfo=UTC),
        business_day=DAY,
        payload={"account_id": account_id, "points": points},
        ingest_seq=seq,
    )


def test_loyalty_merge_order_independent_and_freezes_negative_balance() -> None:
    # Arrange (Page 6 worked example: 500 pts, store X burns 300, store Y burns 300)
    earn = _loy_ev(EventType.LOYALTY_EARN, "store-A", "ACC-1", 500, 1)
    burn_x = _loy_ev(EventType.LOYALTY_BURN, "store-X", "ACC-1", 300, 2)
    burn_y = _loy_ev(EventType.LOYALTY_BURN, "store-Y", "ACC-1", 300, 3)

    # Act: apply in two opposite arrival orders
    state_1 = LedgerState()
    for ev in (earn, burn_x, burn_y):
        apply_event(state_1, ev, CFG)

    state_2 = LedgerState()
    for ev in (burn_y, burn_x, earn):
        apply_event(state_2, ev, CFG)

    # Assert: both converge to -100, frozen, within grace floor (-100 >= -500)
    acc_1 = state_1.loyalty_accounts["ACC-1"]
    acc_2 = state_2.loyalty_accounts["ACC-1"]
    assert acc_1.balance == -100
    assert acc_2.balance == -100
    assert acc_1.burn_frozen is True
    assert acc_2.burn_frozen is True
    assert acc_1.fraud_flagged is False
    assert len(state_1.loyalty_negative_events) == 1


def test_loyalty_pn_counter_converges_across_50_random_permutations() -> None:
    # Arrange
    rng = random.Random(42)  # noqa: S311 - deterministic shuffle for property test
    events = [
        _loy_ev(EventType.LOYALTY_EARN, f"S-{i % 5}", "ACC-PERM", 100 + i * 10, i)
        for i in range(15)
    ] + [
        _loy_ev(EventType.LOYALTY_BURN, f"S-{i % 4}", "ACC-PERM", 80 + i * 5, 20 + i)
        for i in range(15)
    ]
    expected_balance = sum(100 + i * 10 for i in range(15)) - sum(80 + i * 5 for i in range(15))

    # Act & Assert
    for _ in range(50):
        shuffled = list(events)
        rng.shuffle(shuffled)
        st = LedgerState()
        for ev in shuffled:
            apply_event(st, ev, CFG)
        assert st.loyalty_accounts["ACC-PERM"].balance == expected_balance


def test_loyalty_debt_repayment_unfreezes_and_severe_debt_flags_fraud() -> None:
    # Arrange
    state = LedgerState()
    big_burn = _loy_ev(EventType.LOYALTY_BURN, "store-Z", "ACC-FRAUD", 600, 1)
    repay = _loy_ev(EventType.LOYALTY_EARN, "store-Z", "ACC-FRAUD", 650, 2)

    # Act 1: drop below -500 grace floor
    apply_event(state, big_burn, CFG)
    acc = state.loyalty_accounts["ACC-FRAUD"]
    assert acc.balance == -600
    assert acc.burn_frozen is True
    assert acc.fraud_flagged is True

    # Act 2: repay debt
    apply_event(state, repay, CFG)
    repaid = state.loyalty_accounts["ACC-FRAUD"]
    assert repaid.balance == 50
    assert repaid.burn_frozen is False
    assert repaid.fraud_flagged is True  # audit flag remains sticky
