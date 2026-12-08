"""Unit tests for hybrid offline/online gift-card protection and reconciliation."""

from datetime import UTC, date, datetime
from uuid import uuid4

import pytest

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.gift_cards import (
    authorize_offline_redemption,
    compute_offline_allowance,
)
from pos_ledger.domain.models import (
    EntityNotFoundError,
    EventType,
    GiftCardLease,
    GiftCardState,
    InsufficientFundsError,
    LeaseLimitExceededError,
    LedgerEvent,
    LedgerState,
)
from pos_ledger.domain.projector import apply_event

DAY = date(2026, 12, 8)
CFG = LedgerConfig(
    gift_card_max_offline_overspend_minor=2000,
    gift_card_per_store_offline_cap_minor=2500,
    gift_card_max_concurrent_unleased_stores=5,
)


def _gc_ev(etype: EventType, store_id: str, payload: dict[str, object], seq: int) -> LedgerEvent:
    return LedgerEvent(
        event_id=uuid4(),
        event_type=etype,
        store_id=store_id,
        terminal_id="T-1",
        occurred_at=datetime(2026, 12, 8, 12, 0, tzinfo=UTC),
        business_day=DAY,
        payload=payload,
        ingest_seq=seq,
    )


def test_gift_card_online_exact_redemption_declines_second_spend() -> None:
    # Arrange (Page 6 worked example: Card balance $30, two $20 online redemptions)
    state = LedgerState()
    apply_event(
        state,
        _gc_ev(EventType.GIFTCARD_ISSUED, "HQ", {"card_id": "GC-1", "balance_minor": 3000}, 1),
        CFG,
    )
    spend_1 = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-1",
        {"card_id": "GC-1", "amount_minor": 2000, "mode": "online"},
        2,
    )
    spend_2 = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-2",
        {"card_id": "GC-1", "amount_minor": 2000, "mode": "online"},
        3,
    )

    # Act
    apply_event(state, spend_1, CFG)

    # Assert
    assert state.gift_cards["GC-1"].balance_minor == 1000
    with pytest.raises(InsufficientFundsError, match="Insufficient online funds"):
        apply_event(state, spend_2, CFG)
    assert state.gift_cards["GC-1"].balance_minor == 1000


def test_gift_card_offline_overspend_bounded_and_flagged() -> None:
    # Arrange (Page 6 worked example: $30 balance, offline limit $25, offline at X and Y)
    state = LedgerState()
    apply_event(
        state,
        _gc_ev(
            EventType.GIFTCARD_ISSUED,
            "HQ",
            {
                "card_id": "GC-OFF",
                "balance_minor": 3000,
                "max_offline_overspend_minor": 2000,
                "per_store_offline_cap_minor": 2500,
            },
            1,
        ),
        CFG,
    )
    ev_x = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-X",
        {"card_id": "GC-OFF", "amount_minor": 2500, "mode": "offline"},
        2,
    )
    ev_y = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-Y",
        {"card_id": "GC-OFF", "amount_minor": 2500, "mode": "offline"},
        3,
    )

    # Act
    apply_event(state, ev_x, CFG)
    apply_event(state, ev_y, CFG)

    # Assert: worst-case overspend is $20 (2000 minor), card flagged, audit recorded
    card = state.gift_cards["GC-OFF"]
    assert card.balance_minor == -2000
    assert card.flagged_overspend is True
    assert card.overspend_minor == 2000
    assert len(state.gift_card_overspends) == 1
    assert state.gift_card_overspends[0].overspend_minor == 2000
    assert state.gift_card_overspends[0].store_id == "store-Y"


def test_hybrid_lease_vs_fallback_allowance_bounds_overspend() -> None:
    # Arrange: card with $50 balance, $30 leased to store-H, H_c=$20 across K_max=5 unleased
    card = GiftCardState(
        card_id="GC-HYB",
        balance_minor=5000,
        leased_total_minor=3000,
        max_offline_overspend_minor=2000,
        per_store_offline_cap_minor=1500,
    )
    lease_h = GiftCardLease(
        card_id="GC-HYB", store_id="store-H", leased_minor=3000, spent_minor=500
    )

    # Act
    leased_allowance = compute_offline_allowance(card, lease_h, max_concurrent_unleased_stores=5)
    unleased_allowance = compute_offline_allowance(card, None, max_concurrent_unleased_stores=5)
    ok_decision = authorize_offline_redemption(unleased_allowance, 0, 400)
    deny_decision = authorize_offline_redemption(unleased_allowance, 400, 100)

    # Assert
    assert leased_allowance == 2500
    assert unleased_allowance == 400  # min(1500, 2000 // 5)
    assert ok_decision.approved is True
    assert deny_decision.approved is False
    assert deny_decision.reason == "exceeds_offline_allowance"


def test_lease_blocks_over_grant_and_online_over_leased_spend() -> None:
    # Arrange
    state = LedgerState()
    apply_event(
        state,
        _gc_ev(EventType.GIFTCARD_ISSUED, "HQ", {"card_id": "GC-L", "balance_minor": 3000}, 1),
        CFG,
    )
    apply_event(
        state,
        _gc_ev(
            EventType.GIFTCARD_LEASE_GRANTED,
            "store-A",
            {"card_id": "GC-L", "leased_minor": 2000},
            2,
        ),
        CFG,
    )

    # Act & Assert: cannot lease another 1500 (only 1000 unleased)
    with pytest.raises(LeaseLimitExceededError):
        apply_event(
            state,
            _gc_ev(
                EventType.GIFTCARD_LEASE_GRANTED,
                "store-B",
                {"card_id": "GC-L", "leased_minor": 1500},
                3,
            ),
            CFG,
        )

    # Online spend cannot dip into leased reserve
    with pytest.raises(InsufficientFundsError):
        apply_event(
            state,
            _gc_ev(
                EventType.GIFTCARD_REDEEM,
                "store-C",
                {"card_id": "GC-L", "amount_minor": 1500, "mode": "online"},
                4,
            ),
            CFG,
        )


def test_online_redeem_unknown_card_raises_not_found() -> None:
    # Arrange
    state = LedgerState()

    # Act & Assert
    with pytest.raises(EntityNotFoundError):
        apply_event(
            state,
            _gc_ev(
                EventType.GIFTCARD_REDEEM,
                "store-1",
                {"card_id": "MISSING", "amount_minor": 100, "mode": "online"},
                1,
            ),
            CFG,
        )
