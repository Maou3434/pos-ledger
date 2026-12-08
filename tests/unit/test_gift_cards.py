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
    InvalidEventError,
    LeaseLimitExceededError,
    LedgerEvent,
    LedgerState,
    QuarantineReason,
    deterministic_lease_id,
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
    # Arrange: $5 balance, H_c=$20, K_max=5 => C_fallback=400 per unleased store.
    # Valid multi-store offline spends within C_fallback push balance negative (<= H_c)
    # and get flagged, while an over-fallback spend ($25 = 2500 > 400) is quarantined.
    state = LedgerState()
    apply_event(
        state,
        _gc_ev(
            EventType.GIFTCARD_ISSUED,
            "HQ",
            {
                "card_id": "GC-OFF",
                "balance_minor": 500,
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
        {"card_id": "GC-OFF", "amount_minor": 400, "mode": "offline", "auth_epoch": 0},
        2,
    )
    ev_y = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-Y",
        {"card_id": "GC-OFF", "amount_minor": 400, "mode": "offline", "auth_epoch": 0},
        3,
    )
    ev_excess = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-Z",
        {"card_id": "GC-OFF", "amount_minor": 2500, "mode": "offline", "auth_epoch": 0},
        4,
    )

    # Act
    apply_event(state, ev_x, CFG)
    apply_event(state, ev_y, CFG)
    apply_event(state, ev_excess, CFG)

    # Assert: store-X and store-Y applied (500 - 400 - 400 = -300), store-Z quarantined
    card = state.gift_cards["GC-OFF"]
    assert card.balance_minor == -300
    assert card.flagged_overspend is True
    assert card.overspend_minor == 300
    assert len(state.gift_card_overspends) == 1
    assert state.gift_card_overspends[0].overspend_minor == 300
    assert state.gift_card_overspends[0].store_id == "store-Y"
    q = state.quarantined_events[ev_excess.event_id]
    assert q.reason_code == QuarantineReason.GC_EXCEEDS_FALLBACK_ALLOWANCE
    assert q.amount_minor == 2500
    assert q.detected_at == ev_excess.occurred_at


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
    exhausted_lease = GiftCardLease(
        card_id="GC-HYB", store_id="store-E", leased_minor=1000, spent_minor=1000
    )

    # Act
    leased_allowance = compute_offline_allowance(card, lease_h, max_concurrent_unleased_stores=5)
    exhausted_allowance = compute_offline_allowance(
        card, exhausted_lease, max_concurrent_unleased_stores=5
    )
    unleased_allowance = compute_offline_allowance(
        card, None, max_concurrent_unleased_stores=5, offline_usage_spent_minor=150
    )
    ok_decision = authorize_offline_redemption(unleased_allowance, 0, 250)
    deny_decision = authorize_offline_redemption(unleased_allowance, 250, 1)
    non_pos_decision = authorize_offline_redemption(unleased_allowance, 0, 0)

    # Assert
    assert leased_allowance == 2500
    assert exhausted_allowance == 0  # exhausted lease never falls back to C_fallback
    assert unleased_allowance == 250  # 400 - 150
    assert ok_decision.approved is True
    assert deny_decision.approved is False
    assert deny_decision.reason == "exceeds_offline_allowance"
    assert non_pos_decision.approved is False
    assert non_pos_decision.reason == "amount_must_be_positive"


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


def test_unknown_card_offline_redeem_quarantined_without_creating_card() -> None:
    # Arrange
    state = LedgerState()
    ev = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-1",
        {"card_id": "GC-GHOST", "amount_minor": 300, "mode": "offline"},
        1,
    )

    # Act
    apply_event(state, ev, CFG)

    # Assert
    assert "GC-GHOST" not in state.gift_cards
    q = state.quarantined_events[ev.event_id]
    assert q.reason_code == QuarantineReason.GC_UNKNOWN_CARD
    assert q.entity_id == "GC-GHOST"
    assert q.amount_minor == 300
    assert q.detected_at == ev.occurred_at


def test_leased_store_auth_evidence_and_no_fallback_after_exhaustion() -> None:
    # Arrange
    state = LedgerState()
    apply_event(
        state,
        _gc_ev(EventType.GIFTCARD_ISSUED, "HQ", {"card_id": "GC-LA", "balance_minor": 3000}, 1),
        CFG,
    )
    apply_event(
        state,
        _gc_ev(
            EventType.GIFTCARD_LEASE_GRANTED,
            "store-A",
            {"card_id": "GC-LA", "leased_minor": 500},
            2,
        ),
        CFG,
    )
    expected_lease_id = deterministic_lease_id("GC-LA", "store-A", 1)
    # Top-up lease preserves lease_id and lease_epoch
    apply_event(
        state,
        _gc_ev(
            EventType.GIFTCARD_LEASE_GRANTED,
            "store-A",
            {"card_id": "GC-LA", "leased_minor": 300},
            3,
        ),
        CFG,
    )
    lease = state.gift_card_leases[("GC-LA", "store-A")]
    assert lease.lease_id == expected_lease_id
    assert lease.lease_epoch == 1
    assert lease.leased_minor == 800

    # Act: bad lease_id -> quarantined; valid lease_id -> succeeds; over-lease -> quarantined
    bad_auth = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-A",
        {
            "card_id": "GC-LA",
            "amount_minor": 200,
            "mode": "offline",
            "lease_id": str(uuid4()),
        },
        4,
    )
    good_spend = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-A",
        {
            "card_id": "GC-LA",
            "amount_minor": 800,
            "mode": "offline",
            "lease_id": str(expected_lease_id),
        },
        5,
    )
    exhausted_spend = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-A",
        {
            "card_id": "GC-LA",
            "amount_minor": 100,
            "mode": "offline",
            "lease_id": str(expected_lease_id),
        },
        6,
    )

    apply_event(state, bad_auth, CFG)
    apply_event(state, good_spend, CFG)
    apply_event(state, exhausted_spend, CFG)

    # Assert
    assert state.quarantined_events[bad_auth.event_id].reason_code == (
        QuarantineReason.GC_INVALID_AUTH_EVIDENCE
    )
    assert state.quarantined_events[exhausted_spend.event_id].reason_code == (
        QuarantineReason.GC_EXCEEDS_LEASE_ALLOWANCE
    )
    assert state.gift_cards["GC-LA"].balance_minor == 2200
    assert state.gift_cards["GC-LA"].leased_total_minor == 0
    assert lease.spent_minor == 800


def test_unleased_fallback_cumulative_epoch_and_replenishment() -> None:
    # Arrange: balance 100, H_c=2000, K_max=5 => C_fallback = 400
    state = LedgerState()
    apply_event(
        state,
        _gc_ev(EventType.GIFTCARD_ISSUED, "HQ", {"card_id": "GC-EP", "balance_minor": 100}, 1),
        CFG,
    )
    # Spend 250 then 150 at store-U -> cumulative 400, balance = -300
    apply_event(
        state,
        _gc_ev(
            EventType.GIFTCARD_REDEEM,
            "store-U",
            {"card_id": "GC-EP", "amount_minor": 250, "mode": "offline", "auth_epoch": 0},
            2,
        ),
        CFG,
    )
    apply_event(
        state,
        _gc_ev(
            EventType.GIFTCARD_REDEEM,
            "store-U",
            {"card_id": "GC-EP", "amount_minor": 150, "mode": "offline", "auth_epoch": 0},
            3,
        ),
        CFG,
    )
    over_cap = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-U",
        {"card_id": "GC-EP", "amount_minor": 1, "mode": "offline", "auth_epoch": 0},
        4,
    )
    apply_event(state, over_cap, CFG)
    assert state.quarantined_events[over_cap.event_id].reason_code == (
        QuarantineReason.GC_EXCEEDS_FALLBACK_ALLOWANCE
    )

    # $0 top-up and partial negative top-up (+200 => -100) do NOT advance fallback_epoch
    apply_event(
        state,
        _gc_ev(EventType.GIFTCARD_ISSUED, "HQ", {"card_id": "GC-EP", "balance_minor": 0}, 5),
        CFG,
    )
    apply_event(
        state,
        _gc_ev(EventType.GIFTCARD_ISSUED, "HQ", {"card_id": "GC-EP", "balance_minor": 200}, 6),
        CFG,
    )
    assert state.gift_cards["GC-EP"].fallback_epoch == 0
    assert state.gift_cards["GC-EP"].overspend_minor == 100

    # Top-up +600 => balance +500 >= 0 => resets overspend_minor=0, increments fallback_epoch=1
    apply_event(
        state,
        _gc_ev(EventType.GIFTCARD_ISSUED, "HQ", {"card_id": "GC-EP", "balance_minor": 600}, 7),
        CFG,
    )
    card = state.gift_cards["GC-EP"]
    assert card.balance_minor == 500
    assert card.overspend_minor == 0
    assert card.flagged_overspend is True
    assert card.fallback_epoch == 1

    # Stale auth_epoch=0 is quarantined, fresh epoch=1 succeeds
    stale = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-U",
        {"card_id": "GC-EP", "amount_minor": 100, "mode": "offline", "auth_epoch": 0},
        8,
    )
    fresh = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-U",
        {"card_id": "GC-EP", "amount_minor": 400, "mode": "offline", "auth_epoch": 1},
        9,
    )
    apply_event(state, stale, CFG)
    apply_event(state, fresh, CFG)
    assert state.quarantined_events[stale.event_id].reason_code == (
        QuarantineReason.GC_INVALID_AUTH_EVIDENCE
    )
    assert card.balance_minor == 100


def test_hard_overspend_bound_across_more_than_k_max_stores_reserves_leases() -> None:
    # Arrange: balance 1700, 1500 leased to store-L, H_c=1000, K_max=5 => C_fallback=200.
    # Unleased headroom = 200; total unleased capacity before H_c = 1200 (6 stores).
    cfg = LedgerConfig(
        gift_card_max_offline_overspend_minor=1000,
        gift_card_per_store_offline_cap_minor=400,
        gift_card_max_concurrent_unleased_stores=5,
    )
    state = LedgerState()
    apply_event(
        state,
        _gc_ev(
            EventType.GIFTCARD_ISSUED,
            "HQ",
            {
                "card_id": "GC-HARD",
                "balance_minor": 1700,
                "max_offline_overspend_minor": 1000,
                "per_store_offline_cap_minor": 400,
            },
            1,
        ),
        cfg,
    )
    apply_event(
        state,
        _gc_ev(
            EventType.GIFTCARD_LEASE_GRANTED,
            "store-L",
            {"card_id": "GC-HARD", "leased_minor": 1500},
            2,
        ),
        cfg,
    )

    # Act: 6 unleased stores spend 200 each (= 1200), 7th unleased store exceeds H_c=1000
    for idx in range(6):
        apply_event(
            state,
            _gc_ev(
                EventType.GIFTCARD_REDEEM,
                f"store-U{idx}",
                {"card_id": "GC-HARD", "amount_minor": 200, "mode": "offline", "auth_epoch": 0},
                3 + idx,
            ),
            cfg,
        )
    seventh = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-U6",
        {"card_id": "GC-HARD", "amount_minor": 200, "mode": "offline", "auth_epoch": 0},
        9,
    )
    apply_event(state, seventh, cfg)
    # Leased store-L can still redeem its escrowed 1500
    apply_event(
        state,
        _gc_ev(
            EventType.GIFTCARD_REDEEM,
            "store-L",
            {
                "card_id": "GC-HARD",
                "amount_minor": 1500,
                "mode": "offline",
                "lease_id": str(deterministic_lease_id("GC-HARD", "store-L", 1)),
            },
            10,
        ),
        cfg,
    )

    # Assert: worst-case final balance is -1000 (== -H_c), 7th unleased spend was quarantined
    card = state.gift_cards["GC-HARD"]
    assert state.quarantined_events[seventh.event_id].reason_code == (
        QuarantineReason.GC_EXCEEDS_HARD_OVERSPEND_BOUND
    )
    assert card.balance_minor == -1000
    assert card.overspend_minor == 1000


def test_invalid_redeem_mode_and_issue_limits_raise_invalid_event_error() -> None:
    # Arrange
    state = LedgerState()
    apply_event(
        state,
        _gc_ev(EventType.GIFTCARD_ISSUED, "HQ", {"card_id": "GC-V", "balance_minor": 500}, 1),
        CFG,
    )

    # Act & Assert
    with pytest.raises(InvalidEventError, match="mode"):
        apply_event(
            state,
            _gc_ev(
                EventType.GIFTCARD_REDEEM,
                "store-1",
                {"card_id": "GC-V", "amount_minor": 100, "mode": "invalid"},
                2,
            ),
            CFG,
        )
    with pytest.raises(InvalidEventError, match="limit configuration"):
        apply_event(
            state,
            _gc_ev(
                EventType.GIFTCARD_ISSUED,
                "HQ",
                {"card_id": "GC-BAD", "balance_minor": 500, "max_offline_overspend_minor": True},
                3,
            ),
            CFG,
        )


def test_mandatory_offline_auth_evidence_rejects_missing_stale_forged_and_replays() -> None:
    # Arrange
    state = LedgerState()
    apply_event(
        state,
        _gc_ev(EventType.GIFTCARD_ISSUED, "HQ", {"card_id": "GC-AUTH", "balance_minor": 2000}, 1),
        CFG,
    )
    apply_event(
        state,
        _gc_ev(
            EventType.GIFTCARD_LEASE_GRANTED,
            "store-L",
            {"card_id": "GC-AUTH", "leased_minor": 600},
            2,
        ),
        CFG,
    )
    valid_lease_id = str(deterministic_lease_id("GC-AUTH", "store-L", 1))

    # Act 1: missing lease_id on leased store & malformed/forged lease_id -> quarantined
    missing_lease = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-L",
        {"card_id": "GC-AUTH", "amount_minor": 200, "mode": "offline"},
        3,
    )
    bad_lease_fmt = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-L",
        {"card_id": "GC-AUTH", "amount_minor": 200, "mode": "offline", "lease_id": "not-uuid"},
        4,
    )
    # Act 2: missing auth_epoch, forged lease_id on unleased store, future/stale auth_epoch
    missing_epoch = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-U",
        {"card_id": "GC-AUTH", "amount_minor": 200, "mode": "offline"},
        5,
    )
    forged_lease_unleased = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-U",
        {
            "card_id": "GC-AUTH",
            "amount_minor": 200,
            "mode": "offline",
            "lease_id": valid_lease_id,
            "auth_epoch": 0,
        },
        6,
    )
    future_epoch = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-U",
        {"card_id": "GC-AUTH", "amount_minor": 200, "mode": "offline", "auth_epoch": 1},
        7,
    )
    for ev in (missing_lease, bad_lease_fmt, missing_epoch, forged_lease_unleased, future_epoch):
        apply_event(state, ev, CFG)
        assert (
            state.quarantined_events[ev.event_id].reason_code
            == QuarantineReason.GC_INVALID_AUTH_EVIDENCE
        )

    assert state.gift_cards["GC-AUTH"].balance_minor == 2000

    # Act 3: replay same valid evidence (same event_id -> idempotent dedup; new event_id -> bounded)
    leased_ok = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-L",
        {"card_id": "GC-AUTH", "amount_minor": 600, "mode": "offline", "lease_id": valid_lease_id},
        8,
    )
    assert apply_event(state, leased_ok, CFG, dedup=True) is True
    assert apply_event(state, leased_ok, CFG, dedup=True) is False
    replayed_new_id = _gc_ev(
        EventType.GIFTCARD_REDEEM,
        "store-L",
        {"card_id": "GC-AUTH", "amount_minor": 100, "mode": "offline", "lease_id": valid_lease_id},
        9,
    )
    apply_event(state, replayed_new_id, CFG, dedup=True)
    assert (
        state.quarantined_events[replayed_new_id.event_id].reason_code
        == QuarantineReason.GC_EXCEEDS_LEASE_ALLOWANCE
    )
    assert state.gift_cards["GC-AUTH"].balance_minor == 1400
