"""Unit tests for store-day totals, idempotency, out-of-order resolution, and day close."""

from datetime import UTC, date, datetime, timedelta
from uuid import UUID, uuid4

import pytest

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.models import (
    EventType,
    InvalidEventError,
    LedgerEvent,
    LedgerState,
    QuarantineReason,
)
from pos_ledger.domain.projector import apply_event, deterministic_day_close_event_id
from pos_ledger.domain.totals import business_day_for_timestamp

MON = date(2026, 12, 7)
TUE = date(2026, 12, 8)
WED = date(2026, 12, 9)
CFG = LedgerConfig()


def _ev(
    etype: EventType,
    store_id: str,
    bday: date,
    payload: dict[str, object],
    seq: int = 1,
    event_id: UUID | None = None,
) -> LedgerEvent:
    return LedgerEvent(
        event_id=event_id or uuid4(),
        event_type=etype,
        store_id=store_id,
        terminal_id="T-1",
        occurred_at=datetime(bday.year, bday.month, bday.day, 12, 0, tzinfo=UTC)
        + timedelta(minutes=seq),
        business_day=bday,
        payload=payload,
        ingest_seq=seq,
    )


def test_business_day_cutoff_before_and_after_2am() -> None:
    # Arrange
    before_close = datetime(2026, 12, 8, 1, 59, tzinfo=UTC)
    after_close = datetime(2026, 12, 8, 2, 0, tzinfo=UTC)

    # Act & Assert
    assert business_day_for_timestamp(before_close, close_hour=2) == MON
    assert business_day_for_timestamp(after_close, close_hour=2) == TUE


def test_business_day_cutoff_timezone_aware_and_rejects_naive() -> None:
    # Arrange: 2026-12-08 06:59 UTC == 01:59 America/New_York (EST, UTC-5)
    ny_before = datetime(2026, 12, 8, 6, 59, tzinfo=UTC)
    ny_after = datetime(2026, 12, 8, 7, 0, tzinfo=UTC)
    # DST spring forward: 2026-03-08 06:59 UTC == 01:59 EST, 07:00 UTC == 03:00 EDT
    dst_before = datetime(2026, 3, 8, 6, 59, tzinfo=UTC)
    dst_after = datetime(2026, 3, 8, 7, 0, tzinfo=UTC)

    # Act & Assert
    assert business_day_for_timestamp(ny_before, 2, "America/New_York") == MON
    assert business_day_for_timestamp(ny_after, 2, "America/New_York") == TUE
    assert business_day_for_timestamp(dst_before, 2, "America/New_York") == date(2026, 3, 7)
    assert business_day_for_timestamp(dst_after, 2, "America/New_York") == date(2026, 3, 8)

    with pytest.raises(InvalidEventError, match="timezone-aware"):
        business_day_for_timestamp(datetime(2026, 12, 8, 12, 0), close_hour=2)

    with pytest.raises(ValueError, match="store_timezone"):
        LedgerConfig(store_timezone="Invalid/Zone")


def test_duplicate_sale_event_counted_once() -> None:
    # Arrange (Page 6 worked example: $12.50 = 1250 minor units arrives 3 times)
    state = LedgerState()
    sale = _ev(EventType.SALE, "store-1", MON, {"sale_id": str(uuid4()), "amount_minor": 1250}, 1)

    # Act
    applied_1 = apply_event(state, sale, CFG)
    applied_2 = apply_event(state, sale, CFG)
    applied_3 = apply_event(state, sale, CFG)

    # Assert
    assert (applied_1, applied_2, applied_3) == (True, False, False)
    total = state.store_totals[("store-1", MON)]
    assert total.gross_sales_minor == 1250
    assert total.net_total_minor == 1250


def test_void_before_sale_produces_zero_net_total() -> None:
    # Arrange (Page 6 worked example: void v-7 arrives before sale s-40)
    state = LedgerState()
    sale_id = uuid4()
    void_ev = _ev(EventType.VOID, "store-1", MON, {"sale_id": str(sale_id)}, seq=1)
    sale_ev = _ev(
        EventType.SALE,
        "store-1",
        MON,
        {"sale_id": str(sale_id), "amount_minor": 2500},
        seq=2,
    )

    # Act
    apply_event(state, void_ev, CFG)
    apply_event(state, sale_ev, CFG)

    # Assert
    total = state.store_totals[("store-1", MON)]
    assert total.gross_sales_minor == 2500
    assert total.voids_minor == 2500
    assert total.net_total_minor == 0


def test_orphan_return_parked_and_resolved_when_sale_arrives() -> None:
    # Arrange (Page 6 worked example: return r-9 arrives at 10:00, sale s-55 at 11:30)
    state = LedgerState()
    sale_id = uuid4()
    ret_ev = _ev(
        EventType.RETURN,
        "store-1",
        MON,
        {"sale_id": str(sale_id), "amount_minor": 400},
        seq=1,
    )
    sale_ev = _ev(
        EventType.SALE,
        "store-1",
        MON,
        {"sale_id": str(sale_id), "amount_minor": 1500},
        seq=2,
    )

    # Act: return arrives first
    apply_event(state, ret_ev, CFG)

    # Assert: parked, totals untouched
    assert len(state.parked_returns) == 1
    assert not state.parked_returns[ret_ev.event_id].resolved
    assert ("store-1", MON) not in state.store_totals

    # Act: sale arrives later
    apply_event(state, sale_ev, CFG)

    # Assert: parked return resolved, net total = 1500 - 400 = 1100
    assert state.parked_returns[ret_ev.event_id].resolved
    total = state.store_totals[("store-1", MON)]
    assert total.gross_sales_minor == 1500
    assert total.returns_minor == 400
    assert total.net_total_minor == 1100


def test_over_return_quarantined_without_mutating_sale_or_totals() -> None:
    # Arrange
    state = LedgerState()
    sale_id = uuid4()
    sale_ev = _ev(
        EventType.SALE, "store-1", MON, {"sale_id": str(sale_id), "amount_minor": 1000}, seq=1
    )
    ret_ok = _ev(
        EventType.RETURN, "store-1", MON, {"sale_id": str(sale_id), "amount_minor": 600}, seq=2
    )
    ret_excess = _ev(
        EventType.RETURN, "store-1", MON, {"sale_id": str(sale_id), "amount_minor": 500}, seq=3
    )

    # Act
    apply_event(state, sale_ev, CFG)
    apply_event(state, ret_ok, CFG)
    apply_event(state, ret_excess, CFG)

    # Assert: cumulative returned stays 600, excess 500 is quarantined
    assert state.sales_index[sale_id].returned_minor == 600
    total = state.store_totals[("store-1", MON)]
    assert total.returns_minor == 600
    assert total.net_total_minor == 400
    q = state.quarantined_events[ret_excess.event_id]
    assert q.reason_code == QuarantineReason.RETURN_EXCEEDS_SALE
    assert q.amount_minor == 500
    assert q.detected_at == ret_excess.occurred_at


def test_multiple_orphan_returns_partial_applied_and_excess_quarantined() -> None:
    # Arrange: deterministic UUID ordering r1 < r2
    state = LedgerState()
    sale_id = uuid4()
    r1_id = UUID("00000000-0000-0000-0000-000000000001")
    r2_id = UUID("00000000-0000-0000-0000-000000000002")
    r2 = _ev(
        EventType.RETURN,
        "store-1",
        MON,
        {"sale_id": str(sale_id), "amount_minor": 600},
        seq=1,
        event_id=r2_id,
    )
    r1 = _ev(
        EventType.RETURN,
        "store-1",
        MON,
        {"sale_id": str(sale_id), "amount_minor": 600},
        seq=2,
        event_id=r1_id,
    )
    sale_ev = _ev(
        EventType.SALE,
        "store-1",
        MON,
        {"sale_id": str(sale_id), "amount_minor": 1000},
        seq=3,
    )

    # Act: both orphan returns arrive before sale
    apply_event(state, r2, CFG)
    apply_event(state, r1, CFG)
    apply_event(state, sale_ev, CFG)

    # Assert: r1 (600) applied, r2 (600) quarantined upon sale arrival
    assert state.parked_returns[r1_id].resolved is True
    assert state.parked_returns[r2_id].resolved is True
    assert state.sales_index[sale_id].returned_minor == 600
    total = state.store_totals[("store-1", MON)]
    assert total.gross_sales_minor == 1000
    assert total.returns_minor == 600
    assert total.net_total_minor == 400
    q = state.quarantined_events[r2_id]
    assert q.reason_code == QuarantineReason.RETURN_EXCEEDS_SALE
    assert q.detected_at == sale_ev.occurred_at


def test_return_on_voided_sale_immediate_and_orphan_quarantined() -> None:
    # Arrange: Case 1 - void tombstone then return -> immediately quarantined, NOT parked
    state_1 = LedgerState()
    s1_id = uuid4()
    v1 = _ev(EventType.VOID, "store-1", MON, {"sale_id": str(s1_id)}, seq=1)
    r1 = _ev(EventType.RETURN, "store-1", MON, {"sale_id": str(s1_id), "amount_minor": 250}, seq=2)
    apply_event(state_1, v1, CFG)
    apply_event(state_1, r1, CFG)
    assert len(state_1.parked_returns) == 0
    assert state_1.quarantined_events[r1.event_id].reason_code == (
        QuarantineReason.RETURN_ON_VOIDED_SALE
    )

    # Arrange: Case 2 - orphan return parked, then void arrives before sale -> drained & quarantined
    state_2 = LedgerState()
    s2_id = uuid4()
    r2 = _ev(EventType.RETURN, "store-1", MON, {"sale_id": str(s2_id), "amount_minor": 300}, seq=1)
    v2 = _ev(EventType.VOID, "store-1", MON, {"sale_id": str(s2_id)}, seq=2)
    s2 = _ev(EventType.SALE, "store-1", MON, {"sale_id": str(s2_id), "amount_minor": 800}, seq=3)
    apply_event(state_2, r2, CFG)
    apply_event(state_2, v2, CFG)
    assert state_2.parked_returns[r2.event_id].resolved is True
    q2 = state_2.quarantined_events[r2.event_id]
    assert q2.reason_code == QuarantineReason.RETURN_ON_VOIDED_SALE
    assert q2.detected_at == v2.occurred_at
    apply_event(state_2, s2, CFG)
    assert state_2.store_totals[("store-1", MON)].net_total_minor == 0


def test_void_after_partial_return_reverses_only_unreturned_amount() -> None:
    # Arrange
    state = LedgerState()
    sale_id = uuid4()
    sale_ev = _ev(
        EventType.SALE, "store-1", MON, {"sale_id": str(sale_id), "amount_minor": 1000}, seq=1
    )
    ret_ev = _ev(
        EventType.RETURN, "store-1", MON, {"sale_id": str(sale_id), "amount_minor": 300}, seq=2
    )
    void_ev = _ev(EventType.VOID, "store-1", MON, {"sale_id": str(sale_id)}, seq=3)

    # Act
    apply_event(state, sale_ev, CFG)
    apply_event(state, ret_ev, CFG)
    apply_event(state, void_ev, CFG)

    # Assert
    total = state.store_totals[("store-1", MON)]
    assert total.gross_sales_minor == 1000
    assert total.returns_minor == 300
    assert total.voids_minor == 700
    assert total.net_total_minor == 0


def test_day_close_freezes_monday_and_books_late_sale_across_consecutive_closed_days() -> None:
    # Arrange: Store 12 closes MON and TUE; late MON sale lands on WED
    state = LedgerState()
    initial_sale = _ev(
        EventType.SALE, "store-12", MON, {"sale_id": str(uuid4()), "amount_minor": 1000}, seq=1
    )
    close_mon = LedgerEvent(
        event_id=deterministic_day_close_event_id("store-12", MON),
        event_type=EventType.DAY_CLOSED,
        store_id="store-12",
        terminal_id="SCHEDULER",
        occurred_at=datetime(2026, 12, 8, 2, 0, tzinfo=UTC),
        business_day=MON,
        payload={},
        ingest_seq=2,
    )
    close_tue = LedgerEvent(
        event_id=deterministic_day_close_event_id("store-12", TUE),
        event_type=EventType.DAY_CLOSED,
        store_id="store-12",
        terminal_id="SCHEDULER",
        occurred_at=datetime(2026, 12, 9, 2, 0, tzinfo=UTC),
        business_day=TUE,
        payload={},
        ingest_seq=3,
    )
    late_sale = _ev(
        EventType.SALE, "store-12", MON, {"sale_id": str(uuid4()), "amount_minor": 450}, seq=4
    )

    # Act
    apply_event(state, initial_sale, CFG)
    apply_event(state, close_mon, CFG)
    apply_event(state, close_tue, CFG)
    apply_event(state, late_sale, CFG)

    # Assert: MON and TUE untouched, WED has +450 adjustment linked to MON
    mon_total = state.store_totals[("store-12", MON)]
    wed_total = state.store_totals[("store-12", WED)]
    assert mon_total.is_closed is True
    assert mon_total.net_total_minor == 1000
    assert wed_total.adjustments_minor == 450
    assert wed_total.net_total_minor == 450
    assert len(state.day_adjustments) == 1
    adj = state.day_adjustments[0]
    assert adj.effective_business_day == WED
    assert adj.original_business_day == MON
    assert adj.delta_minor == 450


def test_invalid_sale_amount_raises_invalid_event_error() -> None:
    # Arrange
    state = LedgerState()
    bad_sale = _ev(EventType.SALE, "store-1", MON, {"sale_id": str(uuid4()), "amount_minor": -10})

    # Act & Assert
    with pytest.raises(InvalidEventError, match="positive integer"):
        apply_event(state, bad_sale, CFG)
