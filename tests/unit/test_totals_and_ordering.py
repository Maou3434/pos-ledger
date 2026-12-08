"""Unit tests for store-day totals, idempotency, out-of-order resolution, and day close."""

from datetime import UTC, date, datetime
from uuid import uuid4

import pytest

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.models import EventType, InvalidEventError, LedgerEvent, LedgerState
from pos_ledger.domain.projector import apply_event, deterministic_day_close_event_id
from pos_ledger.domain.totals import business_day_for_timestamp

MON = date(2026, 12, 7)
TUE = date(2026, 12, 8)
CFG = LedgerConfig()


def _ev(
    etype: EventType,
    store_id: str,
    bday: date,
    payload: dict[str, object],
    seq: int = 1,
) -> LedgerEvent:
    return LedgerEvent(
        event_id=uuid4(),
        event_type=etype,
        store_id=store_id,
        terminal_id="T-1",
        occurred_at=datetime(bday.year, bday.month, bday.day, 12, 0, tzinfo=UTC),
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


def test_day_close_freezes_monday_and_books_late_sale_as_tuesday_adjustment() -> None:
    # Arrange (Page 6 worked example: Store 12 Monday closes at 02:00 Tuesday;
    # Monday 21:00 sale of $4.50 arrives Tuesday at 09:00)
    state = LedgerState()
    initial_sale = _ev(
        EventType.SALE, "store-12", MON, {"sale_id": str(uuid4()), "amount_minor": 1000}, seq=1
    )
    close_ev = LedgerEvent(
        event_id=deterministic_day_close_event_id("store-12", MON),
        event_type=EventType.DAY_CLOSED,
        store_id="store-12",
        terminal_id="SCHEDULER",
        occurred_at=datetime(2026, 12, 8, 2, 0, tzinfo=UTC),
        business_day=MON,
        payload={},
        ingest_seq=2,
    )
    late_sale = _ev(
        EventType.SALE, "store-12", MON, {"sale_id": str(uuid4()), "amount_minor": 450}, seq=3
    )

    # Act
    apply_event(state, initial_sale, CFG)
    apply_event(state, close_ev, CFG)
    apply_event(state, late_sale, CFG)

    # Assert: Monday untouched, Tuesday has +450 adjustment linked to Monday
    mon_total = state.store_totals[("store-12", MON)]
    tue_total = state.store_totals[("store-12", TUE)]
    assert mon_total.is_closed is True
    assert mon_total.net_total_minor == 1000
    assert tue_total.adjustments_minor == 450
    assert tue_total.net_total_minor == 450
    assert len(state.day_adjustments) == 1
    adj = state.day_adjustments[0]
    assert adj.effective_business_day == TUE
    assert adj.original_business_day == MON
    assert adj.delta_minor == 450


def test_invalid_sale_amount_raises_invalid_event_error() -> None:
    # Arrange
    state = LedgerState()
    bad_sale = _ev(EventType.SALE, "store-1", MON, {"sale_id": str(uuid4()), "amount_minor": -10})

    # Act & Assert
    with pytest.raises(InvalidEventError, match="positive integer"):
        apply_event(state, bad_sale, CFG)
