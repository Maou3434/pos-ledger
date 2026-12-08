"""Pure store-day totals, out-of-order resolution, and 02:00 day-close logic."""

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from uuid import UUID

from pos_ledger.domain.models import (
    DayAdjustment,
    InvalidEventError,
    LedgerEvent,
    LedgerState,
    ParkedReturn,
    SaleRecord,
    StoreDayTotal,
)


@dataclass(frozen=True, slots=True)
class _DeltaPosting:
    """Cohesive descriptor for booking a store-day financial delta."""

    store_id: str
    target_day: date
    source_event_id: UUID
    kind: str
    amount_minor: int


def business_day_for_timestamp(occurred_at: datetime, close_hour: int = 2) -> date:
    """Map a local/UTC timestamp to its POS business day given the 02:00 cutoff."""
    if occurred_at.hour < close_hour:
        return (occurred_at - timedelta(days=1)).date()
    return occurred_at.date()


def ensure_store_day(state: LedgerState, store_id: str, business_day: date) -> StoreDayTotal:
    """Return existing StoreDayTotal or initialize a new open record."""
    key = (store_id, business_day)
    total = state.store_totals.get(key)
    if total is None:
        total = StoreDayTotal(store_id=store_id, business_day=business_day)
        state.store_totals[key] = total
    return total


def next_open_business_day(
    store_totals: dict[tuple[str, date], StoreDayTotal],
    store_id: str,
    original_day: date,
) -> date:
    """Find the first open business day strictly after original_day."""
    candidate = original_day + timedelta(days=1)
    while True:
        existing = store_totals.get((store_id, candidate))
        if existing is None or not existing.is_closed:
            return candidate
        candidate += timedelta(days=1)


def _book_delta(state: LedgerState, posting: _DeltaPosting) -> None:
    """Apply a financial delta to an open day or book an adjustment on the next open day."""
    day_total = ensure_store_day(state, posting.store_id, posting.target_day)
    if day_total.is_closed:
        signed_delta = posting.amount_minor if posting.kind == "sale" else -posting.amount_minor
        effective_day = next_open_business_day(
            state.store_totals, posting.store_id, posting.target_day
        )
        eff_total = ensure_store_day(state, posting.store_id, effective_day)
        eff_total.adjustments_minor += signed_delta
        eff_total.net_total_minor += signed_delta
        state.day_adjustments.append(
            DayAdjustment(
                store_id=posting.store_id,
                effective_business_day=effective_day,
                original_business_day=posting.target_day,
                source_event_id=posting.source_event_id,
                delta_minor=signed_delta,
            )
        )
        return

    if posting.kind == "sale":
        day_total.gross_sales_minor += posting.amount_minor
        day_total.net_total_minor += posting.amount_minor
    elif posting.kind == "return":
        day_total.returns_minor += posting.amount_minor
        day_total.net_total_minor -= posting.amount_minor
    elif posting.kind == "void":
        day_total.voids_minor += posting.amount_minor
        day_total.net_total_minor -= posting.amount_minor


def _parse_positive_amount(event: LedgerEvent, field: str = "amount_minor") -> int:
    """Validate and extract a strictly positive integer minor-unit amount."""
    raw = event.payload.get(field)
    if isinstance(raw, bool) or not isinstance(raw, int) or raw <= 0:
        raise InvalidEventError(f"{event.event_type} requires positive integer {field}")
    return raw


def _parse_uuid(event: LedgerEvent, field: str) -> UUID:
    """Validate and parse a UUID field from an event payload."""
    raw = event.payload.get(field)
    if isinstance(raw, UUID):
        return raw
    if isinstance(raw, str):
        try:
            return UUID(raw)
        except ValueError as exc:
            raise InvalidEventError(f"Invalid UUID in {field}: {raw}") from exc
    raise InvalidEventError(f"Missing UUID field {field}")


def _resolve_parked_returns(state: LedgerState, sale: SaleRecord) -> None:
    """Apply or void any orphan returns waiting on sale.sale_id."""
    matching = sorted(
        (p for p in state.parked_returns.values() if p.sale_id == sale.sale_id and not p.resolved),
        key=lambda p: p.return_id,
    )
    for parked in matching:
        parked.resolved = True
        if not sale.is_voided:
            sale.returned_minor += parked.amount_minor
            _book_delta(
                state,
                _DeltaPosting(
                    store_id=parked.store_id,
                    target_day=parked.business_day,
                    source_event_id=parked.return_id,
                    kind="return",
                    amount_minor=parked.amount_minor,
                ),
            )


def apply_sale(state: LedgerState, event: LedgerEvent) -> None:
    """Apply a sale event, reconciling any prior void tombstone or parked returns."""
    sale_id = _parse_uuid(event, "sale_id") if "sale_id" in event.payload else event.event_id
    amount_minor = _parse_positive_amount(event)
    existing = state.sales_index.get(sale_id)
    if existing is not None and existing.is_seen:
        return

    if existing is not None and existing.is_voided:
        existing.amount_minor = amount_minor
        existing.is_seen = True
        day_total = ensure_store_day(state, event.store_id, event.business_day)
        if not day_total.is_closed:
            day_total.gross_sales_minor += amount_minor
            day_total.voids_minor += amount_minor
        _resolve_parked_returns(state, existing)
        return

    sale = SaleRecord(
        sale_id=sale_id,
        store_id=event.store_id,
        business_day=event.business_day,
        amount_minor=amount_minor,
        is_seen=True,
    )
    state.sales_index[sale_id] = sale
    _book_delta(
        state,
        _DeltaPosting(
            store_id=event.store_id,
            target_day=event.business_day,
            source_event_id=event.event_id,
            kind="sale",
            amount_minor=amount_minor,
        ),
    )
    _resolve_parked_returns(state, sale)


def apply_return(state: LedgerState, event: LedgerEvent) -> None:
    """Apply a return event, or park it if the referenced sale has not arrived yet."""
    sale_id = _parse_uuid(event, "sale_id")
    amount_minor = _parse_positive_amount(event)
    sale = state.sales_index.get(sale_id)

    if sale is None or not sale.is_seen:
        state.parked_returns[event.event_id] = ParkedReturn(
            return_id=event.event_id,
            sale_id=sale_id,
            store_id=event.store_id,
            business_day=event.business_day,
            amount_minor=amount_minor,
        )
        return

    if sale.is_voided:
        return

    sale.returned_minor += amount_minor
    _book_delta(
        state,
        _DeltaPosting(
            store_id=event.store_id,
            target_day=event.business_day,
            source_event_id=event.event_id,
            kind="return",
            amount_minor=amount_minor,
        ),
    )


def apply_void(state: LedgerState, event: LedgerEvent) -> None:
    """Apply a void event, or record a tombstone if the sale arrives out of order."""
    sale_id = _parse_uuid(event, "sale_id")
    sale = state.sales_index.get(sale_id)

    if sale is None:
        state.sales_index[sale_id] = SaleRecord(
            sale_id=sale_id,
            store_id=event.store_id,
            business_day=event.business_day,
            is_seen=False,
            is_voided=True,
        )
        return

    if sale.is_voided:
        return

    sale.is_voided = True
    if not sale.is_seen or sale.amount_minor is None:
        return

    unreturned = max(0, sale.amount_minor - sale.returned_minor)
    if unreturned > 0:
        _book_delta(
            state,
            _DeltaPosting(
                store_id=sale.store_id,
                target_day=event.business_day,
                source_event_id=event.event_id,
                kind="void",
                amount_minor=unreturned,
            ),
        )


def apply_day_closed(state: LedgerState, event: LedgerEvent) -> None:
    """Seal a store's business day in the deterministic projection fold."""
    day_total = ensure_store_day(state, event.store_id, event.business_day)
    if not day_total.is_closed:
        day_total.is_closed = True
        day_total.closed_at_seq = event.ingest_seq
