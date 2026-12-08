"""Store-day totals, adjustments, and parked-return query endpoints."""

from dataclasses import replace

from fastapi import APIRouter, Depends, Query, Request

from pos_ledger.api.deps import get_repo
from pos_ledger.api.schemas import (
    DayAdjustmentOut,
    ParkedReturnOut,
    StoreDayTotalOut,
    TotalsChecksumOut,
    TotalsListOut,
)
from pos_ledger.domain.models import StoreDayTotal
from pos_ledger.repo.protocol import TotalsQuery

router = APIRouter()


def _to_total_out(t: StoreDayTotal) -> StoreDayTotalOut:
    return StoreDayTotalOut(
        store_id=t.store_id,
        business_day=t.business_day,
        gross_sales_minor=t.gross_sales_minor,
        returns_minor=t.returns_minor,
        voids_minor=t.voids_minor,
        adjustments_minor=t.adjustments_minor,
        net_total_minor=t.net_total_minor,
        is_closed=t.is_closed,
        closed_at_seq=t.closed_at_seq,
    )


def _totals_query(
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
    cursor: str | None = Query(default=None),
    include_checksum: bool = Query(default=False),
) -> TotalsQuery:
    return TotalsQuery(
        limit=limit,
        offset=offset,
        cursor=cursor,
        include_checksum=include_checksum,
    )


@router.get("/totals", response_model=TotalsListOut)
async def get_all_totals(
    request: Request,
    query: TotalsQuery = Depends(_totals_query),  # noqa: B008
) -> TotalsListOut:
    """Return paginated store-day totals with optional cursor and checksum."""
    repo = get_repo(request)
    page = await repo.list_totals(query)
    return TotalsListOut(
        totals=[_to_total_out(t) for t in page.totals],
        totals_sha256=page.totals_sha256,
        next_cursor=page.next_cursor,
    )


@router.get("/totals/checksum", response_model=TotalsChecksumOut)
async def get_totals_checksum(request: Request) -> TotalsChecksumOut:
    """Return canonical SHA-256 over all store_daily_totals rows."""
    repo = get_repo(request)
    return TotalsChecksumOut(totals_sha256=await repo.get_totals_checksum())


@router.get("/stores/{store_id}/totals", response_model=TotalsListOut)
async def get_store_totals(
    store_id: str,
    request: Request,
    query: TotalsQuery = Depends(_totals_query),  # noqa: B008
) -> TotalsListOut:
    """Return SQL-filtered paginated store-day totals for one store."""
    repo = get_repo(request)
    page = await repo.list_totals(replace(query, store_id=store_id))
    return TotalsListOut(
        totals=[_to_total_out(t) for t in page.totals],
        totals_sha256=page.totals_sha256,
        next_cursor=page.next_cursor,
    )


@router.get("/stores/{store_id}/adjustments", response_model=list[DayAdjustmentOut])
async def get_store_adjustments(
    store_id: str,
    request: Request,
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
) -> list[DayAdjustmentOut]:
    """Return paginated post-close day adjustment entries for a store."""
    repo = get_repo(request)
    rows = await repo.list_adjustments(store_id, limit=limit, offset=offset)
    return [
        DayAdjustmentOut(
            store_id=a.store_id,
            effective_business_day=a.effective_business_day,
            original_business_day=a.original_business_day,
            source_event_id=a.source_event_id,
            delta_minor=a.delta_minor,
        )
        for a in rows
    ]


@router.get("/stores/{store_id}/parked-returns", response_model=list[ParkedReturnOut])
async def get_store_parked_returns(
    store_id: str,
    request: Request,
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
) -> list[ParkedReturnOut]:
    """Return paginated currently unresolved orphan returns for a store."""
    repo = get_repo(request)
    rows = await repo.list_parked_returns(store_id, limit=limit, offset=offset)
    return [
        ParkedReturnOut(
            return_id=p.return_id,
            sale_id=p.sale_id,
            store_id=p.store_id,
            business_day=p.business_day,
            amount_minor=p.amount_minor,
            resolved=p.resolved,
        )
        for p in rows
    ]
