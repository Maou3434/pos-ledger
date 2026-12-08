"""Store-day totals, adjustments, and parked-return query endpoints."""

from fastapi import APIRouter, Query, Request

from pos_ledger.api.deps import get_repo
from pos_ledger.api.schemas import (
    DayAdjustmentOut,
    ParkedReturnOut,
    StoreDayTotalOut,
    TotalsListOut,
)
from pos_ledger.domain.models import StoreDayTotal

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


@router.get("/totals", response_model=TotalsListOut)
async def get_all_totals(
    request: Request,
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
) -> TotalsListOut:
    """Return paginated store-day totals and full unpaginated SHA-256 checksum."""
    repo = get_repo(request)
    totals, sha = await repo.list_totals(limit=limit, offset=offset)
    return TotalsListOut(totals=[_to_total_out(t) for t in totals], totals_sha256=sha)


@router.get("/stores/{store_id}/totals", response_model=TotalsListOut)
async def get_store_totals(
    store_id: str,
    request: Request,
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
) -> TotalsListOut:
    """Return paginated store-day totals for one store along with global totals SHA-256."""
    repo = get_repo(request)
    totals, sha = await repo.list_totals(store_id=store_id, limit=limit, offset=offset)
    return TotalsListOut(totals=[_to_total_out(t) for t in totals], totals_sha256=sha)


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
