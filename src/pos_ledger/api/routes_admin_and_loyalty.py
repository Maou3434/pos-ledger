"""Loyalty, reconciliation quarantine, and snapshot/rebuild/scheduler admin endpoints."""

from fastapi import APIRouter, Depends, Query, Request

from pos_ledger.api.deps import get_repo, require_admin_token
from pos_ledger.api.schemas import (
    LoyaltyAccountOut,
    LoyaltyNegativeEventOut,
    QuarantinedEventOut,
    RebuildIn,
    RebuildOut,
    SchedulerStateIn,
    SchedulerStateOut,
    SnapshotOut,
)
from pos_ledger.repo.protocol import QuarantineFilter

loyalty_router = APIRouter()
admin_router = APIRouter(dependencies=[Depends(require_admin_token)])
reconciliation_router = APIRouter(dependencies=[Depends(require_admin_token)])


def _pagination_query(
    limit: int = Query(default=200, ge=1, le=1000),
    offset: int = Query(default=0, ge=0),
) -> tuple[int, int]:
    return limit, offset


def _quarantine_filter_query(
    store_id: str | None = None,
    reason_code: str | None = None,
    resolved: bool | None = None,
) -> tuple[str | None, QuarantineFilter]:
    return store_id, QuarantineFilter(reason_code=reason_code, resolved=resolved)


@loyalty_router.get("/loyalty/{account_id}", response_model=LoyaltyAccountOut)
async def get_loyalty_account(account_id: str, request: Request) -> LoyaltyAccountOut:
    """Return convergent PN-counter loyalty balance and negative-balance history."""
    repo = get_repo(request)
    acc, negs = await repo.get_loyalty_account(account_id)
    return LoyaltyAccountOut(
        account_id=acc.account_id,
        earned_total=acc.earned_total,
        burned_total=acc.burned_total,
        balance=acc.balance,
        burn_frozen=acc.burn_frozen,
        fraud_flagged=acc.fraud_flagged,
        negative_events=[
            LoyaltyNegativeEventOut(
                account_id=n.account_id,
                store_id=n.store_id,
                event_id=n.event_id,
                resulting_balance=n.resulting_balance,
                fraud_flagged=n.fraud_flagged,
                occurred_at=n.occurred_at,
            )
            for n in negs
        ],
    )


@admin_router.post("/admin/snapshot", response_model=SnapshotOut)
async def create_snapshot(request: Request) -> SnapshotOut:
    """Create a projection snapshot checkpoint at the current max ingest_seq."""
    repo = get_repo(request)
    res = await repo.create_snapshot()
    return SnapshotOut(
        snapshot_seq=res.snapshot_seq,
        totals_sha256=res.totals_sha256,
        blob_bytes=res.blob_bytes,
        aggregate_sha256=res.aggregate_sha256,
        projection_hashes=res.projection_hashes,
    )


@admin_router.post("/admin/rebuild", response_model=RebuildOut)
async def rebuild_read_models(body: RebuildIn, request: Request) -> RebuildOut:
    """Drop read models and deterministically rebuild them from events/snapshots."""
    repo = get_repo(request)
    res = await repo.rebuild(use_snapshots=body.use_snapshots)
    return RebuildOut(
        events_replayed=res.events_replayed,
        snapshot_used_seq=res.snapshot_used_seq,
        target_seq=res.target_seq,
        elapsed_ms=res.elapsed_ms,
        totals_sha256=res.totals_sha256,
        aggregate_sha256=res.aggregate_sha256,
        projection_hashes=res.projection_hashes,
    )


@admin_router.get("/admin/scheduler-state", response_model=SchedulerStateOut)
async def get_scheduler_state(
    request: Request,
    job_name: str = Query(default="daily_close", min_length=1, max_length=64),
) -> SchedulerStateOut:
    """Retrieve the durable scheduler checkpoint for a background job."""
    repo = get_repo(request)
    cp = await repo.get_scheduler_checkpoint(job_name)
    if cp is None:
        return SchedulerStateOut(job_name=job_name)
    return SchedulerStateOut(
        job_name=cp.job_name,
        last_closed_day=cp.last_closed_day,
        updated_at=cp.updated_at,
    )


@admin_router.put("/admin/scheduler-state", response_model=SchedulerStateOut)
async def put_scheduler_state(body: SchedulerStateIn, request: Request) -> SchedulerStateOut:
    """Persist the durable scheduler checkpoint for a background job."""
    repo = get_repo(request)
    cp = await repo.upsert_scheduler_checkpoint(body.job_name, body.last_closed_day)
    return SchedulerStateOut(
        job_name=cp.job_name,
        last_closed_day=cp.last_closed_day,
        updated_at=cp.updated_at,
    )


@reconciliation_router.get("/reconciliation/quarantine", response_model=list[QuarantinedEventOut])
async def list_quarantined_events(
    request: Request,
    page: tuple[int, int] = Depends(_pagination_query),  # noqa: B008
    filt: tuple[str | None, QuarantineFilter] = Depends(_quarantine_filter_query),  # noqa: B008
) -> list[QuarantinedEventOut]:
    """List paginated non-mutating quarantined reconciliation events."""
    limit, offset = page
    store_id, q_filter = filt
    repo = get_repo(request)
    rows = await repo.list_quarantined_events(
        store_id=store_id,
        limit=limit,
        offset=offset,
        filters=q_filter,
    )
    return [
        QuarantinedEventOut(
            quarantine_id=q.quarantine_id,
            event_id=q.event_id,
            event_type=q.event_type,
            store_id=q.store_id,
            entity_id=q.entity_id,
            reason_code=q.reason_code,
            detail=q.detail,
            amount_minor=q.amount_minor,
            detected_at=q.detected_at,
            resolved=q.resolved,
        )
        for q in rows
    ]
