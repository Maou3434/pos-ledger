"""Loyalty balance and snapshot/rebuild admin endpoints."""

from fastapi import APIRouter, Request

from pos_ledger.api.deps import get_repo
from pos_ledger.api.schemas import (
    LoyaltyAccountOut,
    LoyaltyNegativeEventOut,
    RebuildIn,
    RebuildOut,
    SnapshotOut,
)

loyalty_router = APIRouter()
admin_router = APIRouter()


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
    )
