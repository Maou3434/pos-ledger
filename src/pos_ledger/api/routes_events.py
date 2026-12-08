"""Event ingestion and day-close endpoints."""

from fastapi import APIRouter, Depends, Request

from pos_ledger.api.deps import get_repo, get_settings, require_admin_token
from pos_ledger.api.schemas import BatchIngestOut, DayCloseIn, DayCloseOut, EventBatchIn
from pos_ledger.domain.models import LedgerEvent
from pos_ledger.domain.totals import business_day_for_timestamp

router = APIRouter()


@router.post("/events/batch", response_model=BatchIngestOut)
async def ingest_events_batch(body: EventBatchIn, request: Request) -> BatchIngestOut:
    """Idempotently ingest a batch of POS events inside one ACID transaction."""
    settings = get_settings(request)
    repo = get_repo(request)
    events = [
        LedgerEvent(
            event_id=item.event_id,
            event_type=item.event_type,
            store_id=item.store_id,
            terminal_id=item.terminal_id,
            occurred_at=item.occurred_at,
            business_day=(
                item.business_day
                if item.business_day is not None
                else business_day_for_timestamp(
                    item.occurred_at,
                    settings.day_close_hour_local,
                    settings.store_timezone,
                )
            ),
            payload=item.payload,
            schema_version=item.schema_version,
            batch_id=body.batch_id,
            terminal_seq=item.terminal_seq,
        )
        for item in body.events
    ]
    res = await repo.ingest_batch(events)
    return BatchIngestOut(
        accepted=res.accepted,
        duplicates=res.duplicates,
        quarantined=res.quarantined,
        deferred_quarantined=res.deferred_quarantined,
        max_ingest_seq=res.max_ingest_seq,
    )


@router.post(
    "/days/close",
    response_model=DayCloseOut,
    dependencies=[Depends(require_admin_token)],
)
async def close_business_day(body: DayCloseIn, request: Request) -> DayCloseOut:
    """Idempotently close a store's business day via a persisted day_closed event."""
    repo = get_repo(request)
    newly_closed = await repo.close_day(body.store_id, body.business_day)
    return DayCloseOut(
        store_id=body.store_id,
        business_day=body.business_day,
        newly_closed=newly_closed,
    )
