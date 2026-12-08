"""PostgreSQL implementation of LedgerRepository."""

from datetime import UTC, date, datetime, timedelta
from datetime import time as dt_time
from uuid import uuid4
from zoneinfo import ZoneInfo

from psycopg_pool import AsyncConnectionPool

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.models import (
    DayAdjustment,
    EventType,
    GiftCardOverspend,
    GiftCardState,
    LedgerEvent,
    LoyaltyAccount,
    LoyaltyNegativeEvent,
    ParkedReturn,
    QuarantinedEvent,
)
from pos_ledger.domain.projector import deterministic_day_close_event_id
from pos_ledger.domain.totals import business_day_for_timestamp
from pos_ledger.repo.pg_ingest import ingest_batch_pg
from pos_ledger.repo.pg_queries import (
    fetch_adjustments,
    fetch_gift_card,
    fetch_loyalty_account,
    fetch_offline_policy,
    fetch_overspends,
    fetch_parked_returns,
    fetch_quarantined_events,
    fetch_scheduler_checkpoint,
    fetch_totals,
    fetch_totals_checksum,
)
from pos_ledger.repo.pg_queries import (
    upsert_scheduler_checkpoint as pg_upsert_scheduler_checkpoint,
)
from pos_ledger.repo.pg_rebuild import create_snapshot_pg, rebuild_read_models_pg
from pos_ledger.repo.protocol import (
    BatchIngestResult,
    OfflinePolicyView,
    OnlineRedeemRequest,
    QuarantineFilter,
    RebuildResult,
    SchedulerCheckpoint,
    SnapshotResult,
    TotalsPage,
    TotalsQuery,
)


def _deterministic_close_timestamp(
    business_day: date,
    close_hour_local: int,
    store_timezone: str,
) -> datetime:
    """Compute the deterministic UTC timestamp for a scheduled day_closed event."""
    local_close = datetime.combine(
        business_day + timedelta(days=1),
        dt_time(close_hour_local, 0),
        tzinfo=ZoneInfo(store_timezone),
    )
    return local_close.astimezone(UTC)


class PostgresLedgerRepository:
    """ACID PostgreSQL 16 repository implementing LedgerRepository."""

    def __init__(self, pool: AsyncConnectionPool, config: LedgerConfig | None = None) -> None:
        self._pool = pool
        self._config = config or LedgerConfig()

    async def health_check(self) -> bool:
        """Verify PostgreSQL connectivity with SELECT 1."""
        async with self._pool.connection() as conn:
            cur = await conn.execute("SELECT 1")
            row = await cur.fetchone()
            return row is not None and row[0] == 1

    async def ingest_batch(self, events: list[LedgerEvent]) -> BatchIngestResult:
        """Ingest a batch of events inside one ACID transaction."""
        async with self._pool.connection() as conn, conn.transaction():
            return await ingest_batch_pg(conn, events, self._config)

    async def close_day(self, store_id: str, business_day: date) -> bool:
        """Idempotently append and apply a day_closed event with deterministic occurred_at."""
        occurred_at = _deterministic_close_timestamp(
            business_day, self._config.day_close_hour_local, self._config.store_timezone
        )
        ev = LedgerEvent(
            event_id=deterministic_day_close_event_id(store_id, business_day),
            event_type=EventType.DAY_CLOSED,
            store_id=store_id,
            terminal_id="SCHEDULER",
            occurred_at=occurred_at,
            business_day=business_day,
            payload={},
        )
        res = await self.ingest_batch([ev])
        return res.accepted > 0

    async def list_totals(self, query: TotalsQuery | None = None) -> TotalsPage:
        """Return SQL-filtered/paginated store-day totals and optional global SHA-256."""
        async with self._pool.connection() as conn, conn.transaction():
            return await fetch_totals(conn, query)

    async def get_totals_checksum(self) -> str:
        """Compute canonical SHA-256 across all store-day totals."""
        async with self._pool.connection() as conn, conn.transaction():
            return await fetch_totals_checksum(conn)

    async def list_adjustments(
        self,
        store_id: str,
        limit: int = 200,
        offset: int = 0,
    ) -> list[DayAdjustment]:
        """Return paginated post-close adjustments for a store."""
        async with self._pool.connection() as conn, conn.transaction():
            return await fetch_adjustments(conn, store_id, limit=limit, offset=offset)

    async def list_parked_returns(
        self,
        store_id: str,
        limit: int = 200,
        offset: int = 0,
    ) -> list[ParkedReturn]:
        """Return paginated unresolved parked returns for a store."""
        async with self._pool.connection() as conn, conn.transaction():
            return await fetch_parked_returns(conn, store_id, limit=limit, offset=offset)

    async def issue_gift_card(
        self,
        card_id: str,
        balance_minor: int,
        max_offline_overspend_minor: int | None = None,
        per_store_offline_cap_minor: int | None = None,
    ) -> GiftCardState:
        """Issue or top up a gift card via an append-only event."""
        now = datetime.now(UTC)
        payload = {
            "card_id": card_id,
            "balance_minor": balance_minor,
            "max_offline_overspend_minor": (
                max_offline_overspend_minor
                if max_offline_overspend_minor is not None
                else self._config.gift_card_max_offline_overspend_minor
            ),
            "per_store_offline_cap_minor": (
                per_store_offline_cap_minor
                if per_store_offline_cap_minor is not None
                else self._config.gift_card_per_store_offline_cap_minor
            ),
        }
        bday = business_day_for_timestamp(
            now, self._config.day_close_hour_local, self._config.store_timezone
        )
        ev = LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.GIFTCARD_ISSUED,
            store_id="HQ",
            terminal_id="ADMIN",
            occurred_at=now,
            business_day=bday,
            payload=payload,
        )
        await self.ingest_batch([ev])
        return await self.get_gift_card(card_id)

    async def grant_lease(self, card_id: str, store_id: str, leased_minor: int) -> GiftCardState:
        """Grant a store escrow lease against available card funds."""
        now = datetime.now(UTC)
        bday = business_day_for_timestamp(
            now, self._config.day_close_hour_local, self._config.store_timezone
        )
        ev = LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.GIFTCARD_LEASE_GRANTED,
            store_id=store_id,
            terminal_id="ADMIN",
            occurred_at=now,
            business_day=bday,
            payload={"card_id": card_id, "leased_minor": leased_minor},
        )
        await self.ingest_batch([ev])
        return await self.get_gift_card(card_id)

    async def get_gift_card(self, card_id: str) -> GiftCardState:
        """Fetch gift card state."""
        async with self._pool.connection() as conn:
            return await fetch_gift_card(conn, card_id)

    async def get_offline_policy(self, card_id: str, store_id: str) -> OfflinePolicyView:
        """Fetch computed offline allowance for a (card_id, store_id) pair."""
        async with self._pool.connection() as conn:
            return await fetch_offline_policy(conn, card_id, store_id, self._config)

    async def redeem_online(self, req: OnlineRedeemRequest) -> GiftCardState:
        """Execute an exact online gift-card debit (idempotent when occurred_at is None)."""
        include_ts = req.occurred_at is not None
        ts = req.occurred_at if req.occurred_at is not None else datetime.now(UTC)
        bday = business_day_for_timestamp(
            ts, self._config.day_close_hour_local, self._config.store_timezone
        )
        ev = LedgerEvent(
            event_id=req.event_id,
            event_type=EventType.GIFTCARD_REDEEM,
            store_id=req.store_id,
            terminal_id=req.terminal_id,
            occurred_at=ts,
            business_day=bday,
            payload={"card_id": req.card_id, "amount_minor": req.amount_minor, "mode": "online"},
            include_timestamps_in_hash=include_ts,
        )
        await self.ingest_batch([ev])
        return await self.get_gift_card(req.card_id)

    async def list_overspends(
        self,
        limit: int = 200,
        offset: int = 0,
    ) -> list[GiftCardOverspend]:
        """List paginated offline gift-card overspends."""
        async with self._pool.connection() as conn:
            return await fetch_overspends(conn, limit=limit, offset=offset)

    async def list_quarantined_events(
        self,
        store_id: str | None = None,
        limit: int = 200,
        offset: int = 0,
        filters: QuarantineFilter | None = None,
    ) -> list[QuarantinedEvent]:
        """List paginated quarantined reconciliation events matching filters."""
        async with self._pool.connection() as conn:
            return await fetch_quarantined_events(
                conn, store_id=store_id, limit=limit, offset=offset, filters=filters
            )

    async def get_loyalty_account(
        self, account_id: str
    ) -> tuple[LoyaltyAccount, list[LoyaltyNegativeEvent]]:
        """Fetch loyalty PN-counter balance and negative-balance history."""
        async with self._pool.connection() as conn, conn.transaction():
            return await fetch_loyalty_account(conn, account_id)

    async def create_snapshot(self) -> SnapshotResult:
        """Create a verified projection snapshot checkpoint."""
        async with self._pool.connection() as conn, conn.transaction():
            return await create_snapshot_pg(conn)

    async def rebuild(self, use_snapshots: bool = True) -> RebuildResult:
        """Drop and rebuild read models from snapshot + tail events."""
        async with self._pool.connection() as conn, conn.transaction():
            return await rebuild_read_models_pg(conn, self._config, use_snapshots=use_snapshots)

    async def get_scheduler_checkpoint(self, job_name: str) -> SchedulerCheckpoint | None:
        """Fetch durable scheduler checkpoint for job_name."""
        async with self._pool.connection() as conn:
            return await fetch_scheduler_checkpoint(conn, job_name)

    async def upsert_scheduler_checkpoint(
        self, job_name: str, last_closed_day: date | None
    ) -> SchedulerCheckpoint:
        """Insert or update durable scheduler checkpoint for job_name."""
        async with self._pool.connection() as conn, conn.transaction():
            return await pg_upsert_scheduler_checkpoint(conn, job_name, last_closed_day)
