"""Read-only PostgreSQL query helpers for totals, adjustments, gift cards, and loyalty."""

from datetime import date
from typing import Any

from psycopg import AsyncConnection

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.gift_cards import compute_offline_allowance
from pos_ledger.domain.hashing import compute_totals_sha256
from pos_ledger.domain.models import (
    DayAdjustment,
    EntityNotFoundError,
    GiftCardLease,
    GiftCardOverspend,
    GiftCardState,
    LoyaltyAccount,
    LoyaltyNegativeEvent,
    ParkedReturn,
    QuarantinedEvent,
    StoreDayTotal,
    deterministic_lease_id,
)
from pos_ledger.repo.protocol import (
    OfflinePolicyView,
    QuarantineFilter,
    SchedulerCheckpoint,
    TotalsPage,
    TotalsQuery,
    decode_totals_cursor,
    encode_totals_cursor,
)


def _row_to_store_total(r: tuple[Any, ...]) -> StoreDayTotal:
    """Map a SQL row from store_daily_totals into StoreDayTotal."""
    return StoreDayTotal(
        store_id=str(r[0]),
        business_day=r[1],
        gross_sales_minor=int(r[2]),
        returns_minor=int(r[3]),
        voids_minor=int(r[4]),
        adjustments_minor=int(r[5]),
        net_total_minor=int(r[6]),
        is_closed=bool(r[7]),
        closed_at_seq=int(r[8]) if r[8] is not None else None,
    )


async def fetch_totals_checksum(conn: AsyncConnection[Any]) -> str:
    """Compute canonical SHA-256 over all store_daily_totals rows."""
    cur = await conn.execute(
        """
        SELECT store_id, business_day, gross_sales_minor, returns_minor,
               voids_minor, adjustments_minor, net_total_minor, is_closed, closed_at_seq
        FROM store_daily_totals
        ORDER BY store_id ASC, business_day ASC
        """
    )
    all_totals = [_row_to_store_total(r) for r in await cur.fetchall()]
    return compute_totals_sha256(all_totals)


async def fetch_totals(
    conn: AsyncConnection[Any],
    query: TotalsQuery | None = None,
) -> TotalsPage:
    """Fetch SQL-filtered and SQL-paginated store-day totals with optional checksum."""
    q = query or TotalsQuery()
    if q.cursor is not None and q.offset > 0:
        from pos_ledger.domain.models import InvalidEventError

        raise InvalidEventError("Cannot combine cursor and offset pagination")

    after_store, after_day = (
        decode_totals_cursor(q.cursor) if q.cursor is not None else (None, None)
    )
    sql_offset = 0 if q.cursor is not None else q.offset
    cur = await conn.execute(
        """
        SELECT store_id, business_day, gross_sales_minor, returns_minor,
               voids_minor, adjustments_minor, net_total_minor, is_closed, closed_at_seq
        FROM store_daily_totals
        WHERE (%s::text IS NULL OR store_id = %s)
          AND (%s::text IS NULL OR (store_id, business_day) > (%s::text, %s::date))
        ORDER BY store_id ASC, business_day ASC
        LIMIT %s OFFSET %s
        """,
        (q.store_id, q.store_id, after_store, after_store, after_day, q.limit + 1, sql_offset),
    )
    fetched = [_row_to_store_total(r) for r in await cur.fetchall()]
    has_more = len(fetched) > q.limit
    page = fetched[: q.limit]
    next_cursor = (
        encode_totals_cursor(page[-1].store_id, page[-1].business_day) if has_more else None
    )
    sha = await fetch_totals_checksum(conn) if q.include_checksum else None
    return TotalsPage(totals=page, totals_sha256=sha, next_cursor=next_cursor)


async def fetch_adjustments(
    conn: AsyncConnection[Any],
    store_id: str,
    limit: int = 200,
    offset: int = 0,
) -> list[DayAdjustment]:
    """Fetch paginated adjustment entries for a store."""
    cur = await conn.execute(
        """
        SELECT store_id, effective_business_day, original_business_day,
               source_event_id, delta_minor
        FROM day_adjustments
        WHERE store_id = %s
        ORDER BY adjustment_id ASC
        LIMIT %s OFFSET %s
        """,
        (store_id, limit, offset),
    )
    return [
        DayAdjustment(
            store_id=str(r[0]),
            effective_business_day=r[1],
            original_business_day=r[2],
            source_event_id=r[3],
            delta_minor=int(r[4]),
        )
        for r in await cur.fetchall()
    ]


async def fetch_parked_returns(
    conn: AsyncConnection[Any],
    store_id: str,
    limit: int = 200,
    offset: int = 0,
) -> list[ParkedReturn]:
    """Fetch paginated unresolved parked orphan returns for a store."""
    cur = await conn.execute(
        """
        SELECT return_id, sale_id, store_id, business_day, amount_minor, resolved
        FROM parked_returns
        WHERE store_id = %s AND NOT resolved
        ORDER BY return_id ASC
        LIMIT %s OFFSET %s
        """,
        (store_id, limit, offset),
    )
    return [
        ParkedReturn(
            return_id=r[0],
            sale_id=r[1],
            store_id=str(r[2]),
            business_day=r[3],
            amount_minor=int(r[4]),
            resolved=bool(r[5]),
        )
        for r in await cur.fetchall()
    ]


async def fetch_gift_card(conn: AsyncConnection[Any], card_id: str) -> GiftCardState:
    """Fetch gift card state or raise EntityNotFoundError."""
    cur = await conn.execute(
        """
        SELECT card_id, balance_minor, leased_total_minor, max_offline_overspend_minor,
               per_store_offline_cap_minor, flagged_overspend, overspend_minor, fallback_epoch
        FROM gift_cards
        WHERE card_id = %s
        """,
        (card_id,),
    )
    row = await cur.fetchone()
    if row is None:
        raise EntityNotFoundError(f"Gift card {card_id} not found")
    return GiftCardState(
        card_id=str(row[0]),
        balance_minor=int(row[1]),
        leased_total_minor=int(row[2]),
        max_offline_overspend_minor=int(row[3]),
        per_store_offline_cap_minor=int(row[4]),
        flagged_overspend=bool(row[5]),
        overspend_minor=int(row[6]),
        fallback_epoch=int(row[7]),
    )


async def fetch_offline_policy(
    conn: AsyncConnection[Any],
    card_id: str,
    store_id: str,
    config: LedgerConfig,
) -> OfflinePolicyView:
    """Compute offline allowance for (card_id, store_id) from DB lease, usage, and caps."""
    card = await fetch_gift_card(conn, card_id)
    cur = await conn.execute(
        "SELECT leased_minor, spent_minor, lease_id, lease_epoch FROM gift_card_leases "
        "WHERE card_id = %s AND store_id = %s",
        (card_id, store_id),
    )
    lease_row = await cur.fetchone()
    lease = (
        GiftCardLease(
            card_id, store_id, int(lease_row[0]), int(lease_row[1]), lease_row[2], int(lease_row[3])
        )
        if lease_row is not None
        else None
    )
    usage_cur = await conn.execute(
        "SELECT spent_minor FROM gift_card_offline_usage "
        "WHERE card_id = %s AND store_id = %s AND fallback_epoch = %s",
        (card_id, store_id, card.fallback_epoch),
    )
    usage_row = await usage_cur.fetchone()
    spent_usage = int(usage_row[0]) if usage_row is not None else 0
    active = lease is not None and lease.leased_minor > 0
    leased_rem = max(0, lease.leased_minor - lease.spent_minor) if active and lease else 0
    lease_id = (
        (lease.lease_id or deterministic_lease_id(card_id, store_id, lease.lease_epoch))
        if active and lease is not None
        else None
    )
    fallback = min(
        card.per_store_offline_cap_minor,
        card.max_offline_overspend_minor // max(1, config.gift_card_max_concurrent_unleased_stores),
    )
    allowance = compute_offline_allowance(
        card, lease, config.gift_card_max_concurrent_unleased_stores, spent_usage
    )
    return OfflinePolicyView(
        card_id,
        store_id,
        allowance,
        leased_rem,
        fallback,
        card.max_offline_overspend_minor,
        lease_id,
        card.fallback_epoch,
    )


async def fetch_overspends(
    conn: AsyncConnection[Any],
    limit: int = 200,
    offset: int = 0,
) -> list[GiftCardOverspend]:
    """Fetch paginated gift-card overspend incidents."""
    cur = await conn.execute(
        """
        SELECT card_id, store_id, event_id, overspend_minor, detected_at
        FROM gift_card_overspends
        ORDER BY overspend_id ASC
        LIMIT %s OFFSET %s
        """,
        (limit, offset),
    )
    return [
        GiftCardOverspend(
            card_id=str(r[0]),
            store_id=str(r[1]),
            event_id=r[2],
            overspend_minor=int(r[3]),
            detected_at=r[4],
        )
        for r in await cur.fetchall()
    ]


async def fetch_quarantined_events(
    conn: AsyncConnection[Any],
    store_id: str | None = None,
    limit: int = 200,
    offset: int = 0,
    filters: QuarantineFilter | None = None,
) -> list[QuarantinedEvent]:
    """Fetch paginated quarantined reconciliation events matching optional filters."""
    reason_code = filters.reason_code if filters is not None else None
    resolved = filters.resolved if filters is not None else None
    cur = await conn.execute(
        """
        SELECT quarantine_id, event_id, event_type, store_id, entity_id,
               reason_code, detail, amount_minor, detected_at, resolved
        FROM quarantined_events
        WHERE (%s::text IS NULL OR store_id = %s)
          AND (%s::text IS NULL OR reason_code = %s)
          AND (%s::boolean IS NULL OR resolved = %s)
        ORDER BY detected_at ASC, event_id ASC
        LIMIT %s OFFSET %s
        """,
        (store_id, store_id, reason_code, reason_code, resolved, resolved, limit, offset),
    )
    return [
        QuarantinedEvent(
            quarantine_id=r[0],
            event_id=r[1],
            event_type=str(r[2]),
            store_id=str(r[3]),
            entity_id=str(r[4]),
            reason_code=str(r[5]),
            detail=str(r[6]),
            amount_minor=int(r[7]),
            detected_at=r[8],
            resolved=bool(r[9]),
        )
        for r in await cur.fetchall()
    ]


async def fetch_loyalty_account(
    conn: AsyncConnection[Any],
    account_id: str,
) -> tuple[LoyaltyAccount, list[LoyaltyNegativeEvent]]:
    """Fetch loyalty PN-counter state and negative-balance audit entries."""
    cur = await conn.execute(
        """
        SELECT account_id, earned_total, burned_total, balance, burn_frozen, fraud_flagged
        FROM loyalty_accounts
        WHERE account_id = %s
        """,
        (account_id,),
    )
    row = await cur.fetchone()
    if row is None:
        raise EntityNotFoundError(f"Loyalty account {account_id} not found")
    acc = LoyaltyAccount(
        account_id=str(row[0]),
        earned_total=int(row[1]),
        burned_total=int(row[2]),
        balance=int(row[3]),
        burn_frozen=bool(row[4]),
        fraud_flagged=bool(row[5]),
    )
    neg_cur = await conn.execute(
        """
        SELECT account_id, store_id, event_id, resulting_balance, fraud_flagged, occurred_at
        FROM loyalty_negative_events
        WHERE account_id = %s
        ORDER BY neg_id ASC
        """,
        (account_id,),
    )
    negs = [
        LoyaltyNegativeEvent(
            account_id=str(r[0]),
            store_id=str(r[1]),
            event_id=r[2],
            resulting_balance=int(r[3]),
            fraud_flagged=bool(r[4]),
            occurred_at=r[5],
        )
        for r in await neg_cur.fetchall()
    ]
    return acc, negs


async def fetch_scheduler_checkpoint(
    conn: AsyncConnection[Any],
    job_name: str,
) -> SchedulerCheckpoint | None:
    """Fetch durable scheduler checkpoint for job_name, if present."""
    cur = await conn.execute(
        "SELECT job_name, last_closed_day, updated_at "
        "FROM scheduler_checkpoints WHERE job_name = %s",
        (job_name,),
    )
    row = await cur.fetchone()
    if row is None:
        return None
    return SchedulerCheckpoint(
        job_name=str(row[0]),
        last_closed_day=row[1],
        updated_at=row[2],
    )


async def upsert_scheduler_checkpoint(
    conn: AsyncConnection[Any],
    job_name: str,
    last_closed_day: date | None,
) -> SchedulerCheckpoint:
    """Insert or update durable scheduler checkpoint for job_name."""
    cur = await conn.execute(
        """
        INSERT INTO scheduler_checkpoints (job_name, last_closed_day, updated_at)
        VALUES (%s, %s, now())
        ON CONFLICT (job_name) DO UPDATE
        SET last_closed_day = EXCLUDED.last_closed_day,
            updated_at = now()
        RETURNING job_name, last_closed_day, updated_at
        """,
        (job_name, last_closed_day),
    )
    row = await cur.fetchone()
    if row is None:
        raise RuntimeError(f"Failed to upsert scheduler checkpoint for {job_name}")
    return SchedulerCheckpoint(
        job_name=str(row[0]),
        last_closed_day=row[1],
        updated_at=row[2],
    )
