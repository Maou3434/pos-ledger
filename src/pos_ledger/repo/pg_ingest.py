"""Atomic batch ingestion and projection dispatch for PostgreSQL."""

from typing import Any
from uuid import UUID

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.models import EventType, LedgerEvent
from pos_ledger.repo.pg_locks import collect_sorted_lock_keys
from pos_ledger.repo.pg_projections import (
    project_day_closed,
    project_giftcard_issued,
    project_giftcard_lease,
    project_giftcard_redeem,
    project_loyalty,
    project_return,
    project_sale,
    project_void,
)
from pos_ledger.repo.protocol import BatchIngestResult


async def _project_single(
    conn: AsyncConnection[Any],
    event: LedgerEvent,
    config: LedgerConfig,
) -> None:
    """Dispatch a newly accepted event to its PostgreSQL projection handler."""
    etype = event.event_type
    if etype == EventType.SALE:
        await project_sale(conn, event)
    elif etype == EventType.RETURN:
        await project_return(conn, event)
    elif etype == EventType.VOID:
        await project_void(conn, event)
    elif etype == EventType.DAY_CLOSED:
        await project_day_closed(conn, event)
    elif etype == EventType.GIFTCARD_ISSUED:
        await project_giftcard_issued(conn, event, config)
    elif etype == EventType.GIFTCARD_LEASE_GRANTED:
        await project_giftcard_lease(conn, event)
    elif etype == EventType.GIFTCARD_REDEEM:
        await project_giftcard_redeem(conn, event, config)
    elif etype in (EventType.LOYALTY_EARN, EventType.LOYALTY_BURN):
        await project_loyalty(conn, event, config)


def _deduplicate_batch(events: list[LedgerEvent]) -> list[LedgerEvent]:
    """Preserve first occurrence of each event_id within a single batch."""
    seen: set[UUID] = set()
    unique: list[LedgerEvent] = []
    for ev in events:
        if ev.event_id not in seen:
            seen.add(ev.event_id)
            unique.append(ev)
    return unique


def _build_unnest_columns(events: list[LedgerEvent]) -> tuple[Any, ...]:
    """Pack LedgerEvent fields into column arrays for bulk PostgreSQL unnest."""
    return (
        [ev.event_id for ev in events],
        [str(ev.event_type) for ev in events],
        [ev.store_id for ev in events],
        [ev.terminal_id for ev in events],
        [ev.occurred_at for ev in events],
        [ev.business_day for ev in events],
        [Jsonb(ev.payload) for ev in events],
    )


async def _insert_events_bulk(
    conn: AsyncConnection[Any],
    events: list[LedgerEvent],
) -> list[LedgerEvent]:
    """Insert unique events with ON CONFLICT DO NOTHING and return accepted ones ordered by seq."""
    cur = await conn.execute(
        """
        INSERT INTO events (
            event_id, event_type, store_id, terminal_id, occurred_at, business_day, payload
        )
        SELECT * FROM unnest(
            %s::uuid[], %s::text[], %s::text[], %s::text[],
            %s::timestamptz[], %s::date[], %s::jsonb[]
        )
        ON CONFLICT (event_id) DO NOTHING
        RETURNING event_id, ingest_seq
        """,
        _build_unnest_columns(events),
    )
    seq_by_id: dict[UUID, int] = {row[0]: int(row[1]) for row in await cur.fetchall()}
    accepted = [
        LedgerEvent(
            event_id=ev.event_id,
            event_type=ev.event_type,
            store_id=ev.store_id,
            terminal_id=ev.terminal_id,
            occurred_at=ev.occurred_at,
            business_day=ev.business_day,
            payload=ev.payload,
            ingest_seq=seq_by_id[ev.event_id],
        )
        for ev in events
        if ev.event_id in seq_by_id
    ]
    accepted.sort(key=lambda e: e.ingest_seq)
    return accepted


async def _current_max_seq(conn: AsyncConnection[Any]) -> int:
    """Query the current maximum ingest_seq in events."""
    cur = await conn.execute("SELECT COALESCE(MAX(ingest_seq), 0) FROM events")
    row = await cur.fetchone()
    return int(row[0]) if row else 0


async def ingest_batch_pg(
    conn: AsyncConnection[Any],
    events: list[LedgerEvent],
    config: LedgerConfig,
) -> BatchIngestResult:
    """Insert batch idempotently and update all projections inside one ACID transaction."""
    if not events:
        return BatchIngestResult(0, 0, await _current_max_seq(conn))

    lock_ns, lock_keys = collect_sorted_lock_keys(events)
    if lock_ns:
        await conn.execute(
            "SELECT pg_advisory_xact_lock(t.ns, hashtext(t.k)) "
            "FROM unnest(%s::int[], %s::text[]) AS t(ns, k)",
            (lock_ns, lock_keys),
        )

    dedup_events = _deduplicate_batch(events)
    accepted_events = await _insert_events_bulk(conn, dedup_events)
    for ev in accepted_events:
        await _project_single(conn, ev, config)

    max_seq = accepted_events[-1].ingest_seq if accepted_events else await _current_max_seq(conn)
    return BatchIngestResult(
        accepted=len(accepted_events),
        duplicates=len(events) - len(accepted_events),
        max_ingest_seq=max_seq,
    )
