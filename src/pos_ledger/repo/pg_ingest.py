"""Atomic batch ingestion and projection dispatch for PostgreSQL."""

from dataclasses import replace
from typing import Any
from uuid import UUID

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.hashing import compute_event_payload_hash
from pos_ledger.domain.models import EventConflictError, EventType, LedgerEvent
from pos_ledger.repo.pg_locks import LOCK_NS_REBUILD, collect_sorted_lock_keys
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
) -> tuple[int, int]:
    """Dispatch a newly accepted event; returns (immediate_quarantined, deferred_quarantined)."""
    etype = event.event_type
    if etype == EventType.SALE:
        return 0, await project_sale(conn, event)
    if etype == EventType.RETURN:
        return await project_return(conn, event), 0
    if etype == EventType.VOID:
        return 0, await project_void(conn, event)
    if etype == EventType.DAY_CLOSED:
        await project_day_closed(conn, event)
    elif etype == EventType.GIFTCARD_ISSUED:
        await project_giftcard_issued(conn, event, config)
    elif etype == EventType.GIFTCARD_LEASE_GRANTED:
        await project_giftcard_lease(conn, event)
    elif etype == EventType.GIFTCARD_REDEEM:
        return await project_giftcard_redeem(conn, event, config), 0
    elif etype in (EventType.LOYALTY_EARN, EventType.LOYALTY_BURN):
        await project_loyalty(conn, event, config)
    return 0, 0


def _deduplicate_batch(events: list[LedgerEvent]) -> list[LedgerEvent]:
    """Compute canonical hashes and deduplicate intra-batch event_ids, failing on conflict."""
    seen_hashes: dict[UUID, str] = {}
    unique: list[LedgerEvent] = []
    for ev in events:
        payload_hash = ev.payload_hash or compute_event_payload_hash(ev)
        existing_hash = seen_hashes.get(ev.event_id)
        if existing_hash is not None:
            if existing_hash != payload_hash:
                raise EventConflictError(
                    f"Conflicting payload hash for duplicate event_id {ev.event_id} in batch"
                )
            continue
        seen_hashes[ev.event_id] = payload_hash
        unique.append(replace(ev, payload_hash=payload_hash))
    return unique


def _build_unnest_columns(events: list[LedgerEvent]) -> tuple[Any, ...]:
    """Pack LedgerEvent fields and provenance columns into arrays for bulk unnest."""
    cols: tuple[list[Any], ...] = tuple([] for _ in range(12))
    for ev in events:
        cols[0].append(ev.event_id)
        cols[1].append(str(ev.event_type))
        cols[2].append(ev.store_id)
        cols[3].append(ev.terminal_id)
        cols[4].append(ev.occurred_at)
        cols[5].append(ev.business_day)
        cols[6].append(Jsonb(ev.payload))
        cols[7].append(ev.payload_hash)
        cols[8].append(ev.schema_version)
        cols[9].append(ev.batch_id)
        cols[10].append(ev.terminal_seq)
        cols[11].append(ev.received_at)
    return cols


async def _insert_events_bulk(
    conn: AsyncConnection[Any],
    events: list[LedgerEvent],
) -> list[LedgerEvent]:
    """Insert unique events, enforce payload_hash conflicts, and return accepted events."""
    cur = await conn.execute(
        """
        INSERT INTO events (
            event_id, event_type, store_id, terminal_id, occurred_at, business_day,
            payload, payload_hash, schema_version, batch_id, terminal_seq, received_at
        )
        SELECT
            t.event_id, t.event_type, t.store_id, t.terminal_id, t.occurred_at, t.business_day,
            t.payload, t.payload_hash, t.schema_version, t.batch_id, t.terminal_seq,
            COALESCE(t.received_at, now())
        FROM unnest(
            %s::uuid[], %s::text[], %s::text[], %s::text[],
            %s::timestamptz[], %s::date[], %s::jsonb[],
            %s::text[], %s::int[], %s::uuid[], %s::bigint[], %s::timestamptz[]
        ) AS t(
            event_id, event_type, store_id, terminal_id, occurred_at, business_day,
            payload, payload_hash, schema_version, batch_id, terminal_seq, received_at
        )
        ON CONFLICT (event_id) DO NOTHING
        RETURNING event_id, ingest_seq
        """,
        _build_unnest_columns(events),
    )
    seq_by_id: dict[UUID, int] = {row[0]: int(row[1]) for row in await cur.fetchall()}
    await _verify_duplicate_hashes(conn, events, seq_by_id)
    accepted = [
        replace(ev, ingest_seq=seq_by_id[ev.event_id]) for ev in events if ev.event_id in seq_by_id
    ]
    accepted.sort(key=lambda e: e.ingest_seq)
    return accepted


async def _verify_duplicate_hashes(
    conn: AsyncConnection[Any],
    events: list[LedgerEvent],
    seq_by_id: dict[UUID, int],
) -> None:
    """Ensure any skipped duplicate event_id matches the stored canonical payload_hash."""
    missing_ids = [ev.event_id for ev in events if ev.event_id not in seq_by_id]
    if not missing_ids:
        return
    cur = await conn.execute(
        "SELECT event_id, payload_hash FROM events WHERE event_id = ANY(%s::uuid[])",
        (missing_ids,),
    )
    stored_hashes = {row[0]: str(row[1]) for row in await cur.fetchall()}
    for ev in events:
        if ev.event_id in seq_by_id:
            continue
        stored_hash = stored_hashes.get(ev.event_id)
        if stored_hash is not None and stored_hash != ev.payload_hash:
            raise EventConflictError(
                f"Conflicting payload hash for existing event_id {ev.event_id}"
            )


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

    await conn.execute("SELECT pg_advisory_xact_lock_shared(%s, %s)", (LOCK_NS_REBUILD, 1))
    lock_ns, lock_keys = collect_sorted_lock_keys(events)
    if lock_ns:
        await conn.execute(
            """
            WITH ordered_locks AS MATERIALIZED (
                SELECT t.ns, t.k, hashtext(t.k) AS lock_key
                FROM unnest(%s::int[], %s::text[]) AS t(ns, k)
                ORDER BY t.ns ASC, hashtext(t.k) ASC, t.k ASC
            )
            SELECT pg_advisory_xact_lock(ns, lock_key) FROM ordered_locks
            """,
            (lock_ns, lock_keys),
        )

    dedup_events = _deduplicate_batch(events)
    accepted_events = await _insert_events_bulk(conn, dedup_events)
    quarantined = 0
    deferred_quarantined = 0
    for ev in accepted_events:
        imm_q, def_q = await _project_single(conn, ev, config)
        quarantined += imm_q
        deferred_quarantined += def_q

    max_seq = accepted_events[-1].ingest_seq if accepted_events else await _current_max_seq(conn)
    return BatchIngestResult(
        accepted=len(accepted_events) - quarantined,
        duplicates=len(events) - len(accepted_events),
        max_ingest_seq=max_seq,
        quarantined=quarantined,
        deferred_quarantined=deferred_quarantined,
    )
