"""PostgreSQL snapshot creation and high-speed COPY-based read-model rebuild."""

import time
from typing import Any

from psycopg import AsyncConnection

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.hashing import compute_projection_checksums
from pos_ledger.domain.models import (
    DayAdjustment,
    EventType,
    GiftCardLease,
    GiftCardOfflineUsage,
    GiftCardOverspend,
    GiftCardState,
    LedgerEvent,
    LedgerState,
    LoyaltyAccount,
    LoyaltyNegativeEvent,
    ParkedReturn,
    QuarantinedEvent,
    SaleRecord,
    StoreDayTotal,
)
from pos_ledger.domain.projector import apply_event
from pos_ledger.domain.snapshots import (
    SNAPSHOT_SCHEMA_VERSION,
    deserialize_ledger_state,
    serialize_ledger_state,
)
from pos_ledger.repo.pg_locks import LOCK_NS_REBUILD
from pos_ledger.repo.protocol import RebuildResult, SnapshotResult


async def _load_state_from_tables(conn: AsyncConnection[Any]) -> LedgerState:
    """Read all 11 read-model tables into a LedgerState for snapshotting."""
    seq_cur = await conn.execute("SELECT COALESCE(MAX(ingest_seq), 0) FROM events")
    seq_row = await seq_cur.fetchone()
    state = LedgerState(max_ingest_seq=int(seq_row[0]) if seq_row else 0)

    await _load_totals_and_sales(conn, state)
    await _load_cards_and_usage(conn, state)
    await _load_loyalty_and_quarantine(conn, state)
    return state


async def _load_totals_and_sales(conn: AsyncConnection[Any], state: LedgerState) -> None:
    """Populate store_totals, day_adjustments, sales_index, and parked_returns."""
    cur = await conn.execute(
        "SELECT store_id, business_day, gross_sales_minor, returns_minor, "
        "voids_minor, adjustments_minor, net_total_minor, is_closed, closed_at_seq "
        "FROM store_daily_totals"
    )
    for r in await cur.fetchall():
        t = StoreDayTotal(
            str(r[0]), r[1], int(r[2]), int(r[3]), int(r[4]), int(r[5]), int(r[6]), bool(r[7]), r[8]
        )
        state.store_totals[(t.store_id, t.business_day)] = t

    cur = await conn.execute(
        "SELECT store_id, effective_business_day, original_business_day, "
        "source_event_id, delta_minor FROM day_adjustments ORDER BY adjustment_id"
    )
    for r in await cur.fetchall():
        state.day_adjustments.append(DayAdjustment(str(r[0]), r[1], r[2], r[3], int(r[4])))

    cur = await conn.execute(
        "SELECT sale_id, store_id, business_day, amount_minor, is_seen, is_voided, returned_minor "
        "FROM sales_index"
    )
    for r in await cur.fetchall():
        s = SaleRecord(r[0], str(r[1]), r[2], r[3], bool(r[4]), bool(r[5]), int(r[6]))
        state.sales_index[s.sale_id] = s

    cur = await conn.execute(
        "SELECT return_id, sale_id, store_id, business_day, amount_minor, resolved "
        "FROM parked_returns"
    )
    for r in await cur.fetchall():
        p = ParkedReturn(r[0], r[1], str(r[2]), r[3], int(r[4]), bool(r[5]))
        state.parked_returns[p.return_id] = p


async def _load_cards_and_usage(conn: AsyncConnection[Any], state: LedgerState) -> None:
    """Populate gift cards, leases, offline usage epochs, and overspends."""
    cur = await conn.execute(
        "SELECT card_id, balance_minor, leased_total_minor, max_offline_overspend_minor, "
        "per_store_offline_cap_minor, flagged_overspend, overspend_minor, fallback_epoch "
        "FROM gift_cards"
    )
    for r in await cur.fetchall():
        c = GiftCardState(
            str(r[0]), int(r[1]), int(r[2]), int(r[3]), int(r[4]), bool(r[5]), int(r[6]), int(r[7])
        )
        state.gift_cards[c.card_id] = c

    cur = await conn.execute(
        "SELECT card_id, store_id, leased_minor, spent_minor, lease_id, lease_epoch "
        "FROM gift_card_leases"
    )
    for r in await cur.fetchall():
        lease = GiftCardLease(str(r[0]), str(r[1]), int(r[2]), int(r[3]), r[4], int(r[5]))
        state.gift_card_leases[(lease.card_id, lease.store_id)] = lease

    cur = await conn.execute(
        "SELECT card_id, store_id, fallback_epoch, spent_minor FROM gift_card_offline_usage"
    )
    for r in await cur.fetchall():
        usage = GiftCardOfflineUsage(str(r[0]), str(r[1]), int(r[2]), int(r[3]))
        state.offline_usage[(usage.card_id, usage.store_id, usage.fallback_epoch)] = usage

    cur = await conn.execute(
        "SELECT card_id, store_id, event_id, overspend_minor, detected_at "
        "FROM gift_card_overspends ORDER BY overspend_id"
    )
    for r in await cur.fetchall():
        state.gift_card_overspends.append(
            GiftCardOverspend(str(r[0]), str(r[1]), r[2], int(r[3]), r[4])
        )


async def _load_loyalty_and_quarantine(conn: AsyncConnection[Any], state: LedgerState) -> None:
    """Populate loyalty accounts, negative events, and quarantined events."""
    cur = await conn.execute(
        "SELECT account_id, earned_total, burned_total, balance, burn_frozen, fraud_flagged "
        "FROM loyalty_accounts"
    )
    for r in await cur.fetchall():
        acc = LoyaltyAccount(str(r[0]), int(r[1]), int(r[2]), int(r[3]), bool(r[4]), bool(r[5]))
        state.loyalty_accounts[acc.account_id] = acc

    cur = await conn.execute(
        "SELECT account_id, store_id, event_id, resulting_balance, fraud_flagged, occurred_at "
        "FROM loyalty_negative_events ORDER BY neg_id"
    )
    for r in await cur.fetchall():
        state.loyalty_negative_events.append(
            LoyaltyNegativeEvent(str(r[0]), str(r[1]), r[2], int(r[3]), bool(r[4]), r[5])
        )

    cur = await conn.execute(
        "SELECT quarantine_id, event_id, event_type, store_id, entity_id, "
        "reason_code, detail, amount_minor, detected_at, resolved "
        "FROM quarantined_events"
    )
    for r in await cur.fetchall():
        q = QuarantinedEvent(
            r[0],
            r[1],
            str(r[2]),
            str(r[3]),
            str(r[4]),
            str(r[5]),
            str(r[6]),
            int(r[7]),
            r[8],
            bool(r[9]),
        )
        state.quarantined_events[q.event_id] = q


async def create_snapshot_pg(conn: AsyncConnection[Any]) -> SnapshotResult:
    """Capture a verified v2 projection snapshot under exclusive rebuild lock."""
    await conn.execute("SELECT pg_advisory_xact_lock(%s, %s)", (LOCK_NS_REBUILD, 1))
    state = await _load_state_from_tables(conn)
    checksums = compute_projection_checksums(state)
    blob, totals_sha = serialize_ledger_state(state)
    await conn.execute(
        """
        INSERT INTO projection_snapshots (snapshot_seq, schema_version, totals_sha256, state_blob)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (snapshot_seq) DO UPDATE
        SET schema_version = EXCLUDED.schema_version,
            totals_sha256 = EXCLUDED.totals_sha256,
            state_blob = EXCLUDED.state_blob
        """,
        (state.max_ingest_seq, SNAPSHOT_SCHEMA_VERSION, totals_sha, blob),
    )
    return SnapshotResult(
        snapshot_seq=state.max_ingest_seq,
        totals_sha256=totals_sha,
        blob_bytes=len(blob),
        aggregate_sha256=checksums.aggregate_sha256,
        projection_hashes=checksums.as_dict(),
    )


async def _restore_best_snapshot(conn: AsyncConnection[Any]) -> tuple[LedgerState, int]:
    """Load the newest valid v2 snapshot or fall back to an empty state at seq 0."""
    cur = await conn.execute(
        "SELECT snapshot_seq, totals_sha256, state_blob FROM projection_snapshots "
        "ORDER BY snapshot_seq DESC"
    )
    for snap_seq, expected_sha, blob in await cur.fetchall():
        try:
            restored = deserialize_ledger_state(bytes(blob), expected_sha256=str(expected_sha))
            return restored, int(snap_seq)
        except ValueError:
            continue
    return LedgerState(), 0


async def _write_rebuilt_state(conn: AsyncConnection[Any], state: LedgerState) -> None:
    """Truncate the 11 read-model tables (preserving scheduler_checkpoints) and COPY-load."""
    await conn.execute(
        """
        TRUNCATE TABLE
            store_daily_totals,
            day_adjustments,
            sales_index,
            parked_returns,
            gift_cards,
            gift_card_leases,
            gift_card_offline_usage,
            gift_card_overspends,
            loyalty_accounts,
            loyalty_negative_events,
            quarantined_events
        RESTART IDENTITY
        """
    )
    await _copy_totals_and_sales(conn, state)
    await _copy_cards_and_leases(conn, state)
    await _copy_loyalty_and_quarantine(conn, state)


async def _copy_totals_and_sales(conn: AsyncConnection[Any], state: LedgerState) -> None:
    """Bulk-copy totals, adjustments, sales_index, and parked_returns."""
    async with conn.cursor() as cur:
        async with cur.copy(
            "COPY store_daily_totals (store_id, business_day, gross_sales_minor, returns_minor, "
            "voids_minor, adjustments_minor, net_total_minor, is_closed, closed_at_seq) FROM STDIN"
        ) as copy:
            for t in state.store_totals.values():
                await copy.write_row(
                    (
                        t.store_id,
                        t.business_day,
                        t.gross_sales_minor,
                        t.returns_minor,
                        t.voids_minor,
                        t.adjustments_minor,
                        t.net_total_minor,
                        t.is_closed,
                        t.closed_at_seq,
                    )
                )
        async with cur.copy(
            "COPY day_adjustments (store_id, effective_business_day, original_business_day, "
            "source_event_id, delta_minor) FROM STDIN"
        ) as copy:
            for a in state.day_adjustments:
                await copy.write_row(
                    (
                        a.store_id,
                        a.effective_business_day,
                        a.original_business_day,
                        a.source_event_id,
                        a.delta_minor,
                    )
                )
        async with cur.copy(
            "COPY sales_index (sale_id, store_id, business_day, amount_minor, "
            "is_seen, is_voided, returned_minor) FROM STDIN"
        ) as copy:
            for s in state.sales_index.values():
                await copy.write_row(
                    (
                        s.sale_id,
                        s.store_id,
                        s.business_day,
                        s.amount_minor,
                        s.is_seen,
                        s.is_voided,
                        s.returned_minor,
                    )
                )
        async with cur.copy(
            "COPY parked_returns (return_id, sale_id, store_id, business_day, "
            "amount_minor, resolved) FROM STDIN"
        ) as copy:
            for p in state.parked_returns.values():
                await copy.write_row(
                    (p.return_id, p.sale_id, p.store_id, p.business_day, p.amount_minor, p.resolved)
                )


async def _copy_cards_and_leases(conn: AsyncConnection[Any], state: LedgerState) -> None:
    """Bulk-copy gift cards, leases, offline usage epochs, and overspends."""
    async with conn.cursor() as cur:
        async with cur.copy(
            "COPY gift_cards (card_id, balance_minor, leased_total_minor, "
            "max_offline_overspend_minor, per_store_offline_cap_minor, "
            "flagged_overspend, overspend_minor, fallback_epoch) FROM STDIN"
        ) as copy:
            for c in state.gift_cards.values():
                await copy.write_row(
                    (
                        c.card_id,
                        c.balance_minor,
                        c.leased_total_minor,
                        c.max_offline_overspend_minor,
                        c.per_store_offline_cap_minor,
                        c.flagged_overspend,
                        c.overspend_minor,
                        c.fallback_epoch,
                    )
                )
        async with cur.copy(
            "COPY gift_card_leases (card_id, store_id, leased_minor, spent_minor, "
            "lease_id, lease_epoch) FROM STDIN"
        ) as copy:
            for lease in state.gift_card_leases.values():
                await copy.write_row(
                    (
                        lease.card_id,
                        lease.store_id,
                        lease.leased_minor,
                        lease.spent_minor,
                        lease.lease_id,
                        lease.lease_epoch,
                    )
                )
        async with cur.copy(
            "COPY gift_card_offline_usage (card_id, store_id, fallback_epoch, spent_minor) "
            "FROM STDIN"
        ) as copy:
            for u in state.offline_usage.values():
                await copy.write_row((u.card_id, u.store_id, u.fallback_epoch, u.spent_minor))
        async with cur.copy(
            "COPY gift_card_overspends (card_id, store_id, event_id, overspend_minor, detected_at) "
            "FROM STDIN"
        ) as copy:
            for o in state.gift_card_overspends:
                await copy.write_row(
                    (o.card_id, o.store_id, o.event_id, o.overspend_minor, o.detected_at)
                )


async def _copy_loyalty_and_quarantine(conn: AsyncConnection[Any], state: LedgerState) -> None:
    """Bulk-copy loyalty accounts, negative-balance audit events, and quarantined events."""
    async with conn.cursor() as cur:
        async with cur.copy(
            "COPY loyalty_accounts (account_id, earned_total, burned_total, balance, "
            "burn_frozen, fraud_flagged) FROM STDIN"
        ) as copy:
            for acc in state.loyalty_accounts.values():
                await copy.write_row(
                    (
                        acc.account_id,
                        acc.earned_total,
                        acc.burned_total,
                        acc.balance,
                        acc.burn_frozen,
                        acc.fraud_flagged,
                    )
                )
        async with cur.copy(
            "COPY loyalty_negative_events (account_id, store_id, event_id, "
            "resulting_balance, fraud_flagged, occurred_at) FROM STDIN"
        ) as copy:
            for n in state.loyalty_negative_events:
                await copy.write_row(
                    (
                        n.account_id,
                        n.store_id,
                        n.event_id,
                        n.resulting_balance,
                        n.fraud_flagged,
                        n.occurred_at,
                    )
                )
        async with cur.copy(
            "COPY quarantined_events (quarantine_id, event_id, event_type, store_id, entity_id, "
            "reason_code, detail, amount_minor, detected_at, resolved) FROM STDIN"
        ) as copy:
            for q in state.quarantined_events.values():
                await copy.write_row(
                    (
                        q.quarantine_id,
                        q.event_id,
                        q.event_type,
                        q.store_id,
                        q.entity_id,
                        q.reason_code,
                        q.detail,
                        q.amount_minor,
                        q.detected_at,
                        q.resolved,
                    )
                )


async def rebuild_read_models_pg(
    conn: AsyncConnection[Any],
    config: LedgerConfig,
    *,
    use_snapshots: bool = True,
) -> RebuildResult:
    """Drop read models and deterministically rebuild them from snapshot + tail events."""
    started = time.perf_counter()
    await conn.execute("SELECT pg_advisory_xact_lock(%s, %s)", (LOCK_NS_REBUILD, 1))

    state, snap_seq = await _restore_best_snapshot(conn) if use_snapshots else (LedgerState(), 0)
    replayed = 0
    async with conn.cursor(name="rebuild_events_stream") as stream_cur:
        stream_cur.itersize = 5000
        await stream_cur.execute(
            """
            SELECT ingest_seq, event_id, event_type, store_id, terminal_id,
                   occurred_at, business_day, payload, payload_hash
            FROM events
            WHERE ingest_seq > %s
            ORDER BY ingest_seq ASC
            """,
            (snap_seq,),
        )
        async for r in stream_cur:
            ev = LedgerEvent(
                ingest_seq=int(r[0]),
                event_id=r[1],
                event_type=EventType(str(r[2])),
                store_id=str(r[3]),
                terminal_id=str(r[4]),
                occurred_at=r[5],
                business_day=r[6],
                payload=dict(r[7]),
                payload_hash=str(r[8]),
            )
            apply_event(state, ev, config, dedup=False)
            replayed += 1

    await _write_rebuilt_state(conn, state)
    elapsed_ms = (time.perf_counter() - started) * 1000.0
    checksums = compute_projection_checksums(state)
    return RebuildResult(
        events_replayed=replayed,
        snapshot_used_seq=snap_seq,
        target_seq=state.max_ingest_seq,
        elapsed_ms=elapsed_ms,
        totals_sha256=checksums.store_totals_sha256,
        aggregate_sha256=checksums.aggregate_sha256,
        projection_hashes=checksums.as_dict(),
    )
