"""Level-3 benchmark proving complete 7-projection snapshot-accelerated rebuild at 10M events."""

import argparse
import asyncio
import copy
import hashlib
import json
import sys
import time
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, urlunparse
from uuid import UUID, uuid5

import psycopg
from psycopg.types.json import Jsonb

from pos_ledger.config import LedgerConfig
from pos_ledger.db.pool import load_schema_sql
from pos_ledger.domain.hashing import compute_event_payload_hash, compute_projection_checksums
from pos_ledger.domain.models import (
    EventType,
    LedgerEvent,
    LedgerState,
    LoyaltyAccount,
    deterministic_lease_id,
)
from pos_ledger.domain.projector import apply_event
from pos_ledger.domain.snapshots import SNAPSHOT_SCHEMA_VERSION, serialize_ledger_state
from pos_ledger.repo.pg_rebuild import rebuild_read_models_pg

BENCH_DB_NAME = "pos_ledger_bench_10m"
TOTAL_EVENTS = 10_000_000
SNAPSHOT_AT_SEQ = 9_950_000
PRE_SNAPSHOT_MIXED_EVENTS = 10_000
NUM_STORES = 300
NUM_LOYALTY_ACCOUNTS = 10_000
BULK_LOYALTY_POINTS = 10
_BULK_TS = datetime(2026, 12, 6, 12, 0, tzinfo=UTC)
_BULK_DAY = date(2026, 12, 6)
_NS_BENCH = UUID("4b7f8c2a-5922-4a2b-9d1a-123456789abc")


@dataclass(frozen=True, slots=True)
class BenchmarkConfig:
    """Sizing parameters for the complete 7-projection snapshot rebuild benchmark."""

    total_events: int = TOTAL_EVENTS
    snapshot_at_seq: int = SNAPSHOT_AT_SEQ
    pre_snapshot_mixed_events: int = PRE_SNAPSHOT_MIXED_EVENTS
    num_stores: int = NUM_STORES
    num_loyalty_accounts: int = NUM_LOYALTY_ACCOUNTS

    @property
    def bulk_loyalty_events(self) -> int:
        """Number of Segment-1 bulk loyalty_earn events before the mixed pre-snapshot segment."""
        return self.snapshot_at_seq - self.pre_snapshot_mixed_events

    @property
    def tail_events(self) -> int:
        """Number of Segment-3 mixed tail events replayed after the snapshot."""
        return self.total_events - self.snapshot_at_seq


def _replace_db_name(admin_url: str, db_name: str) -> str:
    parsed = urlparse(admin_url)
    return urlunparse(parsed._replace(path=f"/{db_name}"))


def _bench_uuid(label: str) -> UUID:
    return uuid5(_NS_BENCH, label)


def _bulk_event_uuid(seq: int) -> UUID:
    """Match PostgreSQL md5(g::text)::uuid deterministically."""
    return UUID(hashlib.md5(str(seq).encode("utf-8"), usedforsecurity=False).hexdigest())


def build_bulk_loyalty_events(cfg: BenchmarkConfig) -> list[LedgerEvent]:
    """Build explicit Segment-1 LedgerEvents for small-scale full-replay oracle tests."""
    events: list[LedgerEvent] = []
    for g in range(1, cfg.bulk_loyalty_events + 1):
        store_num = ((g - 1) % cfg.num_stores) + 1
        term_num = ((g - 1) % 2400) + 1
        acc_num = ((g - 1) % cfg.num_loyalty_accounts) + 1
        events.append(
            LedgerEvent(
                event_id=_bulk_event_uuid(g),
                event_type=EventType.LOYALTY_EARN,
                store_id=f"S-{store_num:03d}",
                terminal_id=f"T-{term_num:04d}",
                occurred_at=_BULK_TS,
                business_day=_BULK_DAY,
                payload={"account_id": f"LOY-B-{acc_num:05d}", "points": BULK_LOYALTY_POINTS},
                ingest_seq=g,
            )
        )
    return events


def build_bulk_loyalty_state(cfg: BenchmarkConfig) -> LedgerState:
    """Construct the exact closed-form LedgerState produced by Segment 1."""
    state = LedgerState(max_ingest_seq=cfg.bulk_loyalty_events)
    bulk = cfg.bulk_loyalty_events
    base = bulk // cfg.num_loyalty_accounts
    rem = bulk % cfg.num_loyalty_accounts
    for i in range(1, cfg.num_loyalty_accounts + 1):
        cnt = base + (1 if i <= rem else 0)
        if cnt == 0:
            continue
        acc_id = f"LOY-B-{i:05d}"
        earned = cnt * BULK_LOYALTY_POINTS
        state.loyalty_accounts[acc_id] = LoyaltyAccount(
            account_id=acc_id,
            earned_total=earned,
            burned_total=0,
            balance=earned,
            burn_frozen=False,
            fraud_flagged=False,
        )
    return state


def build_pre_snapshot_events(cfg: BenchmarkConfig) -> tuple[list[LedgerEvent], UUID, UUID]:
    """Build deterministic Segment-2 mixed events spanning all 7 projection groups."""
    if cfg.pre_snapshot_mixed_events < 20:
        raise ValueError("pre_snapshot_mixed_events must be >= 20")

    start_seq = cfg.bulk_loyalty_events + 1
    d7 = date(2026, 12, 7)
    d8 = date(2026, 12, 8)
    ts7 = datetime(2026, 12, 7, 14, 0, tzinfo=UTC)
    ts7_late = datetime(2026, 12, 7, 20, 0, tzinfo=UTC)
    ts8 = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)

    lease_id = str(deterministic_lease_id("GC-MIX-1", "S-001", 1))
    sale_mix_1 = _bench_uuid("sale-mix-1")
    sale_mix_2 = _bench_uuid("sale-mix-2")
    pending_orphan_sale = _bench_uuid("pending-orphan-sale")
    tombstone_sale = _bench_uuid("tombstone-sale")
    unresolved_orphan_sale = _bench_uuid("unresolved-orphan-sale")

    core_specs: list[tuple[EventType, str, datetime, date, dict[str, Any]]] = [
        (
            EventType.GIFTCARD_ISSUED,
            "HQ",
            ts7,
            d7,
            {
                "card_id": "GC-MIX-1",
                "balance_minor": 1000,
                "max_offline_overspend_minor": 2000,
                "per_store_offline_cap_minor": 2500,
            },
        ),
        (
            EventType.GIFTCARD_LEASE_GRANTED,
            "S-001",
            ts7,
            d7,
            {"card_id": "GC-MIX-1", "leased_minor": 600, "lease_id": lease_id},
        ),
        (
            EventType.GIFTCARD_REDEEM,
            "S-001",
            ts7,
            d7,
            {
                "card_id": "GC-MIX-1",
                "amount_minor": 500,
                "mode": "offline",
                "lease_id": lease_id,
            },
        ),
        (
            EventType.GIFTCARD_REDEEM,
            "S-002",
            ts7,
            d7,
            {"card_id": "GC-MIX-1", "amount_minor": 400, "mode": "offline", "auth_epoch": 0},
        ),
        (
            EventType.GIFTCARD_REDEEM,
            "S-003",
            ts7,
            d7,
            {"card_id": "GC-MIX-1", "amount_minor": 400, "mode": "offline", "auth_epoch": 0},
        ),
        (
            EventType.GIFTCARD_REDEEM,
            "S-004",
            ts7,
            d7,
            {"card_id": "GC-MIX-1", "amount_minor": 900, "mode": "offline", "auth_epoch": 0},
        ),
        (
            EventType.GIFTCARD_REDEEM,
            "S-005",
            ts7,
            d7,
            {"card_id": "GC-MIX-1", "amount_minor": 100, "mode": "offline"},
        ),
        (EventType.DAY_CLOSED, "S-001", ts7_late, d7, {}),
        (
            EventType.SALE,
            "S-001",
            ts7_late,
            d7,
            {"sale_id": str(_bench_uuid("late-sale-1")), "amount_minor": 750},
        ),
        (
            EventType.SALE,
            "S-002",
            ts7,
            d7,
            {"sale_id": str(sale_mix_1), "amount_minor": 1000},
        ),
        (
            EventType.RETURN,
            "S-002",
            ts7,
            d7,
            {"sale_id": str(sale_mix_1), "amount_minor": 300},
        ),
        (
            EventType.RETURN,
            "S-002",
            ts7,
            d7,
            {"sale_id": str(sale_mix_1), "amount_minor": 900},
        ),
        (EventType.VOID, "S-002", ts7, d7, {"sale_id": str(sale_mix_1)}),
        (
            EventType.SALE,
            "S-003",
            ts7,
            d7,
            {"sale_id": str(sale_mix_2), "amount_minor": 1200},
        ),
        (
            EventType.RETURN,
            "S-003",
            ts7,
            d7,
            {"sale_id": str(unresolved_orphan_sale), "amount_minor": 250},
        ),
        (
            EventType.RETURN,
            "S-004",
            ts7,
            d7,
            {"sale_id": str(pending_orphan_sale), "amount_minor": 300},
        ),
        (EventType.VOID, "S-004", ts7, d7, {"sale_id": str(tombstone_sale)}),
        (EventType.LOYALTY_EARN, "S-001", ts7, d7, {"account_id": "LOY-MIX-NEG", "points": 100}),
        (EventType.LOYALTY_BURN, "S-001", ts7, d7, {"account_id": "LOY-MIX-NEG", "points": 700}),
        (
            EventType.SALE,
            "S-004",
            ts7,
            d7,
            {"sale_id": str(_bench_uuid("sale-core-last")), "amount_minor": 500},
        ),
    ]

    events: list[LedgerEvent] = []
    for offset, (etype, sid, occurred, bday, payload) in enumerate(core_specs):
        seq = start_seq + offset
        events.append(
            LedgerEvent(
                event_id=_bench_uuid(f"pre-core-{seq}"),
                event_type=etype,
                store_id=sid,
                terminal_id="T-0001",
                occurred_at=occurred,
                business_day=bday,
                payload=payload,
                ingest_seq=seq,
            )
        )

    last_sale: tuple[UUID, str] | None = None
    for idx in range(len(core_specs), cfg.pre_snapshot_mixed_events):
        seq = start_seq + idx
        sid = f"S-{((idx % cfg.num_stores) + 1):03d}"
        if idx % 5 == 1 and last_sale is not None:
            prev_sale_id, prev_store = last_sale
            ev = LedgerEvent(
                event_id=_bench_uuid(f"pre-ret-{seq}"),
                event_type=EventType.RETURN,
                store_id=prev_store,
                terminal_id="T-0002",
                occurred_at=ts8,
                business_day=d8,
                payload={"sale_id": str(prev_sale_id), "amount_minor": 100},
                ingest_seq=seq,
            )
            last_sale = None
        elif idx % 5 == 3:
            acc_id = f"LOY-B-{((idx % cfg.num_loyalty_accounts) + 1):05d}"
            ev = LedgerEvent(
                event_id=_bench_uuid(f"pre-loy-{seq}"),
                event_type=EventType.LOYALTY_BURN if idx % 10 == 3 else EventType.LOYALTY_EARN,
                store_id=sid,
                terminal_id="T-0003",
                occurred_at=ts8,
                business_day=d8,
                payload={"account_id": acc_id, "points": 5},
                ingest_seq=seq,
            )
        else:
            sale_id = _bench_uuid(f"pre-sale-{seq}")
            ev = LedgerEvent(
                event_id=sale_id,
                event_type=EventType.SALE,
                store_id=sid,
                terminal_id="T-0001",
                occurred_at=ts8,
                business_day=d8,
                payload={"sale_id": str(sale_id), "amount_minor": 500 + (idx % 200)},
                ingest_seq=seq,
            )
            last_sale = (sale_id, sid)
        events.append(ev)

    return events, pending_orphan_sale, tombstone_sale


def build_tail_events(
    cfg: BenchmarkConfig,
    pending_orphan_sale: UUID,
    tombstone_sale: UUID,
) -> list[LedgerEvent]:
    """Build deterministic Segment-3 tail events replayed over the snapshot."""
    if cfg.tail_events < 6:
        raise ValueError("tail_events must be >= 6")

    start_seq = cfg.snapshot_at_seq + 1
    d7 = date(2026, 12, 7)
    d8 = date(2026, 12, 8)
    ts8 = datetime(2026, 12, 8, 15, 0, tzinfo=UTC)

    core_tail: list[tuple[UUID, EventType, str, date, dict[str, Any]]] = [
        (
            pending_orphan_sale,
            EventType.SALE,
            "S-004",
            d7,
            {"sale_id": str(pending_orphan_sale), "amount_minor": 1000},
        ),
        (
            tombstone_sale,
            EventType.SALE,
            "S-004",
            d7,
            {"sale_id": str(tombstone_sale), "amount_minor": 400},
        ),
        (
            _bench_uuid("tail-ret-tomb"),
            EventType.RETURN,
            "S-004",
            d7,
            {"sale_id": str(tombstone_sale), "amount_minor": 100},
        ),
        (
            _bench_uuid("tail-gc-unl"),
            EventType.GIFTCARD_REDEEM,
            "S-006",
            d8,
            {"card_id": "GC-MIX-1", "amount_minor": 400, "mode": "offline", "auth_epoch": 0},
        ),
        (_bench_uuid("tail-close-s2"), EventType.DAY_CLOSED, "S-002", d7, {}),
        (
            _bench_uuid("tail-late-s2"),
            EventType.SALE,
            "S-002",
            d7,
            {"sale_id": str(_bench_uuid("tail-late-s2-sale")), "amount_minor": 650},
        ),
    ]

    events: list[LedgerEvent] = []
    for offset, (eid, etype, sid, bday, payload) in enumerate(core_tail):
        events.append(
            LedgerEvent(
                event_id=eid,
                event_type=etype,
                store_id=sid,
                terminal_id="T-0001",
                occurred_at=ts8,
                business_day=bday,
                payload=payload,
                ingest_seq=start_seq + offset,
            )
        )

    last_sale: tuple[UUID, str] | None = None
    for idx in range(len(core_tail), cfg.tail_events):
        seq = start_seq + idx
        sid = f"S-{((idx % cfg.num_stores) + 1):03d}"
        if idx % 5 == 1 and last_sale is not None:
            prev_sale_id, prev_store = last_sale
            ev = LedgerEvent(
                event_id=_bench_uuid(f"tail-ret-{seq}"),
                event_type=EventType.RETURN,
                store_id=prev_store,
                terminal_id="T-0002",
                occurred_at=ts8,
                business_day=d8,
                payload={"sale_id": str(prev_sale_id), "amount_minor": 100},
                ingest_seq=seq,
            )
            last_sale = None
        elif idx % 5 == 3:
            acc_id = f"LOY-B-{((idx % cfg.num_loyalty_accounts) + 1):05d}"
            ev = LedgerEvent(
                event_id=_bench_uuid(f"tail-loy-{seq}"),
                event_type=EventType.LOYALTY_EARN,
                store_id=sid,
                terminal_id="T-0003",
                occurred_at=ts8,
                business_day=d8,
                payload={"account_id": acc_id, "points": 2},
                ingest_seq=seq,
            )
        else:
            sale_id = _bench_uuid(f"tail-sale-{seq}")
            ev = LedgerEvent(
                event_id=sale_id,
                event_type=EventType.SALE,
                store_id=sid,
                terminal_id="T-0001",
                occurred_at=ts8,
                business_day=d8,
                payload={"sale_id": str(sale_id), "amount_minor": 400 + (idx % 200)},
                ingest_seq=seq,
            )
            last_sale = (sale_id, sid)
        events.append(ev)

    return events


def build_complete_snapshot_state(
    cfg: BenchmarkConfig,
    pre_events: list[LedgerEvent],
    ledger_cfg: LedgerConfig | None = None,
) -> LedgerState:
    """Build complete v2 snapshot state across all 11 read-model tables up to snapshot_at_seq."""
    resolved_cfg = ledger_cfg or LedgerConfig()
    state = build_bulk_loyalty_state(cfg)
    for ev in pre_events:
        apply_event(state, ev, resolved_cfg, dedup=False)
    state.max_ingest_seq = cfg.snapshot_at_seq
    return state


async def seed_synthetic_events(
    conn: psycopg.AsyncConnection[Any],
    total_events: int = TOTAL_EVENTS,
    num_stores: int = NUM_STORES,
    num_loyalty_accounts: int = NUM_LOYALTY_ACCOUNTS,
) -> float:
    """Bulk-insert Segment-1 synthetic loyalty_earn events and return elapsed seconds."""
    t_seed_start = time.perf_counter()
    async with conn.transaction():
        await conn.execute(
            """
            INSERT INTO events (
                event_id, event_type, store_id, terminal_id,
                occurred_at, business_day, payload, payload_hash
            )
            SELECT
                md5(g::text)::uuid,
                'loyalty_earn',
                'S-' || lpad((((g - 1) %% %s) + 1)::text, 3, '0'),
                'T-' || lpad((((g - 1) %% 2400) + 1)::text, 4, '0'),
                %s,
                %s,
                jsonb_build_object(
                    'account_id', 'LOY-B-' || lpad((((g - 1) %% %s) + 1)::text, 5, '0'),
                    'points', %s
                ),
                encode(sha256(convert_to(g::text, 'UTF8')), 'hex')
            FROM generate_series(1, %s) AS g
            """,
            (
                num_stores,
                _BULK_TS,
                _BULK_DAY,
                num_loyalty_accounts,
                BULK_LOYALTY_POINTS,
                total_events,
            ),
        )
    return time.perf_counter() - t_seed_start


async def _copy_events(
    conn: psycopg.AsyncConnection[Any],
    events: list[LedgerEvent],
) -> float:
    """Bulk-load Segment-2/3 LedgerEvents into PostgreSQL events via COPY."""
    started = time.perf_counter()
    async with (
        conn.transaction(),
        conn.cursor() as cur,
        cur.copy(
            "COPY events (event_id, event_type, store_id, terminal_id, "
            "occurred_at, business_day, payload, payload_hash) FROM STDIN"
        ) as copy_cur,
    ):
        for ev in events:
            await copy_cur.write_row(
                (
                    ev.event_id,
                    str(ev.event_type),
                    ev.store_id,
                    ev.terminal_id,
                    ev.occurred_at,
                    ev.business_day,
                    Jsonb(ev.payload),
                    compute_event_payload_hash(ev),
                )
            )
    return time.perf_counter() - started


_TABLE_COUNT_QUERIES: tuple[tuple[str, str], ...] = (
    ("store_daily_totals", "SELECT COUNT(*) FROM store_daily_totals"),
    ("day_adjustments", "SELECT COUNT(*) FROM day_adjustments"),
    ("sales_index", "SELECT COUNT(*) FROM sales_index"),
    ("parked_returns", "SELECT COUNT(*) FROM parked_returns"),
    ("gift_cards", "SELECT COUNT(*) FROM gift_cards"),
    ("gift_card_leases", "SELECT COUNT(*) FROM gift_card_leases"),
    ("gift_card_offline_usage", "SELECT COUNT(*) FROM gift_card_offline_usage"),
    ("gift_card_overspends", "SELECT COUNT(*) FROM gift_card_overspends"),
    ("loyalty_accounts", "SELECT COUNT(*) FROM loyalty_accounts"),
    ("loyalty_negative_events", "SELECT COUNT(*) FROM loyalty_negative_events"),
    ("quarantined_events", "SELECT COUNT(*) FROM quarantined_events"),
)


async def _fetch_table_counts(conn: psycopg.AsyncConnection[Any]) -> dict[str, int]:
    """Read row counts across all 11 read-model tables after rebuild."""
    counts: dict[str, int] = {}
    for tbl, query in _TABLE_COUNT_QUERIES:
        cur = await conn.execute(query)
        row = await cur.fetchone()
        counts[tbl] = int(row[0]) if row else 0
    return counts


async def run_10m_benchmark(
    admin_database_url: str,
    output_json: Path | None = None,
    cfg: BenchmarkConfig | None = None,
) -> dict[str, object]:
    """Seed 10M events and verify complete 7-projection snapshot rebuild against oracle."""
    bench_cfg = cfg or BenchmarkConfig()
    ledger_cfg = LedgerConfig()
    bench_url = _replace_db_name(admin_database_url, BENCH_DB_NAME)

    async with await psycopg.AsyncConnection.connect(admin_database_url, autocommit=True) as admin:
        await admin.execute(f"DROP DATABASE IF EXISTS {BENCH_DB_NAME} WITH (FORCE)")
        await admin.execute(f"CREATE DATABASE {BENCH_DB_NAME}")

    try:
        async with await psycopg.AsyncConnection.connect(bench_url) as conn:
            async with conn.transaction():
                await conn.execute(load_schema_sql())

            pre_events, pending_orphan_sale, tombstone_sale = build_pre_snapshot_events(bench_cfg)
            tail_events = build_tail_events(bench_cfg, pending_orphan_sale, tombstone_sale)

            seed_s = await seed_synthetic_events(
                conn,
                total_events=bench_cfg.bulk_loyalty_events,
                num_stores=bench_cfg.num_stores,
                num_loyalty_accounts=bench_cfg.num_loyalty_accounts,
            )
            seed_s += await _copy_events(conn, pre_events)
            seed_s += await _copy_events(conn, tail_events)

            snap_state = build_complete_snapshot_state(bench_cfg, pre_events, ledger_cfg)
            blob, snap_totals_sha = serialize_ledger_state(snap_state)

            oracle_state = copy.deepcopy(snap_state)
            for ev in tail_events:
                apply_event(oracle_state, ev, ledger_cfg, dedup=False)
            oracle_checksums = compute_projection_checksums(oracle_state)

            async with conn.transaction():
                await conn.execute(
                    """
                    INSERT INTO projection_snapshots
                        (snapshot_seq, schema_version, totals_sha256, state_blob)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (
                        bench_cfg.snapshot_at_seq,
                        SNAPSHOT_SCHEMA_VERSION,
                        snap_totals_sha,
                        blob,
                    ),
                )
                result = await rebuild_read_models_pg(conn, ledger_cfg, use_snapshots=True)

            cur = await conn.execute("SELECT COUNT(*) FROM events")
            row = await cur.fetchone()
            ev_count = int(row[0]) if row else 0
            table_counts = await _fetch_table_counts(conn)

            assert ev_count == bench_cfg.total_events
            assert result.snapshot_used_seq == bench_cfg.snapshot_at_seq
            assert result.events_replayed == bench_cfg.tail_events
            assert result.target_seq == bench_cfg.total_events
            assert result.totals_sha256 == oracle_checksums.store_totals_sha256
            assert result.aggregate_sha256 == oracle_checksums.aggregate_sha256
            assert result.projection_hashes == oracle_checksums.as_dict()
            assert table_counts == {
                "store_daily_totals": len(oracle_state.store_totals),
                "day_adjustments": len(oracle_state.day_adjustments),
                "sales_index": len(oracle_state.sales_index),
                "parked_returns": len(oracle_state.parked_returns),
                "gift_cards": len(oracle_state.gift_cards),
                "gift_card_leases": len(oracle_state.gift_card_leases),
                "gift_card_offline_usage": len(oracle_state.offline_usage),
                "gift_card_overspends": len(oracle_state.gift_card_overspends),
                "loyalty_accounts": len(oracle_state.loyalty_accounts),
                "loyalty_negative_events": len(oracle_state.loyalty_negative_events),
                "quarantined_events": len(oracle_state.quarantined_events),
            }

            print("=== 10M-EVENT COMPLETE 7-PROJECTION SNAPSHOT REBUILD BENCHMARK ===")
            print(f"Events seeded           : {ev_count:,} ({seed_s:.2f}s)")
            print(f"Snapshot seq            : {result.snapshot_used_seq:,} ({len(blob):,} bytes)")
            print(f"Tail events replayed    : {result.events_replayed:,}")
            print(f"Rebuild duration        : {result.elapsed_ms:.1f} ms")
            print(f"Oracle totals SHA-256   : {result.totals_sha256}")
            print(f"Oracle aggregate SHA256 : {result.aggregate_sha256}")
            print("STATUS: PASS (all 7 projection hashes & 11 table counts verified)")

            metrics: dict[str, object] = {
                "total_events": ev_count,
                "event_mix": {
                    "segment_1_bulk_loyalty_earn": bench_cfg.bulk_loyalty_events,
                    "segment_2_pre_snapshot_mixed": bench_cfg.pre_snapshot_mixed_events,
                    "segment_3_tail_mixed": bench_cfg.tail_events,
                },
                "seed_seconds": round(seed_s, 3),
                "snapshot_seq": result.snapshot_used_seq,
                "snapshot_bytes": len(blob),
                "events_replayed": result.events_replayed,
                "rebuild_ms": round(result.elapsed_ms, 2),
                "totals_sha256": result.totals_sha256,
                "aggregate_sha256": result.aggregate_sha256,
                "projection_hashes": result.projection_hashes,
                "table_counts": table_counts,
                "status": "PASS",
            }
            if output_json is not None:
                output_json.parent.mkdir(parents=True, exist_ok=True)
                output_json.write_text(json.dumps(metrics, indent=2), encoding="utf-8")
            return metrics
    finally:
        async with await psycopg.AsyncConnection.connect(
            admin_database_url, autocommit=True
        ) as admin:
            await admin.execute(f"DROP DATABASE IF EXISTS {BENCH_DB_NAME} WITH (FORCE)")


def main() -> None:
    """CLI entrypoint for the 10M-event snapshot benchmark."""
    parser = argparse.ArgumentParser(description="Run 10M-event snapshot rebuild benchmark")
    parser.add_argument(
        "--database-url",
        default="postgresql://pos_ledger:pos_ledger_dev@127.0.0.1:5432/postgres",
    )
    parser.add_argument(
        "--output-json",
        type=Path,
        default=None,
        help="Optional path (e.g., harness/results/benchmark_10m.json) to write JSON metrics.",
    )
    args = parser.parse_args()
    if sys.platform == "win32":
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(run_10m_benchmark(args.database_url, output_json=args.output_json))
    else:
        asyncio.run(run_10m_benchmark(args.database_url, output_json=args.output_json))


if __name__ == "__main__":
    main()
