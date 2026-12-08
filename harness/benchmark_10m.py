"""Level-3 benchmark proving fast snapshot-accelerated rebuild at 10,000,000 events."""

import argparse
import asyncio
import json
import sys
import time
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlparse, urlunparse

import psycopg

from pos_ledger.config import LedgerConfig
from pos_ledger.db.pool import load_schema_sql
from pos_ledger.domain.hashing import compute_totals_sha256
from pos_ledger.domain.models import LedgerState, StoreDayTotal
from pos_ledger.domain.snapshots import SNAPSHOT_SCHEMA_VERSION, serialize_ledger_state
from pos_ledger.repo.pg_rebuild import rebuild_read_models_pg

BENCH_DB_NAME = "pos_ledger_bench_10m"
TOTAL_EVENTS = 10_000_000
SNAPSHOT_AT_SEQ = 9_950_000
NUM_STORES = 300
AMOUNT_PER_EVENT = 100


def _replace_db_name(admin_url: str, db_name: str) -> str:
    parsed = urlparse(admin_url)
    return urlunparse(parsed._replace(path=f"/{db_name}"))


async def seed_synthetic_events(
    conn: psycopg.AsyncConnection[Any],
    total_events: int = TOTAL_EVENTS,
) -> float:
    """Bulk-insert synthetic sale events into events and return elapsed seconds."""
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
                'sale',
                'S-' || lpad((((g - 1) %% 300) + 1)::text, 3, '0'),
                'T-' || lpad((((g - 1) %% 2400) + 1)::text, 4, '0'),
                %s,
                %s,
                jsonb_build_object('sale_id', md5(g::text)::uuid::text, 'amount_minor', %s),
                encode(sha256(convert_to(g::text, 'UTF8')), 'hex')
            FROM generate_series(1, %s) AS g
            """,
            (
                datetime(2026, 12, 7, 12, 0, tzinfo=UTC),
                date(2026, 12, 7),
                AMOUNT_PER_EVENT,
                total_events,
            ),
        )
    return time.perf_counter() - t_seed_start


async def run_10m_benchmark(
    admin_database_url: str,
    output_json: Path | None = None,
) -> dict[str, object]:
    """Seed 10M events in an isolated temp DB and benchmark snapshot-accelerated rebuild."""
    bench_url = _replace_db_name(admin_database_url, BENCH_DB_NAME)

    async with await psycopg.AsyncConnection.connect(admin_database_url, autocommit=True) as admin:
        await admin.execute(f"DROP DATABASE IF EXISTS {BENCH_DB_NAME} WITH (FORCE)")
        await admin.execute(f"CREATE DATABASE {BENCH_DB_NAME}")

    try:
        async with await psycopg.AsyncConnection.connect(bench_url) as conn:
            async with conn.transaction():
                await conn.execute(load_schema_sql())

            seed_s = await seed_synthetic_events(conn, total_events=TOTAL_EVENTS)

            # Build exact snapshot at seq = 9,950,000
            bday = date(2026, 12, 7)
            snap_state = LedgerState(max_ingest_seq=SNAPSHOT_AT_SEQ)
            base_per_store = SNAPSHOT_AT_SEQ // NUM_STORES
            rem = SNAPSHOT_AT_SEQ % NUM_STORES
            for i in range(1, NUM_STORES + 1):
                cnt = base_per_store + (1 if i <= rem else 0)
                gross = cnt * AMOUNT_PER_EVENT
                sid = f"S-{i:03d}"
                snap_state.store_totals[(sid, bday)] = StoreDayTotal(
                    store_id=sid,
                    business_day=bday,
                    gross_sales_minor=gross,
                    net_total_minor=gross,
                )
            blob, _ = serialize_ledger_state(snap_state)

            # Compute exact oracle SHA-256 at 10,000,000 events
            expected_totals: list[StoreDayTotal] = []
            full_base = TOTAL_EVENTS // NUM_STORES
            full_rem = TOTAL_EVENTS % NUM_STORES
            for i in range(1, NUM_STORES + 1):
                cnt = full_base + (1 if i <= full_rem else 0)
                gross = cnt * AMOUNT_PER_EVENT
                expected_totals.append(
                    StoreDayTotal(
                        f"S-{i:03d}", bday, gross_sales_minor=gross, net_total_minor=gross
                    )
                )
            oracle_sha = compute_totals_sha256(expected_totals)

            async with conn.transaction():
                await conn.execute(
                    """
                    INSERT INTO projection_snapshots
                        (snapshot_seq, schema_version, totals_sha256, state_blob)
                    VALUES (%s, %s, %s, %s)
                    """,
                    (
                        SNAPSHOT_AT_SEQ,
                        SNAPSHOT_SCHEMA_VERSION,
                        compute_totals_sha256(snap_state.store_totals.values()),
                        blob,
                    ),
                )
                result = await rebuild_read_models_pg(conn, LedgerConfig(), use_snapshots=True)

            cur = await conn.execute("SELECT COUNT(*) FROM events")
            row = await cur.fetchone()
            ev_count = int(row[0]) if row else 0

            assert ev_count == TOTAL_EVENTS
            assert result.snapshot_used_seq == SNAPSHOT_AT_SEQ
            assert result.events_replayed == TOTAL_EVENTS - SNAPSHOT_AT_SEQ
            assert result.target_seq == TOTAL_EVENTS
            assert result.totals_sha256 == oracle_sha

            print("=== 10M-EVENT SNAPSHOT REBUILD BENCHMARK ===")
            print(f"Events seeded        : {ev_count:,} ({seed_s:.2f}s)")
            print(f"Snapshot seq         : {result.snapshot_used_seq:,} ({len(blob):,} bytes)")
            print(f"Tail events replayed : {result.events_replayed:,}")
            print(f"Rebuild duration     : {result.elapsed_ms:.1f} ms")
            print(f"Oracle SHA-256 match : {result.totals_sha256}")
            print("STATUS: PASS")

            metrics: dict[str, object] = {
                "total_events": ev_count,
                "seed_seconds": round(seed_s, 3),
                "snapshot_seq": result.snapshot_used_seq,
                "snapshot_bytes": len(blob),
                "events_replayed": result.events_replayed,
                "rebuild_ms": round(result.elapsed_ms, 2),
                "totals_sha256": result.totals_sha256,
                "aggregate_sha256": result.aggregate_sha256,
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
