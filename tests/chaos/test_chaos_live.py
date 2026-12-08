"""Live PostgreSQL 16 and Docker Compose chaos/fault-injection tests."""

from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
import sys
from datetime import UTC, date, datetime
from typing import Any
from uuid import uuid4

import httpx
import pytest
from psycopg import OperationalError

from pos_ledger.config import LedgerConfig
from pos_ledger.db.pool import create_pool, init_schema
from pos_ledger.domain.models import (
    EventConflictError,
    EventType,
    LedgerEvent,
    QuarantineReason,
)
from pos_ledger.repo.pg_ingest import ingest_batch_pg
from pos_ledger.repo.postgres_repo import PostgresLedgerRepository
from pos_ledger.repo.protocol import TotalsQuery

_LIVE_SKIP = pytest.mark.skipif(
    os.getenv("POS_LEDGER_RUN_LIVE_TESTS") != "1",
    reason="Set POS_LEDGER_RUN_LIVE_TESTS=1 with running Postgres/Docker for live chaos tests",
)


def _db_url() -> str:
    return os.getenv(
        "DATABASE_URL",
        "postgresql://pos_ledger:pos_ledger_dev@127.0.0.1:5432/pos_ledger",
    )


def _base_url() -> str:
    return os.getenv("BASE_URL", "http://127.0.0.1:8080")


def _admin_headers() -> dict[str, str]:
    token = os.getenv("ADMIN_API_TOKEN", "")
    return {"X-Admin-Token": token} if token else {}


def _run_pg_coro(coro_fn: Any) -> None:
    if sys.platform == "win32":
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(coro_fn())
    else:
        asyncio.run(coro_fn())


async def _live_pg_conflict_and_returns(
    repo: PostgresLedgerRepository, store_tag: str, bday: date, now: datetime
) -> None:
    shared_id = uuid4()
    ev_a = LedgerEvent(
        shared_id, EventType.SALE, store_tag, "T-1", now, bday, {"amount_minor": 1000}
    )
    ev_b = LedgerEvent(
        shared_id, EventType.SALE, f"{store_tag}-B", "T-2", now, bday, {"amount_minor": 3000}
    )

    async def try_ingest(ev: LedgerEvent) -> str:
        try:
            await repo.ingest_batch([ev])
            return "ok"
        except EventConflictError:
            return "conflict"

    assert sorted(await asyncio.gather(try_ingest(ev_a), try_ingest(ev_b))) == ["conflict", "ok"]

    sale_id = uuid4()
    await repo.ingest_batch(
        [LedgerEvent(sale_id, EventType.SALE, store_tag, "T-1", now, bday, {"amount_minor": 1000})]
    )

    async def try_return(idx: int) -> int:
        res = await repo.ingest_batch(
            [
                LedgerEvent(
                    uuid4(),
                    EventType.RETURN,
                    store_tag,
                    f"T-RET-{idx}",
                    now,
                    bday,
                    {"sale_id": str(sale_id), "amount_minor": 400},
                )
            ]
        )
        return res.quarantined

    q_counts = await asyncio.gather(*(try_return(i) for i in range(4)))
    assert sum(q_counts) == 2
    quarantined = await repo.list_quarantined_events(store_id=store_tag, limit=50)
    excess = [q for q in quarantined if q.reason_code == str(QuarantineReason.RETURN_EXCEEDS_SALE)]
    assert len(excess) == 2


async def _abrupt_kill_in_tx(pool: Any, kill_ev: LedgerEvent) -> None:
    async with pool.connection() as conn, conn.transaction():
        await ingest_batch_pg(conn, [kill_ev], LedgerConfig())
        await conn.close()
        raise OperationalError("simulated abrupt kill mid-tx")


async def _live_pg_day_close_rebuild_and_kill(
    pool: Any, repo: PostgresLedgerRepository, store_tag: str, bday: date, now: datetime
) -> None:
    race_store = f"{store_tag}-RACE"

    async def late_sale() -> None:
        await repo.ingest_batch(
            [
                LedgerEvent(
                    uuid4(), EventType.SALE, race_store, "T-LATE", now, bday, {"amount_minor": 800}
                )
            ]
        )

    await asyncio.gather(repo.close_day(race_store, bday), late_sale())
    totals = (await repo.list_totals(TotalsQuery(store_id=race_store))).totals
    assert sum(t.net_total_minor for t in totals) == 800

    # Rebuild during live ingestion
    async def active_sale(idx: int) -> None:
        await repo.ingest_batch(
            [
                LedgerEvent(
                    uuid4(),
                    EventType.SALE,
                    race_store,
                    f"T-REB-{idx}",
                    now,
                    bday,
                    {"amount_minor": 100},
                )
            ]
        )

    await asyncio.gather(*(active_sale(i) for i in range(6)), repo.rebuild(use_snapshots=False))
    totals_after = (await repo.list_totals(TotalsQuery(store_id=race_store))).totals
    assert sum(t.net_total_minor for t in totals_after) == 1400

    # Abrupt connection kill / rollback mid-transaction
    kill_store = f"{store_tag}-KILL"
    kill_ev = LedgerEvent(
        uuid4(), EventType.SALE, kill_store, "T-KILL", now, bday, {"amount_minor": 999}
    )
    with pytest.raises(OperationalError, match="abrupt kill"):
        await _abrupt_kill_in_tx(pool, kill_ev)

    kill_totals = (await repo.list_totals(TotalsQuery(store_id=kill_store))).totals
    assert kill_totals == []


@_LIVE_SKIP
@pytest.mark.integration
def test_live_postgres_chaos_suite() -> None:
    """Exercise concurrency races, rebuild safety, and mid-tx kill rollback on live PG16."""

    async def run() -> None:
        pool = create_pool(_db_url(), min_size=2, max_size=12)
        await pool.open()
        try:
            await init_schema(pool)
            repo = PostgresLedgerRepository(pool=pool, config=LedgerConfig())
            tag = f"CHAOS-PG-{uuid4().hex[:6]}"
            bday = date(2026, 12, 8)
            now = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
            await _live_pg_conflict_and_returns(repo, tag, bday, now)
            await _live_pg_day_close_rebuild_and_kill(pool, repo, tag, bday, now)
        finally:
            await pool.close()

    _run_pg_coro(run)


def _run_docker_api1(docker_bin: str, action: str) -> subprocess.CompletedProcess[str]:
    """Run a fixed Docker kill or start subcommand on pos-ledger-api-1."""
    args = (
        [docker_bin, "kill", "-s", "KILL", "pos-ledger-api-1"]
        if action == "kill"
        else [docker_bin, "start", "pos-ledger-api-1"]
    )
    return subprocess.run(  # noqa: S603 - fixed docker CLI subcommand on test container
        args,
        capture_output=True,
        text=True,
        check=False,
    )


async def _wait_for_api1_healthy(client: httpx.AsyncClient) -> None:
    """Poll /health through Nginx until restarted pos-ledger-api-1 reports healthy."""
    for _ in range(30):
        try:
            hr = await client.get("/health")
            if hr.status_code == 200:
                body = hr.json()
                if body.get("replica_id") == "api-1" and body.get("db") == "ok":
                    return
        except httpx.HTTPError:
            pass
        await asyncio.sleep(1.0)
    raise AssertionError("pos-ledger-api-1 did not recover healthy within 30s")


@_LIVE_SKIP
@pytest.mark.e2e
async def test_live_docker_kill_api1_during_ingest_retry_and_rebuild() -> None:
    """Kill api-1 with SIGKILL mid-traffic, retry batch against api-2, and verify rebuild."""
    docker_bin = shutil.which("docker")
    if docker_bin is None:
        pytest.skip("docker CLI not available")

    headers = _admin_headers()
    store_id = f"CHAOS-E2E-{uuid4().hex[:6]}"
    now_iso = datetime(2026, 12, 8, 15, 0, tzinfo=UTC).isoformat()
    batch = [
        {
            "event_id": str(uuid4()),
            "event_type": "sale",
            "store_id": store_id,
            "terminal_id": f"T-{i}",
            "occurred_at": now_iso,
            "business_day": "2026-12-08",
            "payload": {"amount_minor": 500 + i},
        }
        for i in range(10)
    ]
    expected_total = sum(500 + i for i in range(10))

    async with httpx.AsyncClient(base_url=_base_url(), timeout=20.0, trust_env=False) as client:
        # Act 1: submit batch concurrently with SIGKILL of pos-ledger-api-1
        async def submit_with_retry() -> httpx.Response:
            try:
                resp = await client.post("/events/batch", json={"events": batch})
                if resp.status_code == 200:
                    return resp
            except httpx.HTTPError:
                pass
            return await client.post("/events/batch", json={"events": batch})

        try:
            submit_task = asyncio.create_task(submit_with_retry())
            kill_res = await asyncio.to_thread(_run_docker_api1, docker_bin, "kill")
            assert kill_res.returncode == 0, kill_res.stderr
            first_ok = await submit_task
            assert first_ok.status_code == 200

            # Act 2: retry exact same batch after failover to api-2 -> idempotent duplicates
            retry_resp = await client.post("/events/batch", json={"events": batch})
            assert retry_resp.status_code == 200
            retry_body = retry_resp.json()
            assert retry_body["accepted"] == 0
            assert retry_body["duplicates"] == len(batch)

            # Act 3: verify store total and rebuild checksum parity
            store_totals = (await client.get(f"/stores/{store_id}/totals")).json()["totals"]
            assert len(store_totals) == 1
            assert store_totals[0]["net_total_minor"] == expected_total

            totals_before = (await client.get("/totals/checksum")).json()
            reb = await client.post(
                "/admin/rebuild", json={"use_snapshots": False}, headers=headers, timeout=120.0
            )
            assert reb.status_code == 200
            reb_body = reb.json()
            assert reb_body["totals_sha256"] == totals_before["totals_sha256"]
            assert reb_body["aggregate_sha256"]
        finally:
            start_res = await asyncio.to_thread(_run_docker_api1, docker_bin, "start")
            assert start_res.returncode == 0, start_res.stderr
            await _wait_for_api1_healthy(client)
