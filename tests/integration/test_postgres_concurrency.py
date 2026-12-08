"""Integration tests verifying PostgreSQL 16 ACID transactions, concurrency, and rebuilds."""

import asyncio
import os
import sys
from datetime import UTC, date, datetime
from uuid import uuid4

import pytest

from pos_ledger.config import LedgerConfig
from pos_ledger.db.pool import create_pool, init_schema
from pos_ledger.domain.models import (
    EventConflictError,
    EventType,
    InsufficientFundsError,
    LedgerEvent,
    QuarantineReason,
)
from pos_ledger.repo.postgres_repo import PostgresLedgerRepository
from pos_ledger.repo.protocol import OnlineRedeemRequest, TotalsQuery

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.getenv("POS_LEDGER_RUN_LIVE_TESTS") != "1",
        reason="Set POS_LEDGER_RUN_LIVE_TESTS=1 with running Postgres 16 for integration tests",
    ),
]


def test_postgres_concurrent_ingest_online_gc_and_rebuild() -> None:
    """Run live Postgres concurrency checks using SelectorEventLoop on Windows."""
    if sys.platform == "win32":
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(_run_postgres_concurrency_suite())
    else:
        asyncio.run(_run_postgres_concurrency_suite())


async def _test_concurrent_event_id_conflict(
    repo: PostgresLedgerRepository, store_tag: str, bday: date, now: datetime
) -> None:
    """Verify concurrent differing payloads on the same event_id yield exactly 1 conflict."""
    shared_id = uuid4()
    ev_a = LedgerEvent(
        shared_id,
        EventType.SALE,
        store_tag,
        "T-1",
        now,
        bday,
        {"sale_id": str(shared_id), "amount_minor": 1000},
    )
    ev_b = LedgerEvent(
        shared_id,
        EventType.SALE,
        f"{store_tag}-ALT",
        "T-2",
        now,
        bday,
        {"sale_id": str(shared_id), "amount_minor": 2500},
    )

    async def submit(ev: LedgerEvent) -> str:
        try:
            await repo.ingest_batch([ev])
            return "ok"
        except EventConflictError:
            return "conflict"

    results = await asyncio.gather(submit(ev_a), submit(ev_b))
    assert sorted(results) == ["conflict", "ok"]


async def _test_concurrent_returns_on_same_sale(
    repo: PostgresLedgerRepository, store_tag: str, bday: date, now: datetime
) -> None:
    """Verify concurrent returns against one sale never exceed amount_minor."""
    sale_id = uuid4()
    await repo.ingest_batch(
        [
            LedgerEvent(
                sale_id,
                EventType.SALE,
                store_tag,
                "T-1",
                now,
                bday,
                {"sale_id": str(sale_id), "amount_minor": 1000},
            )
        ]
    )

    async def try_return(idx: int) -> int:
        res = await repo.ingest_batch(
            [
                LedgerEvent(
                    uuid4(),
                    EventType.RETURN,
                    store_tag,
                    f"T-{idx}",
                    now,
                    bday,
                    {"sale_id": str(sale_id), "amount_minor": 300},
                )
            ]
        )
        return res.quarantined

    q_counts = await asyncio.gather(*(try_return(i) for i in range(5)))
    assert sum(q_counts) == 2
    quarantined = await repo.list_quarantined_events(store_id=store_tag, limit=50)
    excess = [q for q in quarantined if q.reason_code == str(QuarantineReason.RETURN_EXCEEDS_SALE)]
    assert len(excess) == 2


async def _test_concurrent_day_close_and_rebuild_races(
    repo: PostgresLedgerRepository, store_tag: str, bday: date, now: datetime
) -> None:
    """Verify day-close vs late-ingest atomicity and rebuild vs active ingest preservation."""
    race_store = f"{store_tag}-RACE"

    async def late_sale() -> None:
        await repo.ingest_batch(
            [
                LedgerEvent(
                    uuid4(),
                    EventType.SALE,
                    race_store,
                    "T-LATE",
                    now,
                    bday,
                    {"amount_minor": 700},
                )
            ]
        )

    await asyncio.gather(repo.close_day(race_store, bday), late_sale())
    totals = (await repo.list_totals(TotalsQuery(store_id=race_store))).totals
    assert sum(t.net_total_minor for t in totals) == 700

    # Concurrent rebuild vs active batch ingest
    async def active_ingest(i: int) -> None:
        await repo.ingest_batch(
            [
                LedgerEvent(
                    uuid4(),
                    EventType.SALE,
                    race_store,
                    f"T-R-{i}",
                    now,
                    bday,
                    {"amount_minor": 100},
                )
            ]
        )

    await asyncio.gather(*(active_ingest(i) for i in range(5)), repo.rebuild(use_snapshots=False))
    totals_after = (await repo.list_totals(TotalsQuery(store_id=race_store))).totals
    assert sum(t.net_total_minor for t in totals_after) == 1200


async def _run_postgres_concurrency_suite() -> None:
    # Arrange
    db_url = os.getenv(
        "DATABASE_URL",
        "postgresql://pos_ledger:pos_ledger_dev@127.0.0.1:5432/pos_ledger",
    )
    pool = create_pool(db_url, min_size=2, max_size=12)
    await pool.open()
    try:
        await init_schema(pool)
        repo = PostgresLedgerRepository(pool=pool, config=LedgerConfig())
        store_tag = f"INT-{uuid4().hex[:6]}"
        bday = date(2026, 12, 8)
        now = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)

        # Act 1: concurrent overlapping batch ingests
        async def send_batch(n: int) -> None:
            events = [
                LedgerEvent(
                    event_id=uuid4(),
                    event_type=EventType.SALE,
                    store_id=store_tag,
                    terminal_id=f"T-{n}",
                    occurred_at=now,
                    business_day=bday,
                    payload={"sale_id": str(uuid4()), "amount_minor": 500},
                )
                for _ in range(10)
            ]
            await repo.ingest_batch(events)

        await asyncio.gather(*(send_batch(i) for i in range(6)))
        totals = (await repo.list_totals(TotalsQuery(store_id=store_tag))).totals
        assert len(totals) == 1
        assert totals[0].net_total_minor == 6 * 10 * 500

        # Act 2: concurrent online gift-card race (10x $20 on $30 card)
        card_id = f"GC-INT-{uuid4().hex[:6]}"
        await repo.issue_gift_card(card_id, 3000)

        async def try_redeem(i: int) -> bool:
            try:
                await repo.redeem_online(
                    OnlineRedeemRequest(uuid4(), card_id, store_tag, f"T-{i}", 2000)
                )
                return True
            except InsufficientFundsError:
                return False

        outcomes = await asyncio.gather(*(try_redeem(i) for i in range(10)))
        assert sum(1 for ok in outcomes if ok) == 1
        assert (await repo.get_gift_card(card_id)).balance_minor == 1000

        # Act 3: P0/P1 concurrency races
        await _test_concurrent_event_id_conflict(repo, store_tag, bday, now)
        await _test_concurrent_returns_on_same_sale(repo, store_tag, bday, now)
        await _test_concurrent_day_close_and_rebuild_races(repo, store_tag, bday, now)

        # Act 4: snapshot + full rebuild aggregate SHA-256 parity
        sha_before = await repo.get_totals_checksum()
        snap = await repo.create_snapshot()
        reb_snap = await repo.rebuild(use_snapshots=True)
        reb_full = await repo.rebuild(use_snapshots=False)
        assert reb_snap.totals_sha256 == sha_before
        assert reb_full.totals_sha256 == sha_before
        assert reb_snap.aggregate_sha256 == snap.aggregate_sha256
        assert reb_full.aggregate_sha256 == snap.aggregate_sha256
    finally:
        await pool.close()
