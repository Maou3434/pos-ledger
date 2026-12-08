"""Integration tests verifying PostgreSQL 16 ACID transactions, concurrency, and rebuilds."""

import asyncio
import os
import sys
from datetime import UTC, date, datetime
from uuid import uuid4

import pytest

from pos_ledger.config import LedgerConfig
from pos_ledger.db.pool import create_pool, init_schema
from pos_ledger.domain.models import EventType, InsufficientFundsError, LedgerEvent
from pos_ledger.repo.postgres_repo import PostgresLedgerRepository
from pos_ledger.repo.protocol import OnlineRedeemRequest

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

        totals, _ = await repo.list_totals(store_id=store_tag)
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
        card_state = await repo.get_gift_card(card_id)
        assert card_state.balance_minor == 1000

        # Act 3: snapshot + full rebuild SHA-256 parity
        _, sha_before = await repo.list_totals()
        await repo.create_snapshot()
        reb_snap = await repo.rebuild(use_snapshots=True)
        reb_full = await repo.rebuild(use_snapshots=False)
        assert reb_snap.totals_sha256 == sha_before
        assert reb_full.totals_sha256 == sha_before
    finally:
        await pool.close()
