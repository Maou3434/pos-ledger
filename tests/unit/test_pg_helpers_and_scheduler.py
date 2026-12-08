"""Unit tests for PostgreSQL helper functions and 02:00 scheduler tick."""

from datetime import UTC, date, datetime
from uuid import uuid4

import httpx

from pos_ledger.config import Settings
from pos_ledger.db.pool import load_schema_sql
from pos_ledger.domain.models import EventType, LedgerEvent
from pos_ledger.repo.pg_locks import (
    LOCK_NS_CARD,
    LOCK_NS_LOYALTY,
    LOCK_NS_STORE,
    collect_sorted_lock_keys,
)
from pos_ledger.scheduler import due_close_cutoff_day, run_scheduler_tick


def test_collect_sorted_lock_keys_deduplicates_and_orders() -> None:
    # Arrange
    bday = date(2026, 12, 8)
    now = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
    events = [
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.LOYALTY_EARN,
            store_id="S-2",
            terminal_id="T-1",
            occurred_at=now,
            business_day=bday,
            payload={"account_id": "ACC-B", "points": 10},
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.GIFTCARD_REDEEM,
            store_id="S-1",
            terminal_id="T-1",
            occurred_at=now,
            business_day=bday,
            payload={"card_id": "GC-A", "amount_minor": 100},
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.SALE,
            store_id="S-1",
            terminal_id="T-2",
            occurred_at=now,
            business_day=bday,
            payload={"amount_minor": 100},
        ),
    ]

    # Act
    ns_list, keys = collect_sorted_lock_keys(events)

    # Assert
    assert list(zip(ns_list, keys, strict=True)) == [
        (LOCK_NS_STORE, "S-1"),
        (LOCK_NS_STORE, "S-2"),
        (LOCK_NS_CARD, "GC-A"),
        (LOCK_NS_LOYALTY, "ACC-B"),
    ]


def test_load_schema_sql_contains_core_tables() -> None:
    # Act
    ddl = load_schema_sql()

    # Assert
    for table in (
        "events",
        "store_daily_totals",
        "gift_cards",
        "loyalty_accounts",
        "projection_snapshots",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {table}" in ddl


async def test_scheduler_tick_closes_open_days_after_2am_cutoff() -> None:
    # Arrange
    calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path))
        if request.url.path == "/totals":
            return httpx.Response(
                200,
                json={
                    "totals": [
                        {"store_id": "S-1", "business_day": "2026-12-07", "is_closed": False},
                        {"store_id": "S-2", "business_day": "2026-12-07", "is_closed": True},
                        {"store_id": "S-1", "business_day": "2026-12-08", "is_closed": False},
                    ],
                    "totals_sha256": "abc",
                },
            )
        return httpx.Response(200, json={"ok": True})

    settings = Settings(scheduler_target_url="http://testserver", day_close_hour_local=2)
    closed_days: set[date] = set()
    now_before = datetime(2026, 12, 8, 1, 59, tzinfo=UTC)
    now_after = datetime(2026, 12, 8, 2, 5, tzinfo=UTC)

    # Act & Assert
    assert due_close_cutoff_day(now_before, 2) is None
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        assert await run_scheduler_tick(client, settings, now_before, closed_days) == 0
        closed_cnt = await run_scheduler_tick(client, settings, now_after, closed_days)
        assert closed_cnt == 1
        assert await run_scheduler_tick(client, settings, now_after, closed_days) == 0

    assert calls == [
        ("GET", "/totals"),
        ("POST", "/days/close"),
        ("POST", "/admin/snapshot"),
    ]
