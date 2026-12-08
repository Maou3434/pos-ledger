"""Unit tests for PostgreSQL helper functions and 02:00 scheduler tick."""

from contextlib import asynccontextmanager
from datetime import UTC, date, datetime
from typing import Any
from uuid import uuid4

import httpx
import pytest
from harness.benchmark_10m import (
    BenchmarkConfig,
    build_bulk_loyalty_events,
    build_complete_snapshot_state,
    build_pre_snapshot_events,
    build_tail_events,
    seed_synthetic_events,
)

from pos_ledger.config import LedgerConfig, Settings
from pos_ledger.db.pool import load_schema_sql
from pos_ledger.domain.hashing import compute_projection_checksums
from pos_ledger.domain.models import EventType, LedgerEvent, LedgerState
from pos_ledger.domain.projector import apply_event
from pos_ledger.domain.snapshots import deserialize_ledger_state, serialize_ledger_state
from pos_ledger.repo.pg_locks import (
    LOCK_NS_CARD,
    LOCK_NS_LOYALTY,
    LOCK_NS_SALE,
    LOCK_NS_STORE,
    collect_sorted_lock_keys,
)
from pos_ledger.scheduler import due_close_cutoff_day, run_scheduler_tick


def test_collect_sorted_lock_keys_deduplicates_and_orders() -> None:
    # Arrange
    bday = date(2026, 12, 8)
    now = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
    sale_event_id = uuid4()
    ret_sale_id = uuid4()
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
            event_id=sale_event_id,
            event_type=EventType.SALE,
            store_id="S-1",
            terminal_id="T-2",
            occurred_at=now,
            business_day=bday,
            payload={"amount_minor": 100},
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.RETURN,
            store_id="S-1",
            terminal_id="T-2",
            occurred_at=now,
            business_day=bday,
            payload={"sale_id": str(ret_sale_id).upper(), "amount_minor": 50},
        ),
        LedgerEvent(
            event_id=uuid4(),
            event_type=EventType.VOID,
            store_id="S-1",
            terminal_id="T-2",
            occurred_at=now,
            business_day=bday,
            payload={"sale_id": "not-a-uuid"},
        ),
    ]

    # Act
    ns_list, keys = collect_sorted_lock_keys(events)

    # Assert
    expected_sale_keys = sorted([str(sale_event_id), str(ret_sale_id)])
    assert list(zip(ns_list, keys, strict=True)) == [
        (LOCK_NS_STORE, "S-1"),
        (LOCK_NS_STORE, "S-2"),
        (LOCK_NS_CARD, "GC-A"),
        (LOCK_NS_LOYALTY, "ACC-B"),
        (LOCK_NS_SALE, expected_sale_keys[0]),
        (LOCK_NS_SALE, expected_sale_keys[1]),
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


def test_due_close_cutoff_day_timezone_aware_and_rejects_naive() -> None:
    # Arrange: 2026-12-08 06:59 UTC == 01:59 EST (before 02:00 local close)
    before_ny = datetime(2026, 12, 8, 6, 59, tzinfo=UTC)
    after_ny = datetime(2026, 12, 8, 7, 1, tzinfo=UTC)

    # Act & Assert
    assert due_close_cutoff_day(before_ny, 2, "America/New_York") is None
    assert due_close_cutoff_day(after_ny, 2, "America/New_York") == date(2026, 12, 7)
    with pytest.raises(ValueError, match="timezone-aware"):
        due_close_cutoff_day(datetime(2026, 12, 8, 3, 0), 2, "UTC")


async def test_scheduler_tick_paginates_persists_checkpoint_and_sends_admin_token() -> None:
    # Arrange
    calls: list[tuple[str, str, str | None]] = []
    persisted_day: str | None = None
    page_1_rows = [
        {"store_id": f"S-{i:03d}", "business_day": "2026-12-07", "is_closed": True}
        for i in range(199)
    ] + [{"store_id": "S-200", "business_day": "2026-12-07", "is_closed": False}]
    page_2_rows = [
        {"store_id": "S-201", "business_day": "2026-12-07", "is_closed": False},
        {"store_id": "S-201", "business_day": "2026-12-08", "is_closed": False},
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal persisted_day
        calls.append((request.method, request.url.path, request.headers.get("X-Admin-Token")))
        if request.url.path == "/admin/scheduler-state":
            if request.method == "GET":
                return httpx.Response(
                    200, json={"job_name": "daily_close", "last_closed_day": persisted_day}
                )
            persisted_day = "2026-12-07"
            return httpx.Response(
                200, json={"job_name": "daily_close", "last_closed_day": persisted_day}
            )
        if request.url.path == "/totals":
            cursor = request.url.params.get("cursor")
            if cursor is None:
                return httpx.Response(200, json={"totals": page_1_rows, "next_cursor": "c-page-2"})
            return httpx.Response(200, json={"totals": page_2_rows, "next_cursor": None})
        return httpx.Response(200, json={"ok": True})

    token = f"sched-{uuid4()}"
    settings = Settings(
        scheduler_target_url="http://testserver",
        day_close_hour_local=2,
        admin_api_token=token,
    )
    closed_days: set[date] = set()
    now_before = datetime(2026, 12, 8, 1, 59, tzinfo=UTC)
    now_after = datetime(2026, 12, 8, 2, 5, tzinfo=UTC)

    # Act & Assert
    assert due_close_cutoff_day(now_before, 2) is None
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        assert await run_scheduler_tick(client, settings, now_before, closed_days) == 0
        closed_cnt = await run_scheduler_tick(client, settings, now_after, closed_days)
        assert closed_cnt == 2
        assert await run_scheduler_tick(client, settings, now_after, closed_days) == 0

        # Simulate container restart (empty in-memory closed_days); persisted checkpoint skips work
        restarted_closed_days: set[date] = set()
        assert await run_scheduler_tick(client, settings, now_after, restarted_closed_days) == 0
        assert date(2026, 12, 7) in restarted_closed_days

    assert calls == [
        ("GET", "/admin/scheduler-state", token),
        ("GET", "/totals", None),
        ("GET", "/totals", None),
        ("POST", "/days/close", token),
        ("POST", "/days/close", token),
        ("POST", "/admin/snapshot", token),
        ("PUT", "/admin/scheduler-state", token),
        ("GET", "/admin/scheduler-state", token),
    ]


async def test_benchmark_10m_seed_populates_non_null_payload_hash() -> None:
    # Arrange
    executed: list[tuple[str, tuple[Any, ...]]] = []

    class FakeConn:
        @asynccontextmanager
        async def transaction(self) -> Any:
            yield self

        async def execute(self, sql: str, params: tuple[Any, ...]) -> None:
            executed.append((sql, params))

    conn: Any = FakeConn()

    # Act
    elapsed = await seed_synthetic_events(conn, total_events=100)

    # Assert
    assert elapsed >= 0.0
    assert len(executed) == 1
    sql, params = executed[0]
    assert "payload_hash" in sql
    assert "sha256(" in sql
    assert params[-1] == 100


def test_benchmark_10m_complete_snapshot_matches_full_replay_all_7_projections() -> None:
    # Arrange
    bench_cfg = BenchmarkConfig(
        total_events=600,
        snapshot_at_seq=450,
        pre_snapshot_mixed_events=100,
        num_stores=10,
        num_loyalty_accounts=20,
    )
    ledger_cfg = LedgerConfig()
    bulk_events = build_bulk_loyalty_events(bench_cfg)
    pre_events, pending_orphan_sale, tombstone_sale = build_pre_snapshot_events(bench_cfg)
    tail_events = build_tail_events(bench_cfg, pending_orphan_sale, tombstone_sale)

    # Act 1: full replay from seq=0 across all 600 events
    full_state = LedgerState()
    for ev in bulk_events + pre_events + tail_events:
        apply_event(full_state, ev, ledger_cfg, dedup=False)
    full_checksums = compute_projection_checksums(full_state)

    # Act 2: complete synthetic v2 snapshot at seq=450 -> serialize/deserialize -> tail replay
    snap_state = build_complete_snapshot_state(bench_cfg, pre_events, ledger_cfg)
    blob, snap_totals_sha = serialize_ledger_state(snap_state)
    snap_checksums = compute_projection_checksums(snap_state)
    restored = deserialize_ledger_state(
        blob,
        expected_sha256=snap_totals_sha,
        expected_aggregate_sha256=snap_checksums.aggregate_sha256,
    )
    for ev in tail_events:
        apply_event(restored, ev, ledger_cfg, dedup=False)
    rebuilt_checksums = compute_projection_checksums(restored)

    # Assert: ALL 11 projection collections are non-empty and all 7 hashes + aggregate match
    assert len(bulk_events) == 350
    assert len(pre_events) == 100
    assert len(tail_events) == 150
    assert snap_state.store_totals
    assert snap_state.day_adjustments
    assert snap_state.sales_index
    assert snap_state.parked_returns
    assert snap_state.gift_cards
    assert snap_state.gift_card_leases
    assert snap_state.offline_usage
    assert snap_state.gift_card_overspends
    assert snap_state.loyalty_accounts
    assert snap_state.loyalty_negative_events
    assert snap_state.quarantined_events

    assert rebuilt_checksums == full_checksums
    assert restored.max_ingest_seq == bench_cfg.total_events
    assert restored.sales_index == full_state.sales_index
    assert restored.parked_returns == full_state.parked_returns
    assert restored.gift_cards == full_state.gift_cards
    assert restored.loyalty_accounts == full_state.loyalty_accounts
    assert restored.quarantined_events == full_state.quarantined_events
