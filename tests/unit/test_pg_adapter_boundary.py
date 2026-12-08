"""Unit tests exercising PostgreSQL repository adapters at the psycopg I/O boundary."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, date, datetime
from typing import Any, cast
from uuid import uuid4

import pytest
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

from pos_ledger.config import LedgerConfig
from pos_ledger.db.pool import init_schema
from pos_ledger.domain.hashing import compute_event_payload_hash
from pos_ledger.domain.models import (
    EntityNotFoundError,
    EventConflictError,
    EventType,
    InsufficientFundsError,
    InvalidEventError,
    LeaseLimitExceededError,
    LedgerEvent,
    LedgerState,
    QuarantineReason,
    StoreDayTotal,
    deterministic_lease_id,
)
from pos_ledger.domain.snapshots import serialize_ledger_state
from pos_ledger.repo.pg_ingest import ingest_batch_pg
from pos_ledger.repo.pg_locks import (
    LOCK_NS_CARD,
    LOCK_NS_LOYALTY,
    LOCK_NS_REBUILD,
    LOCK_NS_SALE,
    LOCK_NS_STORE,
    collect_sorted_lock_keys,
)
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
from pos_ledger.repo.pg_queries import (
    fetch_adjustments,
    fetch_gift_card,
    fetch_loyalty_account,
    fetch_offline_policy,
    fetch_overspends,
    fetch_parked_returns,
    fetch_quarantined_events,
    fetch_totals,
    fetch_totals_checksum,
)
from pos_ledger.repo.pg_rebuild import create_snapshot_pg, rebuild_read_models_pg
from pos_ledger.repo.postgres_repo import PostgresLedgerRepository
from pos_ledger.repo.protocol import (
    OnlineRedeemRequest,
    QuarantineFilter,
    TotalsQuery,
    encode_totals_cursor,
)


class _FakeCursor:
    def __init__(self, rows: list[tuple[Any, ...]] | None = None) -> None:
        self._rows = rows or []
        self.itersize = 100
        self.copied: list[tuple[Any, ...]] = []

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    async def execute(self, _sql: str, _params: Any = None) -> "_FakeCursor":
        return self

    def __aiter__(self) -> "_FakeCursor":
        self._iter = iter(self._rows)
        return self

    async def __anext__(self) -> tuple[Any, ...]:
        try:
            return next(self._iter)
        except StopIteration as exc:
            raise StopAsyncIteration from exc

    @asynccontextmanager
    async def copy(self, _sql: str) -> AsyncIterator["_FakeCopy"]:
        copy_obj = _FakeCopy(self.copied)
        yield copy_obj


class _FakeCopy:
    def __init__(self, sink: list[tuple[Any, ...]]) -> None:
        self._sink = sink

    async def write_row(self, row: tuple[Any, ...]) -> None:
        self._sink.append(row)


class _FakeConnection:
    def __init__(self, responses: list[list[tuple[Any, ...]]] | None = None) -> None:
        self.calls: list[tuple[str, Any]] = []
        self._responses = list(responses or [])
        self.copied_rows: list[tuple[Any, ...]] = []
        self.copy_sqls: list[str] = []

    async def execute(self, sql: str, params: Any = None) -> _FakeCursor:
        self.calls.append((sql.strip(), params))
        rows = self._responses.pop(0) if self._responses else []
        return _FakeCursor(rows)

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        yield

    @asynccontextmanager
    async def cursor(self, name: str | None = None) -> AsyncIterator[_FakeCursor]:
        rows = self._responses.pop(0) if (name and self._responses) else []
        cur = _FakeCursor(rows)
        yield cur
        self.copied_rows.extend(cur.copied)


class _FakePool:
    def __init__(self, conn: _FakeConnection) -> None:
        self._conn = conn

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[_FakeConnection]:
        yield self._conn


async def test_init_schema_and_postgres_repo_queries() -> None:
    # Arrange
    bday = date(2026, 12, 8)
    now = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
    ev_id = uuid4()
    sale_id = uuid4()
    lease_id = deterministic_lease_id("GC-1", "S-1", 1)
    q_id = uuid4()
    conn = _FakeConnection(
        responses=[
            [],  # advisory lock for init_schema
            [],  # ddl
            [(1,)],  # health_check
            [
                ("S-1", bday, 1000, 0, 0, 0, 1000, False, None),
                ("S-1", date(2026, 12, 9), 500, 0, 0, 0, 500, False, None),
            ],  # fetch_totals (SQL filtered/paginated; limit+1 -> next_cursor)
            [
                ("S-1", bday, 1000, 0, 0, 0, 1000, False, None),
                ("S-1", date(2026, 12, 9), 500, 0, 0, 0, 500, False, None),
            ],  # get_totals_checksum
            [("S-1", bday, bday, ev_id, 450)],  # fetch_adjustments
            [(ev_id, sale_id, "S-1", bday, 300, False)],  # fetch_parked_returns
            [("GC-1", 3000, 1000, 2000, 2500, False, 0, 1)],  # fetch_gift_card
            [("GC-1", 3000, 1000, 2000, 2500, False, 0, 1)],  # fetch_offline_policy -> card
            [(1000, 200, lease_id, 1)],  # fetch_offline_policy -> lease
            [],  # fetch_offline_policy -> offline_usage
            [("GC-1", "S-2", ev_id, 500, now)],  # fetch_overspends
            [
                (
                    q_id,
                    ev_id,
                    "giftcard_redeem",
                    "S-2",
                    "GC-1",
                    "GC_EXCEEDS_FALLBACK_ALLOWANCE",
                    "exceeded",
                    500,
                    now,
                    False,
                )
            ],  # list_quarantined_events
            [("ACC-1", 500, 600, -100, True, False)],  # fetch_loyalty -> account
            [("ACC-1", "S-1", ev_id, -100, False, now)],  # fetch_loyalty -> negs
            [("day_close", bday, now)],  # get_scheduler_checkpoint
            [("day_close", bday, now)],  # upsert_scheduler_checkpoint
        ]
    )
    pool = cast(AsyncConnectionPool, _FakePool(conn))
    repo = PostgresLedgerRepository(pool=pool, config=LedgerConfig())

    # Act
    await init_schema(pool)
    healthy = await repo.health_check()
    totals_page = await repo.list_totals(TotalsQuery(store_id="S-1", limit=1, offset=0))
    sha_s1 = await repo.get_totals_checksum()
    adjs = await repo.list_adjustments("S-1", limit=10, offset=0)
    parked = await repo.list_parked_returns("S-1", limit=10, offset=0)
    card = await repo.get_gift_card("GC-1")
    pol = await repo.get_offline_policy("GC-1", "S-1")
    overspends = await repo.list_overspends(limit=10, offset=0)
    quarantined = await repo.list_quarantined_events(
        store_id="S-2",
        filters=QuarantineFilter(reason_code="GC_EXCEEDS_FALLBACK_ALLOWANCE", resolved=False),
    )
    acc, negs = await repo.get_loyalty_account("ACC-1")
    cp_get = await repo.get_scheduler_checkpoint("day_close")
    cp_put = await repo.upsert_scheduler_checkpoint("day_close", bday)

    # Assert
    assert healthy is True
    assert len(totals_page.totals) == 1
    assert totals_page.totals_sha256 is None
    assert totals_page.next_cursor == encode_totals_cursor("S-1", bday)
    assert len(sha_s1) == 64
    assert adjs[0].delta_minor == 450
    assert parked[0].amount_minor == 300
    assert card.fallback_epoch == 1
    assert pol.allowance_minor == 800
    assert pol.lease_id == lease_id
    assert pol.auth_epoch == 1
    assert overspends[0].overspend_minor == 500
    assert len(quarantined) == 1
    assert quarantined[0].reason_code == "GC_EXCEEDS_FALLBACK_ALLOWANCE"
    assert acc.balance == -100
    assert len(negs) == 1
    assert cp_get is not None
    assert cp_get.last_closed_day == bday
    assert cp_put.last_closed_day == bday


async def test_pg_queries_missing_entities_raise_not_found() -> None:
    # Arrange
    conn = cast(AsyncConnection[Any], _FakeConnection(responses=[[], []]))

    # Act & Assert
    with pytest.raises(EntityNotFoundError):
        await fetch_gift_card(conn, "MISSING")
    with pytest.raises(EntityNotFoundError):
        await fetch_loyalty_account(conn, "MISSING")


def test_pg_locks_collects_sale_namespace_and_ignores_malformed_sale_ids() -> None:
    # Arrange
    bday = date(2026, 12, 8)
    now = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
    sale_id = uuid4()
    sale_no_payload_id = LedgerEvent(
        uuid4(), EventType.SALE, "S-1", "T-1", now, bday, {"amount_minor": 100}
    )
    ret_upper = LedgerEvent(
        uuid4(),
        EventType.RETURN,
        "S-1",
        "T-1",
        now,
        bday,
        {"sale_id": str(sale_id).upper(), "amount_minor": 50},
    )
    ret_bad = LedgerEvent(
        uuid4(),
        EventType.RETURN,
        "S-1",
        "T-1",
        now,
        bday,
        {"sale_id": "not-a-uuid", "amount_minor": 50},
    )
    gc_ev = LedgerEvent(
        uuid4(), EventType.GIFTCARD_REDEEM, "S-2", "T-1", now, bday, {"card_id": "GC-1"}
    )
    loy_ev = LedgerEvent(
        uuid4(), EventType.LOYALTY_BURN, "S-2", "T-1", now, bday, {"account_id": "ACC-1"}
    )

    # Act
    ns_list, keys = collect_sorted_lock_keys(
        [sale_no_payload_id, ret_upper, ret_bad, gc_ev, loy_ev]
    )

    # Assert
    pairs = list(zip(ns_list, keys, strict=True))
    expected_sale_keys = sorted([str(sale_no_payload_id.event_id), str(sale_id)])
    assert pairs == [
        (LOCK_NS_STORE, "S-1"),
        (LOCK_NS_STORE, "S-2"),
        (LOCK_NS_CARD, "GC-1"),
        (LOCK_NS_LOYALTY, "ACC-1"),
        (LOCK_NS_SALE, expected_sale_keys[0]),
        (LOCK_NS_SALE, expected_sale_keys[1]),
    ]


async def test_pg_ingest_lock_ordering_and_payload_hash_conflicts() -> None:
    # Arrange
    bday = date(2026, 12, 8)
    now = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
    cfg = LedgerConfig()
    ev_id = uuid4()
    ev1 = LedgerEvent(
        ev_id, EventType.SALE, "S-1", "T-1", now, bday, {"sale_id": str(ev_id), "amount_minor": 100}
    )
    ev1_diff = LedgerEvent(
        ev_id, EventType.SALE, "S-1", "T-1", now, bday, {"sale_id": str(ev_id), "amount_minor": 999}
    )

    # Intra-batch conflict rolls back before insert
    raw_intra = _FakeConnection(responses=[[], []])
    with pytest.raises(EventConflictError):
        await ingest_batch_pg(cast(AsyncConnection[Any], raw_intra), [ev1, ev1_diff], cfg)
    assert raw_intra.calls[0][1] == (LOCK_NS_REBUILD, 1)
    assert "pg_advisory_xact_lock_shared" in raw_intra.calls[0][0]
    assert "WITH ordered_locks AS MATERIALIZED" in raw_intra.calls[1][0]
    assert "ORDER BY t.ns ASC, hashtext(t.k) ASC, t.k ASC" in raw_intra.calls[1][0]

    # Persistent conflict detected via SELECT event_id, payload_hash
    stored_hash = compute_event_payload_hash(ev1)
    raw_persist_conflict = _FakeConnection(
        responses=[
            [],  # shared rebuild lock
            [],  # materialized entity locks
            [],  # INSERT ON CONFLICT DO NOTHING returning empty
            [(ev_id, stored_hash)],  # SELECT event_id, payload_hash
        ]
    )
    with pytest.raises(EventConflictError):
        await ingest_batch_pg(cast(AsyncConnection[Any], raw_persist_conflict), [ev1_diff], cfg)
    assert any(
        "SELECT event_id, payload_hash FROM events" in s for s, _ in raw_persist_conflict.calls
    )

    # Identical retry returns duplicate cleanly
    raw_dup = _FakeConnection(
        responses=[
            [],  # shared rebuild lock
            [],  # materialized entity locks
            [],  # INSERT returning empty
            [(ev_id, stored_hash)],  # hash matches!
            [(7,)],  # _current_max_seq
        ]
    )
    dup_res = await ingest_batch_pg(cast(AsyncConnection[Any], raw_dup), [ev1], cfg)
    assert dup_res.accepted == 0
    assert dup_res.duplicates == 1
    assert dup_res.max_ingest_seq == 7


async def test_pg_ingest_empty_and_sale_return_void_projections() -> None:
    # Arrange
    bday = date(2026, 12, 8)
    now = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
    cfg = LedgerConfig()
    sale_id = uuid4()
    sale_ev = LedgerEvent(sale_id, EventType.SALE, "S-1", "T-1", now, bday, {"amount_minor": 1000})
    ret_ev = LedgerEvent(
        uuid4(),
        EventType.RETURN,
        "S-1",
        "T-1",
        now,
        bday,
        {"sale_id": str(sale_id), "amount_minor": 200},
    )
    excess_ret_ev = LedgerEvent(
        uuid4(),
        EventType.RETURN,
        "S-1",
        "T-1",
        now,
        bday,
        {"sale_id": str(sale_id), "amount_minor": 900},
    )
    void_ev = LedgerEvent(
        uuid4(), EventType.VOID, "S-1", "T-1", now, bday, {"sale_id": str(sale_id)}
    )
    close_ev = LedgerEvent(
        uuid4(), EventType.DAY_CLOSED, "S-1", "SCHED", now, bday, {}, ingest_seq=4
    )

    # Empty batch
    empty_conn = cast(AsyncConnection[Any], _FakeConnection(responses=[[(0,)]]))
    empty_res = await ingest_batch_pg(empty_conn, [], cfg)
    assert empty_res.accepted == 0
    assert empty_res.max_ingest_seq == 0

    # Sale + parked return + void + day closed + over-return quarantine
    raw_proj_conn = _FakeConnection(
        responses=[
            [],  # project_sale -> sales_index FOR UPDATE
            [],  # project_sale -> upsert sales_index
            [],  # _ensure_store_day -> insert
            [(False,)],  # _ensure_store_day -> is_closed FOR UPDATE
            [],  # update totals
            [(ret_ev.event_id, "S-1", bday, 200)],  # _drain_parked_returns -> fetch FOR UPDATE
            [],  # mark resolved
            [],  # _ensure_store_day -> insert
            [(True,)],  # _ensure_store_day -> is_closed (books adjustment!)
            [(date(2026, 12, 9),)],  # _find_next_open_day skips consecutive closed day!
            [],  # _ensure_store_day(2026-12-10)
            [(False,)],
            [],  # update eff_day adjustments
            [],  # insert day_adjustments
            [],  # update sales_index returned_minor
            [],  # project_return (unseen) -> sales_index FOR UPDATE
            [],  # insert parked_returns
            [(1000, True, False, 200)],  # project_return (excess 900 > 800 remaining) -> quarantine
            [],  # insert quarantined_events
            [("S-1", bday, 1000, True, False, 200)],  # project_void -> sale FOR UPDATE
            [],  # mark is_voided
            [],  # _drain_parked_returns -> empty
            [],  # _ensure_store_day
            [(False,)],  # is_closed
            [],  # update totals (voids unreturned 800)
            [],  # project_day_closed
        ]
    )
    proj_conn = cast(AsyncConnection[Any], raw_proj_conn)
    def_q = await project_sale(proj_conn, sale_ev)
    assert def_q == 0
    assert await project_return(proj_conn, ret_ev) == 0
    assert await project_return(proj_conn, excess_ret_ev) == 1
    assert await project_void(proj_conn, void_ev) == 0
    await project_day_closed(proj_conn, close_ev)
    assert any("FOR UPDATE" in sql for sql, _ in raw_proj_conn.calls)
    assert any("INSERT INTO day_adjustments" in sql for sql, _ in raw_proj_conn.calls)
    assert any("INSERT INTO quarantined_events" in sql for sql, _ in raw_proj_conn.calls)


async def test_pg_gift_card_quarantine_loyalty_and_rebuild() -> None:
    # Arrange
    bday = date(2026, 12, 8)
    now = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
    cfg = LedgerConfig()
    gc_bad_cfg = LedgerEvent(
        uuid4(),
        EventType.GIFTCARD_ISSUED,
        "HQ",
        "ADM",
        now,
        bday,
        {"card_id": "GC-1", "balance_minor": 100, "max_offline_overspend_minor": True},
    )
    gc_issue = LedgerEvent(
        uuid4(),
        EventType.GIFTCARD_ISSUED,
        "HQ",
        "ADM",
        now,
        bday,
        {"card_id": "GC-1", "balance_minor": 3000},
    )
    gc_lease = LedgerEvent(
        uuid4(),
        EventType.GIFTCARD_LEASE_GRANTED,
        "S-1",
        "ADM",
        now,
        bday,
        {"card_id": "GC-1", "leased_minor": 1000},
    )
    gc_unknown_off = LedgerEvent(
        uuid4(),
        EventType.GIFTCARD_REDEEM,
        "S-2",
        "T-1",
        now,
        bday,
        {"card_id": "MISSING", "amount_minor": 100, "mode": "offline"},
    )
    gc_unleased_over_cap = LedgerEvent(
        uuid4(),
        EventType.GIFTCARD_REDEEM,
        "S-2",
        "T-1",
        now,
        bday,
        {"card_id": "GC-1", "amount_minor": 600, "mode": "offline", "auth_epoch": 0},
    )
    gc_unleased_ok = LedgerEvent(
        uuid4(),
        EventType.GIFTCARD_REDEEM,
        "S-2",
        "T-1",
        now,
        bday,
        {"card_id": "GC-1", "amount_minor": 300, "mode": "offline", "auth_epoch": 0},
    )
    gc_missing_lease_id = LedgerEvent(
        uuid4(),
        EventType.GIFTCARD_REDEEM,
        "S-1",
        "T-1",
        now,
        bday,
        {"card_id": "GC-1", "amount_minor": 100, "mode": "offline"},
    )
    gc_missing_epoch = LedgerEvent(
        uuid4(),
        EventType.GIFTCARD_REDEEM,
        "S-2",
        "T-1",
        now,
        bday,
        {"card_id": "GC-1", "amount_minor": 100, "mode": "offline"},
    )
    loy_online_fail = LedgerEvent(
        uuid4(),
        EventType.LOYALTY_BURN,
        "S-1",
        "T-1",
        now,
        bday,
        {"account_id": "A-1", "points": 100, "mode": "online"},
    )
    loy_burn = LedgerEvent(
        uuid4(),
        EventType.LOYALTY_BURN,
        "S-1",
        "T-1",
        now,
        bday,
        {"account_id": "A-1", "points": 600},
    )

    raw_conn = _FakeConnection(
        responses=[
            [],  # project_giftcard_issued
            [(3000, 0)],  # project_giftcard_lease -> select
            [],  # update leased_total
            [],  # upsert gift_card_leases
            [(3000, 2500)],  # project_giftcard_lease fail -> select
            [],  # gc_unknown_off -> select gift_cards empty
            [],  # gc_unknown_off -> insert quarantined_events
            [(3000, 1000, 2000, 2500, 0)],  # gc_unleased_over_cap -> card
            [],  # lease empty
            [(0,)],  # usage 0 -> remaining 400 -> 600 > 400 -> quarantine
            [],  # insert quarantined_events
            [(200, 0, 2000, 2500, 0)],  # gc_unleased_ok -> card
            [],  # lease empty
            [(0,)],  # usage 0 -> remaining 400 -> 300 <= 400 ok
            [],  # upsert gift_card_offline_usage
            [],  # update gift_cards (balance -100, overspend)
            [],  # insert gift_card_overspends
            [(200, 0, 2000, 2500, 0)],  # gc_missing_lease_id -> card
            [(1000, 0, deterministic_lease_id("GC-1", "S-1", 1), 1)],  # lease present
            [],  # insert quarantined_events (missing lease_id)
            [(200, 0, 2000, 2500, 0)],  # gc_missing_epoch -> card
            [],  # lease empty
            [],  # insert quarantined_events (missing auth_epoch)
            [(50, True)],  # loy_online_fail -> burn_frozen=True
            [(-600,)],  # project_loyalty -> upsert returning -600
            [(True,)],  # update burn_frozen + fraud_flagged RETURNING fraud_flagged
            [],  # insert loyalty_negative_events
        ]
    )
    conn = cast(AsyncConnection[Any], raw_conn)

    # Act & Assert
    with pytest.raises(InvalidEventError):
        await project_giftcard_issued(conn, gc_bad_cfg, cfg)
    await project_giftcard_issued(conn, gc_issue, cfg)
    await project_giftcard_lease(conn, gc_lease)
    with pytest.raises(LeaseLimitExceededError):
        await project_giftcard_lease(conn, gc_lease)
    assert await project_giftcard_redeem(conn, gc_unknown_off, cfg) == 1
    assert await project_giftcard_redeem(conn, gc_unleased_over_cap, cfg) == 1
    assert await project_giftcard_redeem(conn, gc_unleased_ok, cfg) == 0
    assert await project_giftcard_redeem(conn, gc_missing_lease_id, cfg) == 1
    assert await project_giftcard_redeem(conn, gc_missing_epoch, cfg) == 1
    with pytest.raises(InsufficientFundsError):
        await project_loyalty(conn, loy_online_fail, cfg)
    await project_loyalty(conn, loy_burn, cfg)
    assert any("gift_card_offline_usage" in s for s, _ in raw_conn.calls)
    assert any(
        QuarantineReason.GC_UNKNOWN_CARD in str(p) for _, p in raw_conn.calls if p is not None
    )
    assert any("RETURNING fraud_flagged" in s for s, _ in raw_conn.calls)

    # Snapshot + Rebuild (11 tables, excluding scheduler_checkpoints, returning ProjectionChecksums)
    state = LedgerState(max_ingest_seq=1)
    state.store_totals[("S-1", bday)] = StoreDayTotal("S-1", bday, 500, 0, 0, 0, 500, False, None)
    blob, sha = serialize_ledger_state(state)

    raw_snap_conn = _FakeConnection(
        responses=[
            [],  # exclusive rebuild lock
            [(1,)],  # max seq
            [("S-1", bday, 500, 0, 0, 0, 500, False, None)],  # store_totals
            [],  # adjustments
            [],  # sales
            [],  # parked
            [],  # cards
            [],  # leases
            [],  # offline_usage
            [],  # overspends
            [],  # loyalty
            [],  # loyalty negs
            [],  # quarantined_events
            [],  # insert snapshot
        ]
    )
    snap_res = await create_snapshot_pg(cast(AsyncConnection[Any], raw_snap_conn))
    assert snap_res.snapshot_seq == 1
    assert snap_res.totals_sha256 == sha
    assert len(snap_res.aggregate_sha256) == 64
    assert "quarantine_sha256" in snap_res.projection_hashes
    assert raw_snap_conn.calls[0][1] == (LOCK_NS_REBUILD, 1)

    tail_ev_id = uuid4()
    tail_ev = LedgerEvent(
        tail_ev_id, EventType.SALE, "S-1", "T-1", now, bday, {"amount_minor": 200}, ingest_seq=2
    )
    tail_hash = compute_event_payload_hash(tail_ev)
    raw_rebuild_conn = _FakeConnection(
        responses=[
            [],  # exclusive rebuild lock
            [(0, "badsha", b"corrupt"), (1, sha, blob)],  # first corrupt, second valid!
            [
                (2, tail_ev_id, "sale", "S-1", "T-1", now, bday, {"amount_minor": 200}, tail_hash)
            ],  # stream cursor
            [],  # truncate 11 tables
        ]
    )
    reb = await rebuild_read_models_pg(
        cast(AsyncConnection[Any], raw_rebuild_conn), cfg, use_snapshots=True
    )
    assert reb.snapshot_used_seq == 1
    assert reb.events_replayed == 1
    assert reb.target_seq == 2
    assert len(reb.aggregate_sha256) == 64
    assert len(reb.projection_hashes) == 8
    truncate_sql = next(s for s, _ in raw_rebuild_conn.calls if "TRUNCATE TABLE" in s)
    assert "quarantined_events" in truncate_sql
    assert "gift_card_offline_usage" in truncate_sql
    assert "scheduler_checkpoints" not in truncate_sql


async def test_postgres_repo_delegation_deterministic_close_and_idempotent_redeem(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Arrange
    bday = date(2026, 12, 8)
    ev_id = uuid4()
    monkeypatch.setattr("pos_ledger.repo.postgres_repo.uuid4", lambda: ev_id)
    redeem_id = uuid4()
    req = OnlineRedeemRequest(redeem_id, "GC-9", "S-1", "T-1", 500)
    ev_redeem = LedgerEvent(
        event_id=redeem_id,
        event_type=EventType.GIFTCARD_REDEEM,
        store_id="S-1",
        terminal_id="T-1",
        occurred_at=datetime(2026, 12, 8, 12, 0, tzinfo=UTC),
        business_day=bday,
        payload={"card_id": "GC-9", "amount_minor": 500, "mode": "online"},
        include_timestamps_in_hash=False,
    )
    redeem_hash = compute_event_payload_hash(ev_redeem)

    conn = _FakeConnection(
        responses=[
            [],  # issue_gift_card -> shared rebuild lock
            [],  # issue_gift_card -> materialized entity locks
            [(ev_id, 1)],  # issue_gift_card -> insert returning
            [],  # project_giftcard_issued
            [("GC-9", 1000, 0, 2000, 2500, False, 0, 0)],  # get_gift_card
            [],  # redeem_online (1st) -> shared rebuild lock
            [],  # redeem_online (1st) -> materialized entity locks
            [(redeem_id, 2)],  # redeem_online (1st) -> insert returning
            [(1000, 0, 2000, 2500, 0)],  # project_giftcard_redeem -> select for update
            [],  # project_giftcard_redeem -> update balance
            [("GC-9", 500, 0, 2000, 2500, False, 0, 0)],  # get_gift_card after redeem
            [],  # redeem_online (2nd idempotent retry) -> shared lock
            [],  # redeem_online (2nd) -> materialized entity locks
            [],  # redeem_online (2nd) -> insert returning empty
            [(redeem_id, redeem_hash)],  # hash matches even across time ticks!
            [(2,)],  # _current_max_seq
            [("GC-9", 500, 0, 2000, 2500, False, 0, 0)],  # get_gift_card after retry
            [],  # close_day -> shared rebuild lock
            [],  # close_day -> materialized entity locks
            [],  # close_day -> insert returning empty (duplicate)
            [],  # close_day -> SELECT event_id, payload_hash (empty / matching)
            [(2,)],  # _current_max_seq
        ]
    )
    pool = cast(AsyncConnectionPool, _FakePool(conn))
    repo = PostgresLedgerRepository(
        pool=pool, config=LedgerConfig(store_timezone="America/New_York")
    )

    # Act
    card = await repo.issue_gift_card("GC-9", 1000)
    updated = await repo.redeem_online(req)
    retried = await repo.redeem_online(req)
    newly_closed = await repo.close_day("S-1", bday)

    # Assert
    assert card.card_id == "GC-9"
    assert updated.balance_minor == 500
    assert retried.balance_minor == 500
    assert newly_closed is False
    # Verify deterministic close_day timestamp for America/New_York 02:00 on Dec 9 (07:00 UTC)
    close_insert_call = next(
        p for s, p in conn.calls if "INSERT INTO events" in s and str(p[1][0]) == "day_closed"
    )
    assert close_insert_call[4][0] == datetime(2026, 12, 9, 7, 0, tzinfo=UTC)
    assert callable(fetch_totals)
    assert callable(fetch_totals_checksum)
    assert callable(fetch_adjustments)
    assert callable(fetch_parked_returns)
    assert callable(fetch_offline_policy)
    assert callable(fetch_overspends)
    assert callable(fetch_quarantined_events)

    # SQL-pushed WHERE, cursor, LIMIT/OFFSET, and checksum decoupling checks
    raw_sql_conn = _FakeConnection(
        responses=[
            [
                ("S-1", bday, 100, 0, 0, 0, 100, False, None),
                ("S-2", bday, 200, 0, 0, 0, 200, False, None),
            ],
            [("S-2", bday, 200, 0, 0, 0, 200, False, None)],
            [("S-1", bday, 100, 0, 0, 0, 100, False, None)],
        ]
    )
    sql_conn = cast(AsyncConnection[Any], raw_sql_conn)
    p1 = await fetch_totals(sql_conn, TotalsQuery(store_id="S-1", limit=1, offset=0))
    assert p1.totals_sha256 is None
    assert p1.next_cursor == encode_totals_cursor("S-1", bday)
    assert len(raw_sql_conn.calls) == 1  # no extra checksum query when include_checksum=False

    p2 = await fetch_totals(
        sql_conn, TotalsQuery(limit=1, cursor=p1.next_cursor, include_checksum=True)
    )
    assert p2.next_cursor is None
    assert len(p2.totals) == 1
    assert p2.totals_sha256 is not None
    assert len(p2.totals_sha256) == 64
    assert "WHERE (%s::text IS NULL OR store_id = %s)" in raw_sql_conn.calls[0][0]
    assert "LIMIT %s OFFSET %s" in raw_sql_conn.calls[0][0]
    assert "(store_id, business_day) >" in raw_sql_conn.calls[1][0]
    assert raw_sql_conn.calls[1][1][5] == 2  # limit + 1
    assert raw_sql_conn.calls[1][1][6] == 0  # offset ignored when cursor supplied

    with pytest.raises(InvalidEventError, match="Cannot combine cursor and offset"):
        await fetch_totals(sql_conn, TotalsQuery(offset=1, cursor=p1.next_cursor))
