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
from pos_ledger.domain.models import (
    EntityNotFoundError,
    EventType,
    InsufficientFundsError,
    LeaseLimitExceededError,
    LedgerEvent,
    LedgerState,
    StoreDayTotal,
)
from pos_ledger.domain.snapshots import serialize_ledger_state
from pos_ledger.repo.pg_ingest import ingest_batch_pg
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
    fetch_totals,
)
from pos_ledger.repo.pg_rebuild import create_snapshot_pg, rebuild_read_models_pg
from pos_ledger.repo.postgres_repo import PostgresLedgerRepository
from pos_ledger.repo.protocol import OnlineRedeemRequest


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
    conn = _FakeConnection(
        responses=[
            [],  # advisory lock for init_schema
            [],  # ddl
            [(1,)],  # health_check
            [("S-1", bday, 1000, 0, 0, 0, 1000, False, None)],  # fetch_totals
            [("S-1", bday, bday, ev_id, 450)],  # fetch_adjustments
            [(ev_id, sale_id, "S-1", bday, 300, False)],  # fetch_parked_returns
            [("GC-1", 3000, 1000, 2000, 2500, False, 0)],  # fetch_gift_card
            [("GC-1", 3000, 1000, 2000, 2500, False, 0)],  # fetch_offline_policy -> card
            [(1000, 200)],  # fetch_offline_policy -> lease
            [("GC-1", "S-2", ev_id, 500, now)],  # fetch_overspends
            [("ACC-1", 500, 600, -100, True, False)],  # fetch_loyalty -> account
            [("ACC-1", "S-1", ev_id, -100, False, now)],  # fetch_loyalty -> negs
        ]
    )
    pool = cast(AsyncConnectionPool, _FakePool(conn))
    repo = PostgresLedgerRepository(pool=pool, config=LedgerConfig())

    # Act
    await init_schema(pool)
    healthy = await repo.health_check()
    totals, sha = await repo.list_totals("S-1")
    adjs = await repo.list_adjustments("S-1")
    parked = await repo.list_parked_returns("S-1")
    card = await repo.get_gift_card("GC-1")
    pol = await repo.get_offline_policy("GC-1", "S-1")
    overspends = await repo.list_overspends()
    acc, negs = await repo.get_loyalty_account("ACC-1")

    # Assert
    assert healthy is True
    assert len(totals) == 1
    assert len(sha) == 64
    assert adjs[0].delta_minor == 450
    assert parked[0].amount_minor == 300
    assert card.balance_minor == 3000
    assert pol.allowance_minor == 800
    assert overspends[0].overspend_minor == 500
    assert acc.balance == -100
    assert len(negs) == 1


async def test_pg_queries_missing_entities_raise_not_found() -> None:
    # Arrange
    conn = cast(AsyncConnection[Any], _FakeConnection(responses=[[], []]))

    # Act & Assert
    with pytest.raises(EntityNotFoundError):
        await fetch_gift_card(conn, "MISSING")
    with pytest.raises(EntityNotFoundError):
        await fetch_loyalty_account(conn, "MISSING")


async def test_pg_ingest_empty_and_batch_and_projections() -> None:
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

    # Sale + parked return + void + day closed projections directly
    raw_proj_conn = _FakeConnection(
        responses=[
            [],  # project_sale -> sales_index lookup
            [],  # project_sale -> upsert sales_index
            [],  # _ensure_store_day -> insert
            [(False,)],  # _ensure_store_day -> is_closed
            [],  # update totals
            [(ret_ev.event_id, "S-1", bday, 200)],  # _drain_parked_returns -> fetch
            [],  # mark resolved
            [],  # _ensure_store_day -> insert
            [(True,)],  # _ensure_store_day -> is_closed (books adjustment!)
            [],  # _find_next_open_day
            [],  # _ensure_store_day(eff_day)
            [(False,)],
            [],  # update eff_day adjustments
            [],  # insert day_adjustments
            [],  # update sales_index returned_minor
            [],  # project_return -> unseen sale parks
            [],  # insert parked_returns
            [("S-1", bday, 1000, True, False, 200)],  # project_void -> sale row
            [],  # mark is_voided
            [],  # _ensure_store_day
            [(False,)],  # is_closed
            [],  # update totals
            [],  # project_day_closed
        ]
    )
    proj_conn = cast(AsyncConnection[Any], raw_proj_conn)
    await project_sale(proj_conn, sale_ev)
    await project_return(proj_conn, ret_ev)
    await project_void(proj_conn, void_ev)
    await project_day_closed(proj_conn, close_ev)
    assert any("INSERT INTO day_adjustments" in sql for sql, _ in raw_proj_conn.calls)


async def test_pg_gift_card_and_loyalty_projections_and_rebuild() -> None:
    # Arrange
    bday = date(2026, 12, 8)
    now = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
    cfg = LedgerConfig()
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
    gc_online_fail = LedgerEvent(
        uuid4(),
        EventType.GIFTCARD_REDEEM,
        "S-2",
        "T-1",
        now,
        bday,
        {"card_id": "GC-1", "amount_minor": 2500, "mode": "online"},
    )
    gc_offline_over = LedgerEvent(
        uuid4(),
        EventType.GIFTCARD_REDEEM,
        "S-1",
        "T-1",
        now,
        bday,
        {"card_id": "GC-1", "amount_minor": 3500, "mode": "offline"},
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

    conn = cast(
        AsyncConnection[Any],
        _FakeConnection(
            responses=[
                [],  # project_giftcard_issued
                [(3000, 0)],  # project_giftcard_lease -> select
                [],  # update leased_total
                [],  # upsert gift_card_leases
                [(3000, 2500)],  # project_giftcard_lease fail -> select
                [(3000, 1000)],  # online redeem fail -> select
                [],  # offline auto-insert card
                [(3000, 1000)],  # offline select card
                [(1000, 0)],  # offline select lease
                [],  # update lease spent
                [],  # update gift_cards
                [],  # insert overspends
                [(-600,)],  # project_loyalty -> upsert returning -600
                [],  # update burn_frozen + fraud_flagged
                [],  # insert loyalty_negative_events
            ]
        ),
    )

    # Act & Assert
    await project_giftcard_issued(conn, gc_issue, cfg)
    await project_giftcard_lease(conn, gc_lease)
    with pytest.raises(LeaseLimitExceededError):
        await project_giftcard_lease(conn, gc_lease)
    with pytest.raises(InsufficientFundsError):
        await project_giftcard_redeem(conn, gc_online_fail, cfg)
    await project_giftcard_redeem(conn, gc_offline_over, cfg)
    await project_loyalty(conn, loy_burn, cfg)

    # Snapshot + Rebuild (with corrupt snapshot fallback!)
    state = LedgerState(max_ingest_seq=1)
    state.store_totals[("S-1", bday)] = StoreDayTotal("S-1", bday, 500, 0, 0, 0, 500, False, None)
    blob, sha = serialize_ledger_state(state)

    snap_conn = cast(
        AsyncConnection[Any],
        _FakeConnection(
            responses=[
                [],  # lock
                [(1,)],  # max seq
                [("S-1", bday, 500, 0, 0, 0, 500, False, None)],  # store_totals
                [],  # adjustments
                [],  # sales
                [],  # parked
                [],  # cards
                [],  # leases
                [],  # overspends
                [],  # loyalty
                [],  # loyalty negs
                [],  # insert snapshot
            ]
        ),
    )
    snap_res = await create_snapshot_pg(snap_conn)
    assert snap_res.snapshot_seq == 1
    assert snap_res.totals_sha256 == sha

    tail_ev_id = uuid4()
    raw_rebuild_conn = _FakeConnection(
        responses=[
            [],  # lock
            [(0, "badsha", b"corrupt"), (1, sha, blob)],  # first corrupt, second valid!
            [
                (2, tail_ev_id, "sale", "S-1", "T-1", now, bday, {"amount_minor": 200})
            ],  # stream cursor
            [],  # truncate
        ]
    )
    reb = await rebuild_read_models_pg(
        cast(AsyncConnection[Any], raw_rebuild_conn), cfg, use_snapshots=True
    )
    assert reb.snapshot_used_seq == 1
    assert reb.events_replayed == 1
    assert reb.target_seq == 2
    assert len(raw_rebuild_conn.copied_rows) >= 2


async def test_postgres_repo_delegation_methods() -> None:
    # Arrange
    bday = date(2026, 12, 8)
    ev_id = uuid4()
    redeem_id = uuid4()
    conn = _FakeConnection(
        responses=[
            [],  # issue_gift_card -> ingest advisory lock
            [(ev_id, 1)],  # issue_gift_card -> insert returning
            [],  # project_giftcard_issued
            [("GC-9", 1000, 0, 2000, 2500, False, 0)],  # get_gift_card
            [],  # redeem_online -> ingest advisory lock
            [(redeem_id, 2)],  # redeem_online -> insert returning
            [(1000, 0)],  # project_giftcard_redeem -> select for update
            [],  # project_giftcard_redeem -> update balance
            [("GC-9", 500, 0, 2000, 2500, False, 0)],  # get_gift_card after redeem
            [],  # close_day -> ingest advisory lock
            [],  # close_day -> insert returning empty (duplicate)
            [(2,)],  # _current_max_seq
        ]
    )
    pool = cast(AsyncConnectionPool, _FakePool(conn))
    repo = PostgresLedgerRepository(pool=pool, config=LedgerConfig())

    # Act
    card = await repo.issue_gift_card("GC-9", 1000)
    updated = await repo.redeem_online(OnlineRedeemRequest(redeem_id, "GC-9", "S-1", "T-1", 500))
    newly_closed = await repo.close_day("S-1", bday)

    # Assert
    assert card.card_id == "GC-9"
    assert updated.balance_minor == 500
    assert newly_closed is False
    assert callable(fetch_totals)
    assert callable(fetch_adjustments)
    assert callable(fetch_parked_returns)
    assert callable(fetch_offline_policy)
    assert callable(fetch_overspends)
