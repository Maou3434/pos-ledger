"""Differential parity tests across domain oracle, memory repo, and Postgres adapter."""

from __future__ import annotations

import copy
import hashlib
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, date, datetime, timedelta
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from psycopg_pool import AsyncConnectionPool

from pos_ledger.config import LedgerConfig
from pos_ledger.domain.hashing import compute_projection_checksums
from pos_ledger.domain.models import (
    DayAdjustment,
    EventConflictError,
    EventType,
    GiftCardLease,
    GiftCardOfflineUsage,
    GiftCardOverspend,
    GiftCardState,
    InsufficientFundsError,
    InvalidEventError,
    LeaseLimitExceededError,
    LedgerEvent,
    LedgerState,
    LoyaltyAccount,
    LoyaltyNegativeEvent,
    ParkedReturn,
    ProjectionChecksums,
    QuarantinedEvent,
    QuarantineReason,
    SaleRecord,
    StoreDayTotal,
    deterministic_lease_id,
)
from pos_ledger.domain.projector import apply_events
from pos_ledger.repo.memory import InMemoryLedgerRepository
from pos_ledger.repo.pg_rebuild import _load_state_from_tables
from pos_ledger.repo.postgres_repo import PostgresLedgerRepository
from pos_ledger.repo.protocol import OnlineRedeemRequest, TotalsQuery


@dataclass
class _SimDb:
    """In-memory relational table store mirroring db/schema.sql constraints."""

    next_seq: int = 1
    events: list[dict[str, Any]] = field(default_factory=list)
    store_daily_totals: dict[tuple[str, date], StoreDayTotal] = field(default_factory=dict)
    day_adjustments: list[DayAdjustment] = field(default_factory=list)
    sales_index: dict[UUID, SaleRecord] = field(default_factory=dict)
    parked_returns: dict[UUID, ParkedReturn] = field(default_factory=dict)
    gift_cards: dict[str, GiftCardState] = field(default_factory=dict)
    gift_card_leases: dict[tuple[str, str], GiftCardLease] = field(default_factory=dict)
    gift_card_offline_usage: dict[tuple[str, str, int], GiftCardOfflineUsage] = field(
        default_factory=dict
    )
    gift_card_overspends: list[GiftCardOverspend] = field(default_factory=list)
    loyalty_accounts: dict[str, LoyaltyAccount] = field(default_factory=dict)
    loyalty_negative_events: list[LoyaltyNegativeEvent] = field(default_factory=list)
    quarantined_events: dict[UUID, QuarantinedEvent] = field(default_factory=dict)
    scheduler_checkpoints: dict[str, tuple[date | None, datetime]] = field(default_factory=dict)
    snapshots: dict[int, tuple[int, str, bytes]] = field(default_factory=dict)


class _SimCursor:
    def __init__(self, db: _SimDb, rows: list[tuple[Any, ...]] | None = None) -> None:
        self._db = db
        self._rows = rows or []
        self.itersize = 100

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    async def execute(self, sql: str, params: Any = None) -> _SimCursor:
        if "FROM events" in sql and "WHERE ingest_seq >" in sql:
            snap_seq = int(params[0])
            self._rows = [
                (
                    e["ingest_seq"],
                    e["event_id"],
                    e["event_type"],
                    e["store_id"],
                    e["terminal_id"],
                    e["occurred_at"],
                    e["business_day"],
                    e["payload"],
                    e["payload_hash"],
                )
                for e in sorted(self._db.events, key=lambda x: x["ingest_seq"])
                if e["ingest_seq"] > snap_seq
            ]
        return self

    def __aiter__(self) -> _SimCursor:
        self._iter = iter(self._rows)
        return self

    async def __anext__(self) -> tuple[Any, ...]:
        try:
            return next(self._iter)
        except StopIteration as exc:
            raise StopAsyncIteration from exc

    @asynccontextmanager
    async def copy(self, sql: str) -> AsyncIterator[_SimCopy]:
        yield _SimCopy(self._db, sql)


def _copy_store_total(db: _SimDb, row: tuple[Any, ...]) -> None:
    t = StoreDayTotal(row[0], row[1], row[2], row[3], row[4], row[5], row[6], row[7], row[8])
    db.store_daily_totals[(t.store_id, t.business_day)] = t


def _copy_adjustment(db: _SimDb, row: tuple[Any, ...]) -> None:
    db.day_adjustments.append(DayAdjustment(row[0], row[1], row[2], row[3], row[4]))


def _copy_sale(db: _SimDb, row: tuple[Any, ...]) -> None:
    rec = SaleRecord(row[0], row[1], row[2], row[3], row[4], row[5], row[6])
    assert rec.amount_minor is None or (
        rec.amount_minor > 0 and rec.returned_minor <= rec.amount_minor
    )
    db.sales_index[rec.sale_id] = rec


def _copy_parked(db: _SimDb, row: tuple[Any, ...]) -> None:
    db.parked_returns[row[0]] = ParkedReturn(row[0], row[1], row[2], row[3], row[4], row[5])


def _copy_card(db: _SimDb, row: tuple[Any, ...]) -> None:
    db.gift_cards[row[0]] = GiftCardState(
        row[0], row[1], row[2], row[3], row[4], row[5], row[6], row[7]
    )


def _copy_lease(db: _SimDb, row: tuple[Any, ...]) -> None:
    db.gift_card_leases[(row[0], row[1])] = GiftCardLease(
        row[0], row[1], row[2], row[3], row[4], row[5]
    )


def _copy_usage(db: _SimDb, row: tuple[Any, ...]) -> None:
    db.gift_card_offline_usage[(row[0], row[1], row[2])] = GiftCardOfflineUsage(
        row[0], row[1], row[2], row[3]
    )


def _copy_overspend(db: _SimDb, row: tuple[Any, ...]) -> None:
    db.gift_card_overspends.append(GiftCardOverspend(row[0], row[1], row[2], row[3], row[4]))


def _copy_loyalty(db: _SimDb, row: tuple[Any, ...]) -> None:
    db.loyalty_accounts[row[0]] = LoyaltyAccount(row[0], row[1], row[2], row[3], row[4], row[5])


def _copy_loyalty_neg(db: _SimDb, row: tuple[Any, ...]) -> None:
    db.loyalty_negative_events.append(
        LoyaltyNegativeEvent(row[0], row[1], row[2], row[3], row[4], row[5])
    )


def _copy_quarantine(db: _SimDb, row: tuple[Any, ...]) -> None:
    db.quarantined_events[row[1]] = QuarantinedEvent(
        row[0], row[1], row[2], row[3], row[4], row[5], row[6], row[7], row[8], row[9]
    )


_COPY_HANDLERS: tuple[tuple[str, Callable[[_SimDb, tuple[Any, ...]], None]], ...] = (
    ("COPY store_daily_totals", _copy_store_total),
    ("COPY day_adjustments", _copy_adjustment),
    ("COPY sales_index", _copy_sale),
    ("COPY parked_returns", _copy_parked),
    ("COPY gift_cards", _copy_card),
    ("COPY gift_card_leases", _copy_lease),
    ("COPY gift_card_offline_usage", _copy_usage),
    ("COPY gift_card_overspends", _copy_overspend),
    ("COPY loyalty_accounts", _copy_loyalty),
    ("COPY loyalty_negative_events", _copy_loyalty_neg),
    ("COPY quarantined_events", _copy_quarantine),
)


class _SimCopy:
    def __init__(self, db: _SimDb, sql: str) -> None:
        self._db = db
        self._handler = next(fn for prefix, fn in _COPY_HANDLERS if prefix in sql)

    async def write_row(self, row: tuple[Any, ...]) -> None:
        self._handler(self._db, row)


class _SimConnection:
    """Relational SQL dispatcher executing pg_* queries against _SimDb with ACID rollback."""

    def __init__(self, db_ref: list[_SimDb]) -> None:
        self._db_ref = db_ref

    @property
    def _db(self) -> _SimDb:
        return self._db_ref[0]

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        snapshot = copy.deepcopy(self._db_ref[0])
        try:
            yield
        except Exception:
            self._db_ref[0] = snapshot
            raise

    @asynccontextmanager
    async def cursor(self, name: str | None = None) -> AsyncIterator[_SimCursor]:
        _ = name
        yield _SimCursor(self._db)

    async def execute(self, sql: str, params: Any = None) -> _SimCursor:
        s = " ".join(sql.split())
        if s == "SELECT 1":
            return _SimCursor(self._db, [(1,)])
        if "pg_advisory_xact_lock" in s or "WITH ordered_locks AS MATERIALIZED" in s:
            return _SimCursor(self._db)
        for handler in (
            self._exec_events,
            self._exec_snapshots_and_checkpoints,
            self._exec_totals,
            self._exec_adjustments,
            self._exec_sales,
            self._exec_parked,
            self._exec_gift_cards_write,
            self._exec_gift_cards_read,
            self._exec_leases,
            self._exec_usage_and_overspends,
            self._exec_loyalty_accounts,
            self._exec_loyalty_negatives,
            self._exec_quarantine,
        ):
            handled, cur = handler(s, params)
            if handled:
                return cur
        raise AssertionError(f"Unhandled SQL in _SimConnection: {s}")

    def _exec_events(self, s: str, params: Any) -> tuple[bool, _SimCursor]:
        if s.startswith("INSERT INTO events"):
            existing = {e["event_id"] for e in self._db.events}
            out: list[tuple[Any, ...]] = []
            for idx, ev_id in enumerate(params[0]):
                if ev_id in existing:
                    continue
                seq = self._db.next_seq
                self._db.next_seq += 1
                self._db.events.append(
                    {
                        "ingest_seq": seq,
                        "event_id": ev_id,
                        "event_type": params[1][idx],
                        "store_id": params[2][idx],
                        "terminal_id": params[3][idx],
                        "occurred_at": params[4][idx],
                        "business_day": params[5][idx],
                        "payload": dict(params[6][idx].obj),
                        "payload_hash": params[7][idx],
                        "schema_version": params[8][idx],
                        "batch_id": params[9][idx],
                        "terminal_seq": params[10][idx],
                        "received_at": params[11][idx] or datetime.now(UTC),
                    }
                )
                existing.add(ev_id)
                out.append((ev_id, seq))
            return True, _SimCursor(self._db, out)
        if s.startswith("SELECT event_id, payload_hash FROM events"):
            wanted = set(params[0])
            rows = [
                (e["event_id"], e["payload_hash"])
                for e in self._db.events
                if e["event_id"] in wanted
            ]
            return True, _SimCursor(self._db, rows)
        if s == "SELECT COALESCE(MAX(ingest_seq), 0) FROM events":
            m = max((e["ingest_seq"] for e in self._db.events), default=0)
            return True, _SimCursor(self._db, [(m,)])
        return False, _SimCursor(self._db)

    def _exec_snapshots_and_checkpoints(self, s: str, params: Any) -> tuple[bool, _SimCursor]:
        if s.startswith("INSERT INTO projection_snapshots"):
            self._db.snapshots[int(params[0])] = (int(params[1]), str(params[2]), bytes(params[3]))
            return True, _SimCursor(self._db)
        if s.startswith("SELECT snapshot_seq, totals_sha256, state_blob FROM projection_snapshots"):
            rows = [
                (seq, val[1], val[2])
                for seq, val in sorted(self._db.snapshots.items(), reverse=True)
            ]
            return True, _SimCursor(self._db, rows)
        if s.startswith("TRUNCATE TABLE"):
            for attr in (
                "store_daily_totals",
                "day_adjustments",
                "sales_index",
                "parked_returns",
                "gift_cards",
                "gift_card_leases",
                "gift_card_offline_usage",
                "gift_card_overspends",
                "loyalty_accounts",
                "loyalty_negative_events",
                "quarantined_events",
            ):
                getattr(self._db, attr).clear()
            return True, _SimCursor(self._db)
        if s.startswith("SELECT job_name, last_closed_day, updated_at FROM scheduler_checkpoints"):
            cp = self._db.scheduler_checkpoints.get(params[0])
            return True, _SimCursor(self._db, [(params[0], cp[0], cp[1])] if cp is not None else [])
        if s.startswith("INSERT INTO scheduler_checkpoints"):
            now = datetime.now(UTC)
            self._db.scheduler_checkpoints[params[0]] = (params[1], now)
            return True, _SimCursor(self._db, [(params[0], params[1], now)])
        return False, _SimCursor(self._db)

    def _select_totals_rows(self, params: Any) -> list[tuple[Any, ...]]:
        items = sorted(
            self._db.store_daily_totals.values(), key=lambda x: (x.store_id, x.business_day)
        )
        if params is not None:
            store_f, after_store, after_day = params[0], params[2], params[4]
            lim, off = int(params[5]), int(params[6])
            items = [
                t
                for t in items
                if (store_f is None or t.store_id == store_f)
                and (after_store is None or (t.store_id, t.business_day) > (after_store, after_day))
            ][off : off + lim]
        return [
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
            for t in items
        ]

    def _exec_totals(self, s: str, params: Any) -> tuple[bool, _SimCursor]:
        if s.startswith("INSERT INTO store_daily_totals (store_id, business_day) VALUES"):
            self._db.store_daily_totals.setdefault(
                (params[0], params[1]), StoreDayTotal(params[0], params[1])
            )
            return True, _SimCursor(self._db)
        if s.startswith("SELECT is_closed FROM store_daily_totals"):
            t = self._db.store_daily_totals.get((params[0], params[1]))
            return True, _SimCursor(self._db, [(t.is_closed,)] if t else [])
        if s.startswith(
            "SELECT business_day FROM store_daily_totals WHERE store_id = %s AND business_day > %s"
        ):
            days = sorted(
                t.business_day
                for t in self._db.store_daily_totals.values()
                if t.store_id == params[0] and t.business_day > params[1] and t.is_closed
            )
            return True, _SimCursor(self._db, [(d,) for d in days])
        if s.startswith("UPDATE store_daily_totals SET adjustments_minor"):
            t = self._db.store_daily_totals[(params[2], params[3])]
            t.adjustments_minor += params[0]
            t.net_total_minor += params[1]
            return True, _SimCursor(self._db)
        if s.startswith(
            "UPDATE store_daily_totals SET gross_sales_minor = gross_sales_minor + %s,"
        ):
            t = self._db.store_daily_totals[(params[-2], params[-1])]
            if "returns_minor" in s:
                t.gross_sales_minor += params[0]
                t.returns_minor += params[1]
                t.voids_minor += params[2]
                t.net_total_minor += params[3]
            else:
                t.gross_sales_minor += params[0]
                t.voids_minor += params[1]
            return True, _SimCursor(self._db)
        if s.startswith("INSERT INTO store_daily_totals (store_id, business_day, is_closed"):
            t = self._db.store_daily_totals.setdefault(
                (params[0], params[1]), StoreDayTotal(params[0], params[1])
            )
            t.is_closed = True
            if t.closed_at_seq is None:
                t.closed_at_seq = params[2]
            return True, _SimCursor(self._db)
        if s.startswith("SELECT store_id, business_day, gross_sales_minor"):
            return True, _SimCursor(self._db, self._select_totals_rows(params))
        return False, _SimCursor(self._db)

    def _exec_adjustments(self, s: str, params: Any) -> tuple[bool, _SimCursor]:
        if s.startswith("INSERT INTO day_adjustments"):
            if all(a.source_event_id != params[3] for a in self._db.day_adjustments):
                self._db.day_adjustments.append(
                    DayAdjustment(params[0], params[1], params[2], params[3], params[4])
                )
            return True, _SimCursor(self._db)
        if s.startswith("SELECT store_id, effective_business_day"):
            rows = [
                (
                    a.store_id,
                    a.effective_business_day,
                    a.original_business_day,
                    a.source_event_id,
                    a.delta_minor,
                )
                for a in self._db.day_adjustments
                if params is None or a.store_id == params[0]
            ]
            if params is not None and len(params) == 3:
                rows = rows[params[2] : params[2] + params[1]]
            return True, _SimCursor(self._db, rows)
        return False, _SimCursor(self._db)

    def _exec_sales(self, s: str, params: Any) -> tuple[bool, _SimCursor]:
        rows: list[tuple[Any, ...]]
        if s.startswith("SELECT is_seen, is_voided FROM sales_index"):
            rec = self._db.sales_index.get(params[0])
            return True, _SimCursor(self._db, [(rec.is_seen, rec.is_voided)] if rec else [])
        if s.startswith("SELECT amount_minor, is_seen, is_voided, returned_minor FROM sales_index"):
            rec = self._db.sales_index.get(params[0])
            rows = (
                [(rec.amount_minor, rec.is_seen, rec.is_voided, rec.returned_minor)] if rec else []
            )
            return True, _SimCursor(self._db, rows)
        if s.startswith("SELECT store_id, business_day, amount_minor, is_seen, is_voided"):
            rec = self._db.sales_index.get(params[0])
            rows = (
                [
                    (
                        rec.store_id,
                        rec.business_day,
                        rec.amount_minor,
                        rec.is_seen,
                        rec.is_voided,
                        rec.returned_minor,
                    )
                ]
                if rec
                else []
            )
            return True, _SimCursor(self._db, rows)
        if s.startswith("SELECT sale_id, store_id, business_day, amount_minor, is_seen"):
            rows = [
                (
                    x.sale_id,
                    x.store_id,
                    x.business_day,
                    x.amount_minor,
                    x.is_seen,
                    x.is_voided,
                    x.returned_minor,
                )
                for x in self._db.sales_index.values()
            ]
            return True, _SimCursor(self._db, rows)
        if "INTO sales_index" in s and "amount_minor" in s:
            rec = self._db.sales_index.get(params[0])
            if rec is None:
                self._db.sales_index[params[0]] = SaleRecord(
                    params[0], params[1], params[2], params[3], True, bool(params[4])
                )
            else:
                rec.amount_minor = params[3]
                rec.is_seen = True
            return True, _SimCursor(self._db)
        if "INTO sales_index" in s:
            self._db.sales_index.setdefault(
                params[0], SaleRecord(params[0], params[1], params[2], None, False, True)
            )
            return True, _SimCursor(self._db)
        if s.startswith("UPDATE sales_index SET returned_minor"):
            rec = self._db.sales_index[params[1]]
            rec.returned_minor += params[0]
            assert rec.amount_minor is None or rec.returned_minor <= rec.amount_minor
            return True, _SimCursor(self._db)
        if s.startswith("UPDATE sales_index SET is_voided = TRUE"):
            self._db.sales_index[params[0]].is_voided = True
            return True, _SimCursor(self._db)
        return False, _SimCursor(self._db)

    def _exec_parked(self, s: str, params: Any) -> tuple[bool, _SimCursor]:
        rows: list[tuple[Any, ...]]
        if s.startswith(
            "SELECT return_id, store_id, business_day, amount_minor FROM parked_returns"
        ):
            rows = [
                (p.return_id, p.store_id, p.business_day, p.amount_minor)
                for p in sorted(self._db.parked_returns.values(), key=lambda x: x.return_id)
                if p.sale_id == params[0] and not p.resolved
            ]
            return True, _SimCursor(self._db, rows)
        if s.startswith("UPDATE parked_returns SET resolved = TRUE"):
            for p in self._db.parked_returns.values():
                if p.sale_id == params[0] and not p.resolved:
                    p.resolved = True
            return True, _SimCursor(self._db)
        if s.startswith("INSERT INTO parked_returns"):
            self._db.parked_returns.setdefault(
                params[0],
                ParkedReturn(params[0], params[1], params[2], params[3], params[4], False),
            )
            return True, _SimCursor(self._db)
        if s.startswith("SELECT return_id, sale_id, store_id, business_day, amount_minor"):
            if params is None:
                rows = [
                    (p.return_id, p.sale_id, p.store_id, p.business_day, p.amount_minor, p.resolved)
                    for p in self._db.parked_returns.values()
                ]
            else:
                rows = [
                    (p.return_id, p.sale_id, p.store_id, p.business_day, p.amount_minor, p.resolved)
                    for p in sorted(self._db.parked_returns.values(), key=lambda x: x.return_id)
                    if p.store_id == params[0] and not p.resolved
                ][params[2] : params[2] + params[1]]
            return True, _SimCursor(self._db, rows)
        return False, _SimCursor(self._db)

    def _exec_gift_cards_write(self, s: str, params: Any) -> tuple[bool, _SimCursor]:
        if s.startswith("INSERT INTO gift_cards"):
            cid, bal, max_o, per_c = params[0], params[1], params[2], params[3]
            card = self._db.gift_cards.get(cid)
            if card is None:
                self._db.gift_cards[cid] = GiftCardState(cid, bal, 0, max_o, per_c, False, 0, 0)
            else:
                card.balance_minor += bal
                if card.balance_minor < 0:
                    card.overspend_minor = -card.balance_minor
                elif bal > 0:
                    card.overspend_minor = 0
                    card.fallback_epoch += 1
            return True, _SimCursor(self._db)
        if s.startswith("UPDATE gift_cards SET leased_total_minor"):
            self._db.gift_cards[params[1]].leased_total_minor += params[0]
            return True, _SimCursor(self._db)
        if s.startswith("UPDATE gift_cards SET balance_minor = balance_minor - %s"):
            self._db.gift_cards[params[1]].balance_minor -= params[0]
            return True, _SimCursor(self._db)
        if s.startswith("UPDATE gift_cards SET balance_minor = %s, leased_total_minor"):
            c = self._db.gift_cards[params[5]]
            c.balance_minor = params[0]
            c.leased_total_minor = max(0, c.leased_total_minor - params[1])
            c.flagged_overspend = c.flagged_overspend or bool(params[2])
            if params[3] < 0:
                c.overspend_minor = max(c.overspend_minor, -params[4])
            return True, _SimCursor(self._db)
        return False, _SimCursor(self._db)

    def _exec_gift_cards_read(self, s: str, params: Any) -> tuple[bool, _SimCursor]:
        rows: list[tuple[Any, ...]]
        if s.startswith("SELECT balance_minor, leased_total_minor FROM gift_cards"):
            c = self._db.gift_cards.get(params[0])
            rows = [(c.balance_minor, c.leased_total_minor)] if c else []
            return True, _SimCursor(self._db, rows)
        if s.startswith("SELECT balance_minor, leased_total_minor, max_offline_overspend_minor"):
            c = self._db.gift_cards.get(params[0])
            rows = (
                [
                    (
                        c.balance_minor,
                        c.leased_total_minor,
                        c.max_offline_overspend_minor,
                        c.per_store_offline_cap_minor,
                        c.fallback_epoch,
                    )
                ]
                if c
                else []
            )
            return True, _SimCursor(self._db, rows)
        if s.startswith("SELECT card_id, balance_minor, leased_total_minor"):
            cards = (
                [self._db.gift_cards[params[0]]]
                if params is not None and params[0] in self._db.gift_cards
                else ([] if params is not None else list(self._db.gift_cards.values()))
            )
            rows = [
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
                for c in cards
            ]
            return True, _SimCursor(self._db, rows)
        return False, _SimCursor(self._db)

    def _exec_leases(self, s: str, params: Any) -> tuple[bool, _SimCursor]:
        rows: list[tuple[Any, ...]]
        if s.startswith("INSERT INTO gift_card_leases"):
            key = (params[0], params[1])
            lease = self._db.gift_card_leases.get(key)
            if lease is None:
                self._db.gift_card_leases[key] = GiftCardLease(
                    params[0], params[1], params[2], 0, params[3], 1
                )
            else:
                lease.leased_minor += params[2]
            return True, _SimCursor(self._db)
        if s.startswith("SELECT leased_minor, spent_minor, lease_id, lease_epoch"):
            lease = self._db.gift_card_leases.get((params[0], params[1]))
            rows = (
                [(lease.leased_minor, lease.spent_minor, lease.lease_id, lease.lease_epoch)]
                if lease
                else []
            )
            return True, _SimCursor(self._db, rows)
        if s.startswith("SELECT card_id, store_id, leased_minor, spent_minor"):
            rows = [
                (x.card_id, x.store_id, x.leased_minor, x.spent_minor, x.lease_id, x.lease_epoch)
                for x in self._db.gift_card_leases.values()
            ]
            return True, _SimCursor(self._db, rows)
        if s.startswith("UPDATE gift_card_leases SET spent_minor"):
            lease = self._db.gift_card_leases[(params[1], params[2])]
            lease.spent_minor += params[0]
            assert lease.spent_minor <= lease.leased_minor
            return True, _SimCursor(self._db)
        return False, _SimCursor(self._db)

    def _exec_usage_and_overspends(self, s: str, params: Any) -> tuple[bool, _SimCursor]:
        rows: list[tuple[Any, ...]]
        if s.startswith("SELECT spent_minor FROM gift_card_offline_usage"):
            u = self._db.gift_card_offline_usage.get((params[0], params[1], params[2]))
            return True, _SimCursor(self._db, [(u.spent_minor,)] if u else [])
        if s.startswith("INSERT INTO gift_card_offline_usage"):
            usage_key = (params[0], params[1], params[2])
            u = self._db.gift_card_offline_usage.get(usage_key)
            if u is None:
                self._db.gift_card_offline_usage[usage_key] = GiftCardOfflineUsage(
                    params[0], params[1], params[2], params[3]
                )
            else:
                u.spent_minor += params[3]
            return True, _SimCursor(self._db)
        if s.startswith("SELECT card_id, store_id, fallback_epoch, spent_minor"):
            rows = [
                (u.card_id, u.store_id, u.fallback_epoch, u.spent_minor)
                for u in self._db.gift_card_offline_usage.values()
            ]
            return True, _SimCursor(self._db, rows)
        if s.startswith("INSERT INTO gift_card_overspends"):
            if all(o.event_id != params[2] for o in self._db.gift_card_overspends):
                self._db.gift_card_overspends.append(
                    GiftCardOverspend(params[0], params[1], params[2], params[3], params[4])
                )
            return True, _SimCursor(self._db)
        if s.startswith("SELECT card_id, store_id, event_id, overspend_minor"):
            rows = [
                (o.card_id, o.store_id, o.event_id, o.overspend_minor, o.detected_at)
                for o in self._db.gift_card_overspends
            ]
            if params is not None:
                rows = rows[params[1] : params[1] + params[0]]
            return True, _SimCursor(self._db, rows)
        return False, _SimCursor(self._db)

    def _exec_loyalty_accounts(self, s: str, params: Any) -> tuple[bool, _SimCursor]:
        rows: list[tuple[Any, ...]]
        if s.startswith("SELECT balance, burn_frozen FROM loyalty_accounts"):
            acc = self._db.loyalty_accounts.get(params[0])
            return True, _SimCursor(self._db, [(acc.balance, acc.burn_frozen)] if acc else [])
        if s.startswith("UPDATE loyalty_accounts SET burned_total"):
            acc = self._db.loyalty_accounts[params[2]]
            acc.burned_total += params[0]
            acc.balance -= params[1]
            return True, _SimCursor(self._db)
        if s.startswith("INSERT INTO loyalty_accounts"):
            acc = self._db.loyalty_accounts.get(params[0])
            if acc is None:
                acc = LoyaltyAccount(params[0], params[1], params[2], params[3])
                self._db.loyalty_accounts[params[0]] = acc
            else:
                acc.earned_total += params[1]
                acc.burned_total += params[2]
                acc.balance = acc.earned_total - acc.burned_total
            return True, _SimCursor(self._db, [(acc.balance,)])
        if s.startswith("UPDATE loyalty_accounts SET burn_frozen = FALSE"):
            self._db.loyalty_accounts[params[0]].burn_frozen = False
            return True, _SimCursor(self._db)
        if s.startswith("UPDATE loyalty_accounts SET burn_frozen = TRUE"):
            acc = self._db.loyalty_accounts[params[1]]
            acc.burn_frozen = True
            acc.fraud_flagged = acc.fraud_flagged or bool(params[0])
            rows = [(acc.fraud_flagged,)] if "RETURNING fraud_flagged" in s else []
            return True, _SimCursor(self._db, rows)
        if s.startswith("SELECT account_id, earned_total, burned_total, balance"):
            accs = (
                [self._db.loyalty_accounts[params[0]]]
                if params is not None and params[0] in self._db.loyalty_accounts
                else ([] if params is not None else list(self._db.loyalty_accounts.values()))
            )
            rows = [
                (
                    a.account_id,
                    a.earned_total,
                    a.burned_total,
                    a.balance,
                    a.burn_frozen,
                    a.fraud_flagged,
                )
                for a in accs
            ]
            return True, _SimCursor(self._db, rows)
        return False, _SimCursor(self._db)

    def _exec_loyalty_negatives(self, s: str, params: Any) -> tuple[bool, _SimCursor]:
        rows: list[tuple[Any, ...]]
        if s.startswith("INSERT INTO loyalty_negative_events"):
            if all(n.event_id != params[2] for n in self._db.loyalty_negative_events):
                self._db.loyalty_negative_events.append(
                    LoyaltyNegativeEvent(
                        params[0], params[1], params[2], params[3], params[4], params[5]
                    )
                )
            return True, _SimCursor(self._db)
        if s.startswith("SELECT account_id, store_id, event_id, resulting_balance"):
            negs = [
                n
                for n in self._db.loyalty_negative_events
                if params is None or n.account_id == params[0]
            ]
            rows = [
                (
                    n.account_id,
                    n.store_id,
                    n.event_id,
                    n.resulting_balance,
                    n.fraud_flagged,
                    n.occurred_at,
                )
                for n in negs
            ]
            return True, _SimCursor(self._db, rows)
        return False, _SimCursor(self._db)

    def _exec_quarantine(self, s: str, params: Any) -> tuple[bool, _SimCursor]:
        if s.startswith("INSERT INTO quarantined_events"):
            self._db.quarantined_events.setdefault(
                params[1],
                QuarantinedEvent(
                    params[0],
                    params[1],
                    params[2],
                    params[3],
                    params[4],
                    params[5],
                    params[6],
                    params[7],
                    params[8],
                    False,
                ),
            )
            return True, _SimCursor(self._db)
        if s.startswith("SELECT quarantine_id, event_id, event_type"):
            items = list(self._db.quarantined_events.values())
            if params is not None:
                store_f, reason_f, resolved_f, lim, off = (
                    params[0],
                    params[2],
                    params[4],
                    params[6],
                    params[7],
                )
                items = [
                    q
                    for q in items
                    if (store_f is None or q.store_id == store_f)
                    and (reason_f is None or q.reason_code == reason_f)
                    and (resolved_f is None or q.resolved is resolved_f)
                ]
                items.sort(key=lambda q: (q.detected_at, q.event_id))
                items = items[off : off + lim]
            rows = [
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
                for q in items
            ]
            return True, _SimCursor(self._db, rows)
        return False, _SimCursor(self._db)


class _SimPool:
    def __init__(self) -> None:
        self.db_ref = [_SimDb()]

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[_SimConnection]:
        yield _SimConnection(self.db_ref)


def _assert_full_state_parity(
    oracle: LedgerState,
    mem_state: LedgerState,
    pg_state: LedgerState,
) -> ProjectionChecksums:
    """Assert field-by-field parity across all 11 read models and all 8 checksums."""
    o_chk = compute_projection_checksums(oracle)
    m_chk = compute_projection_checksums(mem_state)
    p_chk = compute_projection_checksums(pg_state)
    assert m_chk == o_chk
    assert p_chk == o_chk

    assert mem_state.store_totals == oracle.store_totals
    assert pg_state.store_totals == oracle.store_totals
    assert mem_state.day_adjustments == oracle.day_adjustments
    assert pg_state.day_adjustments == oracle.day_adjustments
    assert mem_state.sales_index == oracle.sales_index
    assert pg_state.sales_index == oracle.sales_index
    assert mem_state.parked_returns == oracle.parked_returns
    assert pg_state.parked_returns == oracle.parked_returns
    assert mem_state.gift_cards == oracle.gift_cards
    assert pg_state.gift_cards == oracle.gift_cards
    assert mem_state.gift_card_leases == oracle.gift_card_leases
    assert pg_state.gift_card_leases == oracle.gift_card_leases
    assert mem_state.offline_usage == oracle.offline_usage
    assert pg_state.offline_usage == oracle.offline_usage
    assert mem_state.gift_card_overspends == oracle.gift_card_overspends
    assert pg_state.gift_card_overspends == oracle.gift_card_overspends
    assert mem_state.loyalty_accounts == oracle.loyalty_accounts
    assert pg_state.loyalty_accounts == oracle.loyalty_accounts
    assert mem_state.loyalty_negative_events == oracle.loyalty_negative_events
    assert pg_state.loyalty_negative_events == oracle.loyalty_negative_events
    assert mem_state.quarantined_events == oracle.quarantined_events
    assert pg_state.quarantined_events == oracle.quarantined_events
    return o_chk


async def _load_pg_state(pool: _SimPool) -> LedgerState:
    async with pool.connection() as conn:
        return await _load_state_from_tables(cast(Any, conn))


def _build_comprehensive_event_batches() -> list[list[LedgerEvent]]:
    """Construct rich multi-batch sequences exercising all R1/R2 domain rules."""
    d1 = date(2026, 12, 7)
    d2 = date(2026, 12, 8)
    t0 = datetime(2026, 12, 7, 10, 0, tzinfo=UTC)

    sale1 = uuid4()
    sale_void_partial = uuid4()
    sale_prevoid = uuid4()
    sale_orphan_excess = uuid4()
    ret_orphan_1 = UUID(int=100)
    ret_orphan_2 = UUID(int=200)
    ret_prevoid_orphan = uuid4()
    dup_sale_id = uuid4()

    b1 = [
        LedgerEvent(
            ret_orphan_1,
            EventType.RETURN,
            "S-1",
            "T-1",
            t0,
            d1,
            {"sale_id": str(sale_orphan_excess), "amount_minor": 600},
        ),
        LedgerEvent(
            ret_orphan_2,
            EventType.RETURN,
            "S-1",
            "T-1",
            t0,
            d1,
            {"sale_id": str(sale_orphan_excess), "amount_minor": 500},
        ),
        LedgerEvent(
            ret_prevoid_orphan,
            EventType.RETURN,
            "S-1",
            "T-1",
            t0,
            d1,
            {"sale_id": str(sale_prevoid), "amount_minor": 200},
        ),
        LedgerEvent(
            uuid4(),
            EventType.VOID,
            "S-1",
            "T-1",
            t0 + timedelta(minutes=1),
            d1,
            {"sale_id": str(sale_prevoid)},
        ),
        LedgerEvent(
            sale_void_partial,
            EventType.SALE,
            "S-1",
            "T-1",
            t0 + timedelta(minutes=2),
            d1,
            {"sale_id": str(sale_void_partial), "amount_minor": 1000},
        ),
        LedgerEvent(
            uuid4(),
            EventType.RETURN,
            "S-1",
            "T-1",
            t0 + timedelta(minutes=3),
            d1,
            {"sale_id": str(sale_void_partial), "amount_minor": 300},
        ),
        LedgerEvent(
            uuid4(),
            EventType.RETURN,
            "S-1",
            "T-1",
            t0 + timedelta(minutes=4),
            d1,
            {"sale_id": str(sale_void_partial), "amount_minor": 800},
        ),
        LedgerEvent(
            uuid4(),
            EventType.VOID,
            "S-1",
            "T-1",
            t0 + timedelta(minutes=5),
            d1,
            {"sale_id": str(sale_void_partial)},
        ),
        LedgerEvent(
            uuid4(),
            EventType.RETURN,
            "S-1",
            "T-1",
            t0 + timedelta(minutes=6),
            d1,
            {"sale_id": str(sale_void_partial), "amount_minor": 100},
        ),
    ]

    b2 = [
        b1[4],
        LedgerEvent(
            sale_orphan_excess,
            EventType.SALE,
            "S-1",
            "T-1",
            t0 + timedelta(minutes=10),
            d1,
            {"sale_id": str(sale_orphan_excess), "amount_minor": 800},
        ),
        LedgerEvent(
            sale_prevoid,
            EventType.SALE,
            "S-1",
            "T-1",
            t0 + timedelta(minutes=11),
            d1,
            {"sale_id": str(sale_prevoid), "amount_minor": 500},
        ),
        LedgerEvent(
            dup_sale_id,
            EventType.SALE,
            "S-2",
            "T-1",
            t0 + timedelta(minutes=12),
            d1,
            {"amount_minor": 1500},
        ),
        LedgerEvent(
            dup_sale_id,
            EventType.SALE,
            "S-2",
            "T-1",
            t0 + timedelta(minutes=12),
            d1,
            {"amount_minor": 1500},
        ),
        LedgerEvent(
            uuid4(), EventType.DAY_CLOSED, "S-1", "SCHED", t0 + timedelta(hours=16), d1, {}
        ),
        LedgerEvent(
            uuid4(), EventType.DAY_CLOSED, "S-1", "SCHED", t0 + timedelta(hours=40), d2, {}
        ),
        LedgerEvent(
            sale1,
            EventType.SALE,
            "S-1",
            "T-2",
            t0 + timedelta(hours=42),
            d1,
            {"sale_id": str(sale1), "amount_minor": 450},
        ),
    ]

    par_lease_id = str(deterministic_lease_id("GC-PAR", "S-1", 1))
    b3 = [
        LedgerEvent(
            uuid4(),
            EventType.GIFTCARD_ISSUED,
            "HQ",
            "ADM",
            t0,
            d1,
            {"card_id": "GC-PAR", "balance_minor": 3000},
        ),
        LedgerEvent(
            uuid4(),
            EventType.GIFTCARD_LEASE_GRANTED,
            "S-1",
            "ADM",
            t0,
            d1,
            {"card_id": "GC-PAR", "leased_minor": 1000},
        ),
        LedgerEvent(
            uuid4(),
            EventType.GIFTCARD_REDEEM,
            "S-1",
            "T-1",
            t0 + timedelta(minutes=1),
            d1,
            {"card_id": "GC-PAR", "amount_minor": 700, "mode": "offline", "lease_id": par_lease_id},
        ),
        LedgerEvent(
            uuid4(),
            EventType.GIFTCARD_REDEEM,
            "S-1",
            "T-1",
            t0 + timedelta(minutes=2),
            d1,
            {"card_id": "GC-PAR", "amount_minor": 400, "mode": "offline", "lease_id": par_lease_id},
        ),
        LedgerEvent(
            uuid4(),
            EventType.GIFTCARD_REDEEM,
            "S-1",
            "T-1",
            t0 + timedelta(minutes=2, seconds=30),
            d1,
            {"card_id": "GC-PAR", "amount_minor": 100, "mode": "offline"},
        ),
        LedgerEvent(
            uuid4(),
            EventType.GIFTCARD_REDEEM,
            "S-2",
            "T-1",
            t0 + timedelta(minutes=3),
            d1,
            {"card_id": "GC-PAR", "amount_minor": 350, "mode": "offline", "auth_epoch": 0},
        ),
        LedgerEvent(
            uuid4(),
            EventType.GIFTCARD_REDEEM,
            "S-2",
            "T-1",
            t0 + timedelta(minutes=4),
            d1,
            {"card_id": "GC-PAR", "amount_minor": 100, "mode": "offline", "auth_epoch": 0},
        ),
        LedgerEvent(
            uuid4(),
            EventType.GIFTCARD_REDEEM,
            "S-2",
            "T-1",
            t0 + timedelta(minutes=4, seconds=30),
            d1,
            {"card_id": "GC-PAR", "amount_minor": 100, "mode": "offline"},
        ),
        LedgerEvent(
            uuid4(),
            EventType.GIFTCARD_REDEEM,
            "S-2",
            "T-1",
            t0 + timedelta(minutes=5),
            d1,
            {"card_id": "GC-NOPE", "amount_minor": 100, "mode": "offline", "auth_epoch": 0},
        ),
        LedgerEvent(
            uuid4(),
            EventType.GIFTCARD_ISSUED,
            "HQ",
            "ADM",
            t0 + timedelta(minutes=6),
            d1,
            {"card_id": "GC-PAR", "balance_minor": 500},
        ),
        LedgerEvent(
            uuid4(),
            EventType.GIFTCARD_REDEEM,
            "S-2",
            "T-1",
            t0 + timedelta(minutes=7),
            d1,
            {"card_id": "GC-PAR", "amount_minor": 200, "mode": "offline", "auth_epoch": 1},
        ),
        LedgerEvent(
            uuid4(),
            EventType.LOYALTY_EARN,
            "S-1",
            "T-1",
            t0,
            d1,
            {"account_id": "LOY-PAR", "points": 100},
        ),
        LedgerEvent(
            uuid4(),
            EventType.LOYALTY_BURN,
            "S-1",
            "T-1",
            t0 + timedelta(minutes=1),
            d1,
            {"account_id": "LOY-PAR", "points": 700},
        ),
        LedgerEvent(
            uuid4(),
            EventType.LOYALTY_EARN,
            "S-2",
            "T-1",
            t0 + timedelta(minutes=2),
            d1,
            {"account_id": "LOY-PAR", "points": 650},
        ),
    ]
    return [b1, b2, b3]


def _apply_oracle_with_seq(
    oracle: LedgerState, batch: list[LedgerEvent], cfg: LedgerConfig
) -> None:
    """Apply a batch to oracle assigning matching ingest_seq values for non-duplicates."""
    sequenced: list[LedgerEvent] = []
    next_seq = oracle.max_ingest_seq
    seen = set(oracle.seen_event_ids)
    for ev in batch:
        if ev.event_id in seen:
            sequenced.append(ev)
        else:
            seen.add(ev.event_id)
            next_seq += 1
            sequenced.append(replace(ev, ingest_seq=next_seq))
    apply_events(oracle, sequenced, cfg, dedup=True)


async def test_differential_parity_normal_duplicate_quarantine_and_rebuild() -> None:
    # Arrange
    cfg = LedgerConfig()
    oracle = LedgerState()
    mem = InMemoryLedgerRepository(cfg)
    sim_pool = _SimPool()
    pg = PostgresLedgerRepository(cast(AsyncConnectionPool, sim_pool), cfg)
    batches = _build_comprehensive_event_batches()

    # Act & Assert per batch
    for batch in batches:
        _apply_oracle_with_seq(oracle, batch, cfg)
        mem_res = await mem.ingest_batch(batch)
        pg_res = await pg.ingest_batch(batch)

        assert mem_res.accepted == pg_res.accepted
        assert mem_res.duplicates == pg_res.duplicates
        assert mem_res.quarantined == pg_res.quarantined
        assert mem_res.deferred_quarantined == pg_res.deferred_quarantined
        assert mem_res.accepted + mem_res.duplicates + mem_res.quarantined == len(batch)

        pg_state = await _load_pg_state(sim_pool)
        _assert_full_state_parity(oracle, mem._state, pg_state)

    # Assert quarantine query parity
    mem_q = await mem.list_quarantined_events(limit=100)
    pg_q = await pg.list_quarantined_events(limit=100)
    assert mem_q == pg_q
    reasons = {q.reason_code for q in mem_q}
    assert {
        str(QuarantineReason.RETURN_EXCEEDS_SALE),
        str(QuarantineReason.RETURN_ON_VOIDED_SALE),
        str(QuarantineReason.GC_EXCEEDS_LEASE_ALLOWANCE),
        str(QuarantineReason.GC_EXCEEDS_FALLBACK_ALLOWANCE),
        str(QuarantineReason.GC_INVALID_AUTH_EVIDENCE),
        str(QuarantineReason.GC_UNKNOWN_CARD),
    } <= reasons

    # Assert offline policy parity
    assert await mem.get_offline_policy("GC-PAR", "S-1") == await pg.get_offline_policy(
        "GC-PAR", "S-1"
    )
    assert await mem.get_offline_policy("GC-PAR", "S-2") == await pg.get_offline_policy(
        "GC-PAR", "S-2"
    )

    # Act: snapshot + tail + full/snapshot rebuild parity
    snap_mem = await mem.create_snapshot()
    snap_pg = await pg.create_snapshot()
    assert snap_mem.totals_sha256 == snap_pg.totals_sha256
    assert snap_mem.aggregate_sha256 == snap_pg.aggregate_sha256
    assert snap_mem.projection_hashes == snap_pg.projection_hashes

    tail_ev = [
        LedgerEvent(
            uuid4(),
            EventType.SALE,
            "S-2",
            "T-9",
            datetime(2026, 12, 8, 15, 0, tzinfo=UTC),
            date(2026, 12, 8),
            {"amount_minor": 900},
        )
    ]
    _apply_oracle_with_seq(oracle, tail_ev, cfg)
    await mem.ingest_batch(tail_ev)
    await pg.ingest_batch(tail_ev)

    reb_mem_snap = await mem.rebuild(use_snapshots=True)
    reb_pg_snap = await pg.rebuild(use_snapshots=True)
    reb_mem_full = await mem.rebuild(use_snapshots=False)
    reb_pg_full = await pg.rebuild(use_snapshots=False)

    assert reb_mem_snap.aggregate_sha256 == reb_pg_snap.aggregate_sha256
    assert reb_mem_full.aggregate_sha256 == reb_pg_full.aggregate_sha256
    assert reb_mem_snap.projection_hashes == reb_pg_full.projection_hashes
    _assert_full_state_parity(oracle, mem._state, await _load_pg_state(sim_pool))


async def test_differential_parity_shuffled_permutations_and_rollbacks() -> None:
    # Arrange
    cfg = LedgerConfig()
    bday = date(2026, 12, 8)
    ts = datetime(2026, 12, 8, 14, 0, tzinfo=UTC)

    base_events: list[LedgerEvent] = []
    for i in range(4):
        sid = uuid4()
        base_events.extend(
            [
                LedgerEvent(
                    sid,
                    EventType.SALE,
                    "S-1",
                    f"T-{i}",
                    ts,
                    bday,
                    {"sale_id": str(sid), "amount_minor": 1000},
                ),
                LedgerEvent(
                    uuid4(),
                    EventType.RETURN,
                    "S-1",
                    f"T-{i}",
                    ts,
                    bday,
                    {"sale_id": str(sid), "amount_minor": 300},
                ),
                LedgerEvent(
                    uuid4(),
                    EventType.VOID,
                    "S-1",
                    f"T-{i}",
                    ts,
                    bday,
                    {"sale_id": str(sid)},
                ),
            ]
        )

    shuffled = sorted(
        base_events, key=lambda ev: hashlib.sha256(str(ev.event_id).encode()).hexdigest()
    )

    oracle = LedgerState()
    mem = InMemoryLedgerRepository(cfg)
    sim_pool = _SimPool()
    pg = PostgresLedgerRepository(cast(AsyncConnectionPool, sim_pool), cfg)

    _apply_oracle_with_seq(oracle, shuffled, cfg)
    await mem.ingest_batch(shuffled)
    await pg.ingest_batch(shuffled)

    chk = _assert_full_state_parity(oracle, mem._state, await _load_pg_state(sim_pool))
    totals_page = await mem.list_totals(TotalsQuery(store_id="S-1"))
    pg_totals_page = await pg.list_totals(TotalsQuery(store_id="S-1"))
    assert totals_page == pg_totals_page
    assert totals_page.totals[0].net_total_minor == 0
    assert len(chk.aggregate_sha256) == 64

    # Act: verify full transaction rollback parity on errors
    ev_conflict = LedgerEvent(
        shuffled[0].event_id,
        shuffled[0].event_type,
        shuffled[0].store_id,
        shuffled[0].terminal_id,
        shuffled[0].occurred_at,
        shuffled[0].business_day,
        {"sale_id": str(shuffled[0].event_id), "amount_minor": 999999},
    )
    bad_batch = [
        LedgerEvent(uuid4(), EventType.SALE, "S-1", "T-1", ts, bday, {"amount_minor": 777}),
        ev_conflict,
    ]
    for repo in (mem, pg):
        with pytest.raises(EventConflictError):
            await repo.ingest_batch(bad_batch)
    with pytest.raises(InvalidEventError):
        await mem.ingest_batch(
            [LedgerEvent(uuid4(), EventType.SALE, "S-1", "T-1", ts, bday, {"amount_minor": -5})]
        )
    with pytest.raises(InvalidEventError):
        await pg.ingest_batch(
            [LedgerEvent(uuid4(), EventType.SALE, "S-1", "T-1", ts, bday, {"amount_minor": -5})]
        )

    await mem.issue_gift_card("GC-RB", 500)
    await pg.issue_gift_card("GC-RB", 500)
    for repo in (mem, pg):
        with pytest.raises(InsufficientFundsError):
            await repo.redeem_online(OnlineRedeemRequest(uuid4(), "GC-RB", "S-1", "T-1", 600))
        with pytest.raises(LeaseLimitExceededError):
            await repo.grant_lease("GC-RB", "S-1", 600)

    # Assert: neither failed batch nor failed online ops mutated store totals or gift card
    assert await mem.get_totals_checksum() == chk.store_totals_sha256
    assert await pg.get_totals_checksum() == chk.store_totals_sha256
    assert (await mem.list_totals(TotalsQuery(limit=1, include_checksum=True))) == (
        await pg.list_totals(TotalsQuery(limit=1, include_checksum=True))
    )
    assert (await mem.get_gift_card("GC-RB")).balance_minor == 500
    assert (await pg.get_gift_card("GC-RB")).balance_minor == 500


async def test_differential_parity_day_close_online_redeem_and_checkpoints() -> None:
    # Arrange
    cfg = LedgerConfig(day_close_hour_local=2, store_timezone="America/New_York")
    mem = InMemoryLedgerRepository(cfg)
    sim_pool = _SimPool()
    pg = PostgresLedgerRepository(cast(AsyncConnectionPool, sim_pool), cfg)
    bday = date(2026, 12, 8)

    # Act: deterministic close_day retry + checkpoint durability across rebuild
    assert await mem.close_day("S-1", bday) is True
    assert await pg.close_day("S-1", bday) is True
    assert await mem.close_day("S-1", bday) is False
    assert await pg.close_day("S-1", bday) is False

    await mem.upsert_scheduler_checkpoint("nightly_close", bday)
    await pg.upsert_scheduler_checkpoint("nightly_close", bday)

    await mem.issue_gift_card("GC-ON", 1000)
    await pg.issue_gift_card("GC-ON", 1000)
    req = OnlineRedeemRequest(uuid4(), "GC-ON", "S-1", "T-1", 400)
    assert (await mem.redeem_online(req)).balance_minor == 600
    assert (await pg.redeem_online(req)).balance_minor == 600
    assert (await mem.redeem_online(req)).balance_minor == 600
    assert (await pg.redeem_online(req)).balance_minor == 600

    bad_req = OnlineRedeemRequest(req.event_id, "GC-ON", "S-1", "T-1", 450)
    with pytest.raises(EventConflictError):
        await mem.redeem_online(bad_req)
    with pytest.raises(EventConflictError):
        await pg.redeem_online(bad_req)

    # Rebuild must preserve scheduler_checkpoints
    await mem.rebuild(use_snapshots=False)
    await pg.rebuild(use_snapshots=False)
    mem_cp = await mem.get_scheduler_checkpoint("nightly_close")
    pg_cp = await pg.get_scheduler_checkpoint("nightly_close")
    assert mem_cp is not None
    assert mem_cp.last_closed_day == bday
    assert pg_cp is not None
    assert pg_cp.last_closed_day == bday


async def test_differential_parity_sticky_loyalty_fraud_flagged() -> None:
    # Arrange: exact Gate 2 reproducer for sticky fraud_flagged in loyalty_negative_events
    cfg = LedgerConfig(loyalty_negative_grace_floor=-500)
    oracle = LedgerState()
    mem = InMemoryLedgerRepository(cfg)
    sim_pool = _SimPool()
    pg = PostgresLedgerRepository(cast(AsyncConnectionPool, sim_pool), cfg)
    bday = date(2026, 12, 8)
    ts = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)

    events = [
        LedgerEvent(
            uuid4(),
            EventType.LOYALTY_BURN,
            "S-1",
            "T-1",
            ts,
            bday,
            {"account_id": "A1", "points": 600},
        ),
        LedgerEvent(
            uuid4(),
            EventType.LOYALTY_EARN,
            "S-1",
            "T-1",
            ts + timedelta(minutes=1),
            bday,
            {"account_id": "A1", "points": 300},
        ),
        LedgerEvent(
            uuid4(),
            EventType.LOYALTY_BURN,
            "S-1",
            "T-1",
            ts + timedelta(minutes=2),
            bday,
            {"account_id": "A1", "points": 100},
        ),
    ]

    # Act
    _apply_oracle_with_seq(oracle, events, cfg)
    await mem.ingest_batch(events)
    await pg.ingest_batch(events)

    # Assert: live state + loyalty_negative_events + checksums + rebuild parity
    pg_state = await _load_pg_state(sim_pool)
    chk = _assert_full_state_parity(oracle, mem._state, pg_state)
    _, pg_negs = await pg.get_loyalty_account("A1")
    assert [n.fraud_flagged for n in pg_negs] == [True, True]

    reb_mem = await mem.rebuild(use_snapshots=False)
    reb_pg = await pg.rebuild(use_snapshots=False)
    assert reb_mem.projection_hashes["loyalty_sha256"] == chk.loyalty_sha256
    assert reb_pg.projection_hashes["loyalty_sha256"] == chk.loyalty_sha256
    assert reb_mem.aggregate_sha256 == chk.aggregate_sha256
    assert reb_pg.aggregate_sha256 == chk.aggregate_sha256


async def test_differential_parity_totals_cursor_and_offset_pagination() -> None:
    # Arrange: 4 store-days across S-1 and S-2
    cfg = LedgerConfig()
    mem = InMemoryLedgerRepository(cfg)
    sim_pool = _SimPool()
    pg = PostgresLedgerRepository(cast(AsyncConnectionPool, sim_pool), cfg)
    d1 = date(2026, 12, 7)
    d2 = date(2026, 12, 8)
    ts = datetime(2026, 12, 7, 12, 0, tzinfo=UTC)
    events = [
        LedgerEvent(uuid4(), EventType.SALE, sid, "T-1", ts, d, {"amount_minor": amt})
        for sid, d, amt in (("S-1", d1, 100), ("S-1", d2, 200), ("S-2", d1, 300), ("S-2", d2, 400))
    ]
    await mem.ingest_batch(events)
    await pg.ingest_batch(events)

    # Act & Assert: keyset cursor walk across pages matches identically
    mem_rows: list[str] = []
    pg_rows: list[str] = []
    cursor: str | None = None
    while True:
        mp = await mem.list_totals(TotalsQuery(limit=2, cursor=cursor))
        pp = await pg.list_totals(TotalsQuery(limit=2, cursor=cursor))
        assert mp == pp
        mem_rows.extend(f"{t.store_id}:{t.business_day}" for t in mp.totals)
        pg_rows.extend(f"{t.store_id}:{t.business_day}" for t in pp.totals)
        if mp.next_cursor is None:
            break
        cursor = mp.next_cursor
    assert (
        mem_rows
        == pg_rows
        == ["S-1:2026-12-07", "S-1:2026-12-08", "S-2:2026-12-07", "S-2:2026-12-08"]
    )
    assert await mem.list_totals(TotalsQuery(store_id="S-2", limit=1, offset=1)) == (
        await pg.list_totals(TotalsQuery(store_id="S-2", limit=1, offset=1))
    )
    assert await mem.get_totals_checksum() == await pg.get_totals_checksum()
