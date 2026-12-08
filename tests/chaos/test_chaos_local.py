"""Local black-box chaos and fault-injection suite (no Docker or Postgres required)."""

from __future__ import annotations

import asyncio
import copy
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from typing import Any, cast
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import FastAPI
from psycopg import OperationalError
from psycopg_pool import AsyncConnectionPool

from pos_ledger.api.app import create_app
from pos_ledger.config import LedgerConfig, Settings
from pos_ledger.domain.models import (
    EventType,
    LedgerEvent,
    QuarantineReason,
)
from pos_ledger.repo.memory import InMemoryLedgerRepository
from pos_ledger.repo.pg_ingest import ingest_batch_pg
from pos_ledger.repo.pg_locks import LOCK_NS_REBUILD
from pos_ledger.repo.pg_projections import _book_delta_safe, _find_next_open_day
from pos_ledger.repo.postgres_repo import PostgresLedgerRepository
from pos_ledger.repo.protocol import BatchIngestResult, TotalsQuery

_TS = datetime(2026, 12, 8, 12, 0, tzinfo=UTC)
_TS_ISO = _TS.isoformat()
_DAY = "2026-12-08"


def _make_asgi_app(admin_token: str | None = None) -> tuple[FastAPI, InMemoryLedgerRepository]:
    settings = Settings(replica_id="api-chaos", admin_api_token=admin_token)
    repo = InMemoryLedgerRepository(settings.to_ledger_config())
    app = create_app(settings=settings, repo=repo)
    app.state.settings = settings
    app.state.repo = repo
    return app, repo


def _sale_payload(
    event_id: str,
    store_id: str,
    amount_minor: int,
    sale_id: str | None = None,
    business_day: str = _DAY,
) -> dict[str, Any]:
    sid = sale_id or event_id
    return {
        "event_id": event_id,
        "event_type": "sale",
        "store_id": store_id,
        "terminal_id": "T-1",
        "occurred_at": _TS_ISO,
        "business_day": business_day,
        "payload": {"sale_id": sid, "amount_minor": amount_minor},
    }


def _gc_offline_event(
    card_id: str,
    store_id: str,
    amount_minor: int,
    *,
    terminal_id: str = "T-1",
    lease_id: str | None = None,
    auth_epoch: int | None = None,
) -> dict[str, Any]:
    payload: dict[str, Any] = {"card_id": card_id, "amount_minor": amount_minor, "mode": "offline"}
    if lease_id is not None:
        payload["lease_id"] = lease_id
    if auth_epoch is not None:
        payload["auth_epoch"] = auth_epoch
    return {
        "event_id": str(uuid4()),
        "event_type": "giftcard_redeem",
        "store_id": store_id,
        "terminal_id": terminal_id,
        "occurred_at": _TS_ISO,
        "business_day": _DAY,
        "payload": payload,
    }


# ---------------------------------------------------------------------------
# 1. Conflicting payload under same event_id (intra-batch, cross-batch, concurrent)
# ---------------------------------------------------------------------------


async def test_chaos_event_id_conflict_intra_cross_and_concurrent() -> None:
    # Arrange
    app, _ = _make_asgi_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        intra_id = str(uuid4())
        preceding_id = str(uuid4())

        # Act 1: intra-batch conflict preceded by valid event -> full rollback
        intra_resp = await client.post(
            "/events/batch",
            json={
                "events": [
                    _sale_payload(preceding_id, "S-CON-INTRA", 750),
                    _sale_payload(intra_id, "S-CON-INTRA", 1000),
                    _sale_payload(intra_id, "S-CON-INTRA", 2000),
                ]
            },
        )

        # Assert 1
        assert intra_resp.status_code == 409
        intra_body = intra_resp.json()
        assert intra_body["error_code"] == "EVENT_PAYLOAD_CONFLICT"
        assert intra_body["batch_rolled_back"] is True
        assert intra_body["event_id"] == intra_id
        assert (await client.get("/stores/S-CON-INTRA/totals")).json()["totals"] == []

        # Act 2: cross-batch conflict preceded by valid event -> full rollback
        cross_id = str(uuid4())
        ok_cross = await client.post(
            "/events/batch",
            json={"events": [_sale_payload(cross_id, "S-CON-CROSS", 1200)]},
        )
        assert ok_cross.status_code == 200
        cross_fail = await client.post(
            "/events/batch",
            json={
                "events": [
                    _sale_payload(str(uuid4()), "S-CON-CROSS", 500),
                    _sale_payload(cross_id, "S-CON-CROSS", 9999),
                ]
            },
        )

        # Assert 2
        assert cross_fail.status_code == 409
        assert cross_fail.json()["error_code"] == "EVENT_PAYLOAD_CONFLICT"
        assert cross_fail.json()["batch_rolled_back"] is True
        cross_totals = (await client.get("/stores/S-CON-CROSS/totals")).json()["totals"]
        assert len(cross_totals) == 1
        assert cross_totals[0]["net_total_minor"] == 1200

        # Act 3: concurrent ASGI tasks submitting differing payloads under shared event_id
        shared_id = str(uuid4())
        ev_a = _sale_payload(shared_id, "S-CON-RACE", 1000)
        ev_b = _sale_payload(shared_id, "S-CON-RACE", 2500)

        async def submit(ev: dict[str, Any], companion_amt: int) -> tuple[int, dict[str, Any]]:
            resp = await client.post(
                "/events/batch",
                json={
                    "events": [
                        _sale_payload(str(uuid4()), "S-CON-RACE", companion_amt),
                        ev,
                    ]
                },
            )
            return resp.status_code, resp.json()

        outcomes = await asyncio.gather(submit(ev_a, 100), submit(ev_b, 200))

        # Assert 3: exactly one commits (200) and one fails (409) with zero partial writes
        codes = sorted(code for code, _ in outcomes)
        assert codes == [200, 409]
        failed_body = next(body for code, body in outcomes if code == 409)
        assert failed_body["error_code"] == "EVENT_PAYLOAD_CONFLICT"
        assert failed_body["batch_rolled_back"] is True
        winner_expected = 1100 if outcomes[0][0] == 200 else 2700
        race_totals = (await client.get("/stores/S-CON-RACE/totals")).json()["totals"]
        assert race_totals[0]["net_total_minor"] == winner_expected


# ---------------------------------------------------------------------------
# 2. Online gift-card retry with same event_id & same payload vs conflict
# ---------------------------------------------------------------------------


async def test_chaos_online_gift_card_retry_idempotent_and_conflict() -> None:
    # Arrange
    app, _ = _make_asgi_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        await client.post("/gift-cards", json={"card_id": "GC-RETRY", "balance_minor": 3000})
        ev_id = str(uuid4())
        req_body = {
            "event_id": ev_id,
            "store_id": "S-1",
            "terminal_id": "T-1",
            "amount_minor": 1200,
        }

        # Act 1: sequential + concurrent identical retries
        seq_1 = await client.post("/gift-cards/GC-RETRY/redeem", json=req_body)
        seq_2 = await client.post("/gift-cards/GC-RETRY/redeem", json=req_body)
        conc = await asyncio.gather(
            *(client.post("/gift-cards/GC-RETRY/redeem", json=req_body) for _ in range(4))
        )

        # Act 2: conflicting payload under same event_id -> 409
        conflict = await client.post(
            "/gift-cards/GC-RETRY/redeem",
            json={**req_body, "amount_minor": 1500},
        )

        # Act 3: mode="online" via /events/batch idempotent replay & conflict
        batch_ev_id = str(uuid4())
        batch_online_ev = {
            "event_id": batch_ev_id,
            "event_type": "giftcard_redeem",
            "store_id": "S-1",
            "terminal_id": "T-1",
            "occurred_at": _TS_ISO,
            "business_day": _DAY,
            "payload": {"card_id": "GC-RETRY", "amount_minor": 300, "mode": "online"},
        }
        b_ok_1 = await client.post("/events/batch", json={"events": [batch_online_ev]})
        b_ok_2 = await client.post("/events/batch", json={"events": [batch_online_ev]})
        b_conf = await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        **batch_online_ev,
                        "payload": {"card_id": "GC-RETRY", "amount_minor": 500, "mode": "online"},
                    }
                ]
            },
        )

        # Assert
        assert seq_1.status_code == 200
        assert seq_2.status_code == 200
        assert all(r.status_code == 200 for r in conc)
        assert conflict.status_code == 409
        assert b_ok_1.status_code == 200
        assert b_ok_1.json()["accepted"] == 1
        assert b_ok_2.status_code == 200
        assert b_ok_2.json()["duplicates"] == 1
        assert b_conf.status_code == 409
        assert b_conf.json()["error_code"] == "EVENT_PAYLOAD_CONFLICT"
        card_state = (await client.get("/gift-cards/GC-RETRY")).json()
        assert card_state["balance_minor"] == 1500


# ---------------------------------------------------------------------------
# 3. Unauthorized / excess offline gift-card submissions -> quarantine
# ---------------------------------------------------------------------------


async def test_chaos_offline_gift_card_unauthorized_and_excess_quarantine() -> None:
    # Arrange: card with balance 1500, H_c=2000, per_store_cap=400, K_max=5
    app, _ = _make_asgi_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        card_id = "GC-CHAOS-OFF"
        await client.post(
            "/gift-cards",
            json={
                "card_id": card_id,
                "balance_minor": 1500,
                "max_offline_overspend_minor": 2000,
                "per_store_offline_cap_minor": 400,
            },
        )
        # Lease 1000 to S-LEASE (leaving 500 unleased balance)
        await client.post(
            f"/gift-cards/{card_id}/leases",
            json={"store_id": "S-LEASE", "leased_minor": 1000},
        )
        lease_id = (
            await client.get(f"/gift-cards/{card_id}/offline-policy?store_id=S-LEASE")
        ).json()["lease_id"]
        assert lease_id is not None

        # Act 1: unknown card, missing/bad lease_id, missing/bad epoch, lease exceeded, fallback
        ev_unknown = _gc_offline_event("GC-DOES-NOT-EXIST", "S-1", 200, auth_epoch=0)
        ev_missing_lease = _gc_offline_event(card_id, "S-LEASE", 200)
        ev_bad_lease = _gc_offline_event(card_id, "S-LEASE", 200, lease_id=str(uuid4()))
        ev_missing_epoch = _gc_offline_event(card_id, "S-UNL-MISSING", 100)
        ev_forged_lease_unl = _gc_offline_event(
            card_id, "S-UNL-FORGE", 100, lease_id=lease_id, auth_epoch=0
        )
        ev_bad_epoch = _gc_offline_event(card_id, "S-UNL-BAD", 100, auth_epoch=99)
        ev_lease_over = _gc_offline_event(card_id, "S-LEASE", 1100, lease_id=lease_id)

        # Terminal restart/reconnect on S-UNL-0: 300 succeeds, then +200 (>400) quarantines
        ev_unl_part1 = _gc_offline_event(card_id, "S-UNL-0", 300, terminal_id="T-A", auth_epoch=0)
        ev_unl_part2 = _gc_offline_event(card_id, "S-UNL-0", 200, terminal_id="T-B", auth_epoch=0)

        r1 = await client.post(
            "/events/batch",
            json={
                "events": [
                    ev_unknown,
                    ev_missing_lease,
                    ev_bad_lease,
                    ev_missing_epoch,
                    ev_forged_lease_unl,
                    ev_bad_epoch,
                    ev_lease_over,
                    ev_unl_part1,
                    ev_unl_part2,
                ]
            },
        )
        assert r1.status_code == 200
        assert r1.json()["accepted"] == 1
        assert r1.json()["quarantined"] == 8

        # Replay of valid unleased event_id is idempotent duplicate; new event_id is bounded
        r1_dup = await client.post("/events/batch", json={"events": [ev_unl_part1]})
        assert r1_dup.status_code == 200
        assert r1_dup.json()["duplicates"] == 1

        # Zero-dollar top-up must NOT advance fallback_epoch or clear cumulative usage
        await client.post("/gift-cards", json={"card_id": card_id, "balance_minor": 0})
        ev_unl_still_blocked = _gc_offline_event(
            card_id, "S-UNL-0", 150, terminal_id="T-C", auth_epoch=0
        )
        r_zero_topup = await client.post("/events/batch", json={"events": [ev_unl_still_blocked]})
        assert r_zero_topup.json()["quarantined"] == 1

        # Act 2: > K_max distinct unleased stores exhausting H_c while 1000 lease stays reserved
        # Unleased balance is 500 - 300 = 200; H_c = 2000 => max additional unleased = 2200.
        # 5 more stores * 400 = 2000 (overspend 1800 <= 2000); 6th store * 400 -> bound!
        flood_events = [
            _gc_offline_event(card_id, f"S-FLOOD-{i}", 400, auth_epoch=0) for i in range(6)
        ]
        r2 = await client.post("/events/batch", json={"events": flood_events})

        # Assert: 5 succeed (overspend <= H_c), 6th quarantined with GC_EXCEEDS_HARD_OVERSPEND_BOUND
        assert r2.status_code == 200
        assert r2.json()["accepted"] == 5
        assert r2.json()["quarantined"] == 1

        card_after = (await client.get(f"/gift-cards/{card_id}")).json()
        # Balance = 1500 - 300 - 2000 = -800; leased reserved 1000 => projected -1800 (<= 2000)
        assert card_after["balance_minor"] == -800
        assert card_after["leased_total_minor"] == 1000
        assert card_after["overspend_minor"] == 800
        assert card_after["flagged_overspend"] is True

        quarantined = (await client.get("/reconciliation/quarantine?limit=50")).json()
        reasons_by_id = {q["event_id"]: q["reason_code"] for q in quarantined}
        assert reasons_by_id[ev_unknown["event_id"]] == str(QuarantineReason.GC_UNKNOWN_CARD)
        assert reasons_by_id[ev_missing_lease["event_id"]] == str(
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE
        )
        assert reasons_by_id[ev_bad_lease["event_id"]] == str(
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE
        )
        assert reasons_by_id[ev_missing_epoch["event_id"]] == str(
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE
        )
        assert reasons_by_id[ev_forged_lease_unl["event_id"]] == str(
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE
        )
        assert reasons_by_id[ev_bad_epoch["event_id"]] == str(
            QuarantineReason.GC_INVALID_AUTH_EVIDENCE
        )
        assert reasons_by_id[ev_lease_over["event_id"]] == str(
            QuarantineReason.GC_EXCEEDS_LEASE_ALLOWANCE
        )
        assert reasons_by_id[ev_unl_part2["event_id"]] == str(
            QuarantineReason.GC_EXCEEDS_FALLBACK_ALLOWANCE
        )
        assert reasons_by_id[ev_unl_still_blocked["event_id"]] == str(
            QuarantineReason.GC_EXCEEDS_FALLBACK_ALLOWANCE
        )
        assert reasons_by_id[flood_events[-1]["event_id"]] == str(
            QuarantineReason.GC_EXCEEDS_HARD_OVERSPEND_BOUND
        )


# ---------------------------------------------------------------------------
# 4. Full-state loyalty convergence & online burn freeze enforcement
# ---------------------------------------------------------------------------


async def test_chaos_loyalty_full_state_convergence_and_online_freeze() -> None:
    # Arrange: shuffled arrival orders converge to (-600, burn_frozen=True, fraud_flagged=True),
    # then debt repayment (+800) unfreezes burning while preserving sticky fraud_flagged=True.
    app, _ = _make_asgi_app()
    transport = httpx.ASGITransport(app=app)
    ops = [
        ("loyalty_earn", "S-1", 500),
        ("loyalty_burn", "S-2", 300),
        ("loyalty_burn", "S-3", 300),
        ("loyalty_burn", "S-4", 500),
    ]
    permutations = [
        [ops[0], ops[1], ops[2], ops[3]],
        [ops[2], ops[1], ops[0], ops[3]],
        [ops[3], ops[2], ops[1], ops[0]],
    ]

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        observed_states: list[tuple[int, int, int, bool, bool]] = []
        for idx, perm in enumerate(permutations):
            acc_id = f"ACC-CHAOS-{idx}"
            batch = [
                {
                    "event_id": str(uuid4()),
                    "event_type": etype,
                    "store_id": sid,
                    "terminal_id": "T-1",
                    "occurred_at": _TS_ISO,
                    "business_day": _DAY,
                    "payload": {"account_id": acc_id, "points": pts},
                }
                for etype, sid, pts in perm
            ]
            res = await client.post("/events/batch", json={"events": batch})
            assert res.status_code == 200
            acc = (await client.get(f"/loyalty/{acc_id}")).json()
            observed_states.append(
                (
                    acc["earned_total"],
                    acc["burned_total"],
                    acc["balance"],
                    acc["burn_frozen"],
                    acc["fraud_flagged"],
                )
            )

        # Assert: all permutations converge to identical loyalty_accounts fields
        assert len(set(observed_states)) == 1
        assert observed_states[0] == (500, 1100, -600, True, True)

        # Verify sticky fraud_flagged + unfreeze on debt repayment (+800 -> +200)
        repay_res = await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "loyalty_earn",
                        "store_id": "S-1",
                        "terminal_id": "T-1",
                        "occurred_at": _TS_ISO,
                        "business_day": _DAY,
                        "payload": {"account_id": "ACC-CHAOS-0", "points": 800},
                    }
                ]
            },
        )
        assert repay_res.status_code == 200
        repaid = (await client.get("/loyalty/ACC-CHAOS-0")).json()
        assert (
            repaid["earned_total"],
            repaid["burned_total"],
            repaid["balance"],
            repaid["burn_frozen"],
            repaid["fraud_flagged"],
        ) == (1300, 1100, 200, False, True)

        # Act: freeze account via offline burn (-200 -> balance -100), reject online, then repay
        acc_live = "ACC-FROZEN-ONLINE"
        await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "loyalty_burn",
                        "store_id": "S-1",
                        "terminal_id": "T-1",
                        "occurred_at": _TS_ISO,
                        "payload": {"account_id": acc_live, "points": 200, "mode": "offline"},
                    }
                ]
            },
        )
        frozen_online = await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "loyalty_burn",
                        "store_id": "S-1",
                        "terminal_id": "T-1",
                        "occurred_at": _TS_ISO,
                        "payload": {"account_id": acc_live, "points": 50, "mode": "online"},
                    }
                ]
            },
        )
        assert frozen_online.status_code == 409
        assert frozen_online.json()["error_code"] == "INSUFFICIENT_FUNDS"

        # Repay 300 (balance -> +100, unfrozen) -> online burn 50 now succeeds
        await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "loyalty_earn",
                        "store_id": "S-1",
                        "terminal_id": "T-1",
                        "occurred_at": _TS_ISO,
                        "payload": {"account_id": acc_live, "points": 300},
                    },
                    {
                        "event_id": str(uuid4()),
                        "event_type": "loyalty_burn",
                        "store_id": "S-1",
                        "terminal_id": "T-1",
                        "occurred_at": _TS_ISO,
                        "payload": {"account_id": acc_live, "points": 50, "mode": "online"},
                    },
                ]
            },
        )
        final_acc = (await client.get(f"/loyalty/{acc_live}")).json()
        assert final_acc["balance"] == 50
        assert final_acc["burn_frozen"] is False

        snap_loy = (await client.post("/admin/snapshot")).json()
        reb_loy = (await client.post("/admin/rebuild", json={"use_snapshots": False})).json()
        assert (
            reb_loy["projection_hashes"]["loyalty_sha256"]
            == snap_loy["projection_hashes"]["loyalty_sha256"]
        )


# ---------------------------------------------------------------------------
# 5. Return & void permutations + concurrent ASGI return/void races
# ---------------------------------------------------------------------------


async def test_chaos_return_and_void_permutations_and_concurrent_races() -> None:
    # Arrange
    app, _ = _make_asgi_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # 5a. Over-return on seen sale
        s1 = str(uuid4())
        r_over = str(uuid4())
        await client.post(
            "/events/batch",
            json={
                "events": [
                    _sale_payload(s1, "S-RV-1", 1000),
                    {
                        "event_id": r_over,
                        "event_type": "return",
                        "store_id": "S-RV-1",
                        "terminal_id": "T-1",
                        "occurred_at": _TS_ISO,
                        "payload": {"sale_id": s1, "amount_minor": 1200},
                    },
                ]
            },
        )
        assert (await client.get("/stores/S-RV-1/totals")).json()["totals"][0][
            "net_total_minor"
        ] == 1000

        # 5b. Multiple orphan returns: deterministic UUID sort -> partial fit + excess quarantine
        s2 = str(uuid4())
        ret_ids = sorted([str(uuid4()), str(uuid4()), str(uuid4())])
        orphan_events = [
            {
                "event_id": rid,
                "event_type": "return",
                "store_id": "S-RV-2",
                "terminal_id": "T-1",
                "occurred_at": _TS_ISO,
                "payload": {"sale_id": s2, "amount_minor": amt},
            }
            for rid, amt in zip(ret_ids, [400, 500, 300], strict=True)
        ]
        await client.post("/events/batch", json={"events": orphan_events})
        sale_res = await client.post(
            "/events/batch", json={"events": [_sale_payload(s2, "S-RV-2", 1000)]}
        )
        assert sale_res.json()["deferred_quarantined"] == 1
        assert (await client.get("/stores/S-RV-2/parked-returns")).json() == []
        assert (await client.get("/stores/S-RV-2/totals")).json()["totals"][0][
            "net_total_minor"
        ] == 100

        # 5c. Return on voided sale (immediate + pre-arrival tombstone) & void after partial return
        s3 = str(uuid4())
        await client.post(
            "/events/batch",
            json={
                "events": [
                    _sale_payload(s3, "S-RV-3", 1000),
                    {
                        "event_id": str(uuid4()),
                        "event_type": "return",
                        "store_id": "S-RV-3",
                        "terminal_id": "T-1",
                        "occurred_at": _TS_ISO,
                        "payload": {"sale_id": s3, "amount_minor": 300},
                    },
                    {
                        "event_id": str(uuid4()),
                        "event_type": "void",
                        "store_id": "S-RV-3",
                        "terminal_id": "T-1",
                        "occurred_at": _TS_ISO,
                        "payload": {"sale_id": s3},
                    },
                ]
            },
        )
        ret_after_void = await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "return",
                        "store_id": "S-RV-3",
                        "terminal_id": "T-1",
                        "occurred_at": _TS_ISO,
                        "payload": {"sale_id": s3, "amount_minor": 100},
                    }
                ]
            },
        )
        assert ret_after_void.json()["quarantined"] == 1
        t3 = (await client.get("/stores/S-RV-3/totals")).json()["totals"][0]
        assert t3["gross_sales_minor"] == 1000
        assert t3["returns_minor"] == 300
        assert t3["voids_minor"] == 700
        assert t3["net_total_minor"] == 0

        # Pre-arrival void tombstone -> return quarantined
        s4 = str(uuid4())
        r_tomb = str(uuid4())
        await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "void",
                        "store_id": "S-RV-4",
                        "terminal_id": "T-1",
                        "occurred_at": _TS_ISO,
                        "payload": {"sale_id": s4},
                    },
                    {
                        "event_id": r_tomb,
                        "event_type": "return",
                        "store_id": "S-RV-4",
                        "terminal_id": "T-1",
                        "occurred_at": _TS_ISO,
                        "payload": {"sale_id": s4, "amount_minor": 250},
                    },
                ]
            },
        )
        q4 = await client.get("/reconciliation/quarantine?store_id=S-RV-4")
        assert q4.json()[0]["reason_code"] == str(QuarantineReason.RETURN_ON_VOIDED_SALE)

        # 5d. Concurrent ASGI return/void race on a 1000 sale
        s5 = str(uuid4())
        await client.post("/events/batch", json={"events": [_sale_payload(s5, "S-RV-RACE", 1000)]})

        async def send_ret(amt: int) -> dict[str, Any]:
            resp = await client.post(
                "/events/batch",
                json={
                    "events": [
                        {
                            "event_id": str(uuid4()),
                            "event_type": "return",
                            "store_id": "S-RV-RACE",
                            "terminal_id": "T-1",
                            "occurred_at": _TS_ISO,
                            "payload": {"sale_id": s5, "amount_minor": amt},
                        }
                    ]
                },
            )
            return cast(dict[str, Any], resp.json())

        async def send_void() -> dict[str, Any]:
            resp = await client.post(
                "/events/batch",
                json={
                    "events": [
                        {
                            "event_id": str(uuid4()),
                            "event_type": "void",
                            "store_id": "S-RV-RACE",
                            "terminal_id": "T-1",
                            "occurred_at": _TS_ISO,
                            "payload": {"sale_id": s5},
                        }
                    ]
                },
            )
            return cast(dict[str, Any], resp.json())

        await asyncio.gather(send_ret(600), send_ret(600), send_void())
        t_race = (await client.get("/stores/S-RV-RACE/totals")).json()["totals"][0]
        assert t_race["net_total_minor"] == 0
        assert t_race["returns_minor"] + t_race["voids_minor"] == 1000


# ---------------------------------------------------------------------------
# 6. Simultaneous day-close / late-ingest race & consecutive closed days
# ---------------------------------------------------------------------------


class _FakeDayCloseCursor:
    def __init__(self, rows: list[tuple[Any, ...]] | None = None) -> None:
        self._rows = rows or []

    async def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    async def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _DayCloseRaceStubConn:
    """PG boundary stub simulating consecutive closed days and concurrent effective-day close."""

    def __init__(self, closed_days: set[date], race_close_on: date | None = None) -> None:
        self.closed_days = set(closed_days)
        self.race_close_on = race_close_on
        self.for_update_checks: list[date] = []
        self.booked_adjustment: tuple[date, date, int] | None = None

    async def execute(self, sql: str, params: Any = None) -> _FakeDayCloseCursor:
        s = " ".join(sql.split())
        if s.startswith("SELECT is_closed FROM store_daily_totals"):
            day = cast(date, params[1])
            self.for_update_checks.append(day)
            # Simulate concurrent day-close sealing race_close_on before FOR UPDATE returns
            if self.race_close_on is not None and day == self.race_close_on:
                self.closed_days.add(day)
                self.race_close_on = None
            return _FakeDayCloseCursor([(day in self.closed_days,)])
        if s.startswith("SELECT business_day FROM store_daily_totals"):
            orig = cast(date, params[1])
            rows = [(d,) for d in sorted(self.closed_days) if d > orig]
            return _FakeDayCloseCursor(rows)
        if s.startswith("INSERT INTO day_adjustments"):
            self.booked_adjustment = (cast(date, params[1]), cast(date, params[2]), int(params[4]))
        return _FakeDayCloseCursor()


async def test_chaos_consecutive_closed_days_and_day_close_race() -> None:
    # Arrange: close 3 consecutive days (Dec 7, 8, 9) via ASGI, then post late sale for Dec 7
    app, _ = _make_asgi_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        for d in ("2026-12-07", "2026-12-08", "2026-12-09"):
            resp = await client.post("/days/close", json={"store_id": "S-DC", "business_day": d})
            assert resp.status_code == 200
            assert resp.json()["newly_closed"] is True

        late_resp = await client.post(
            "/events/batch",
            json={
                "events": [
                    _sale_payload(str(uuid4()), "S-DC", 650, business_day="2026-12-07"),
                ]
            },
        )
        assert late_resp.status_code == 200
        adjs = (await client.get("/stores/S-DC/adjustments")).json()
        assert len(adjs) == 1
        assert adjs[0]["original_business_day"] == "2026-12-07"
        assert adjs[0]["effective_business_day"] == "2026-12-10"
        assert adjs[0]["delta_minor"] == 650

        # Concurrent day-close vs late-ingest race via ASGI
        async def close_race() -> None:
            await client.post("/days/close", json={"store_id": "S-RACE-DC", "business_day": _DAY})

        async def ingest_race() -> None:
            await client.post(
                "/events/batch",
                json={"events": [_sale_payload(str(uuid4()), "S-RACE-DC", 900)]},
            )

        await asyncio.gather(close_race(), ingest_race())
        totals = (await client.get("/stores/S-RACE-DC/totals")).json()["totals"]
        assert sum(t["net_total_minor"] for t in totals) == 900

    # PG boundary stub: _find_next_open_day + FOR UPDATE re-check loop on concurrent closure
    stub = _DayCloseRaceStubConn(
        closed_days={date(2026, 12, 7), date(2026, 12, 8)},
        race_close_on=date(2026, 12, 9),
    )
    conn = cast(Any, stub)
    next_open = await _find_next_open_day(conn, "S-PG", date(2026, 12, 7))
    assert next_open == date(2026, 12, 9)

    ev = LedgerEvent(uuid4(), EventType.SALE, "S-PG", "T-1", _TS, date(2026, 12, 7), {})
    await _book_delta_safe(conn, ev, date(2026, 12, 7), "sale", 500)
    assert stub.for_update_checks == [date(2026, 12, 7), date(2026, 12, 9), date(2026, 12, 10)]
    assert stub.booked_adjustment == (date(2026, 12, 10), date(2026, 12, 7), 500)


# ---------------------------------------------------------------------------
# 7. Simulated process/connection kill mid-transaction (kill -9 equivalent)
# ---------------------------------------------------------------------------


@dataclass
class _TransactionalPgState:
    events: list[UUID] = field(default_factory=list)
    totals: dict[str, int] = field(default_factory=dict)


class _KillMidTxConnection:
    """PG connection stub that executes transactional rollback when killed mid-batch."""

    def __init__(self, state_ref: list[_TransactionalPgState], fail_on_sql: str) -> None:
        self._state_ref = state_ref
        self._fail_on_sql = fail_on_sql
        self.rolled_back = False

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[None]:
        snap = copy.deepcopy(self._state_ref[0])
        try:
            yield
        except Exception:
            self._state_ref[0] = snap
            self.rolled_back = True
            raise

    async def execute(self, sql: str, params: Any = None) -> _FakeDayCloseCursor:
        s = " ".join(sql.split())
        if self._fail_on_sql in s:
            raise OperationalError("server closed the connection unexpectedly (kill -9)")
        if s.startswith("INSERT INTO events"):
            out: list[tuple[Any, ...]] = []
            for idx, ev_id in enumerate(params[0]):
                self._state_ref[0].events.append(ev_id)
                out.append((ev_id, idx + 1))
            return _FakeDayCloseCursor(out)
        if s.startswith("INSERT INTO store_daily_totals"):
            self._state_ref[0].totals.setdefault(params[0], 0)
            return _FakeDayCloseCursor()
        if s.startswith("SELECT is_closed FROM store_daily_totals"):
            return _FakeDayCloseCursor([(False,)])
        return _FakeDayCloseCursor()


class _KillMidTxPool:
    def __init__(self, conn: _KillMidTxConnection) -> None:
        self._conn = conn

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[_KillMidTxConnection]:
        yield self._conn


async def test_chaos_simulated_kill_mid_transaction_rolls_back_completely() -> None:
    # Arrange 1: PG boundary connection kill during store_daily_totals update
    state_ref = [_TransactionalPgState()]
    kill_conn = _KillMidTxConnection(state_ref, fail_on_sql="UPDATE store_daily_totals")
    pg_repo = PostgresLedgerRepository(
        pool=cast(AsyncConnectionPool, _KillMidTxPool(kill_conn)),
        config=LedgerConfig(),
    )
    bday = date(2026, 12, 8)
    ev1 = LedgerEvent(uuid4(), EventType.SALE, "S-KILL", "T-1", _TS, bday, {"amount_minor": 1000})
    ev2 = LedgerEvent(uuid4(), EventType.SALE, "S-KILL", "T-1", _TS, bday, {"amount_minor": 500})

    # Act & Assert 1: PG raises OperationalError and rolls back staged event insert
    with pytest.raises(OperationalError):
        await pg_repo.ingest_batch([ev1, ev2])
    assert kill_conn.rolled_back is True
    assert state_ref[0].events == []
    assert state_ref[0].totals == {}

    # Arrange 2: InMemoryLedgerRepository staged error mid-batch rolls back cleanly
    mem_repo = InMemoryLedgerRepository(LedgerConfig())
    bad_ev = LedgerEvent(
        uuid4(), EventType.SALE, "S-KILL-MEM", "T-1", _TS, bday, {"amount_minor": -10}
    )

    # Act & Assert 2: valid ev1 followed by bad_ev -> full rollback (0 events, 0 totals)
    with pytest.raises(Exception, match="positive"):
        await mem_repo.ingest_batch([ev1, bad_ev])
    totals = (await mem_repo.list_totals()).totals
    assert totals == []
    assert (await mem_repo.ingest_batch([])).max_ingest_seq == 0


# ---------------------------------------------------------------------------
# 8. Retry after unknown commit result (server commits, HTTP response dropped)
# ---------------------------------------------------------------------------


class _DropResponseAfterCommitRepo(InMemoryLedgerRepository):
    """Repository wrapper committing normally then simulating a dropped HTTP response once."""

    def __init__(self, config: LedgerConfig | None = None) -> None:
        super().__init__(config)
        self.drop_next_ingest = True

    async def ingest_batch(self, events: list[LedgerEvent]) -> BatchIngestResult:
        res = await super().ingest_batch(events)
        if self.drop_next_ingest:
            self.drop_next_ingest = False
            raise ConnectionResetError("TCP reset after commit before HTTP 200")
        return res


async def test_chaos_retry_after_unknown_commit_result_is_idempotent() -> None:
    # Arrange
    settings = Settings(replica_id="api-drop")
    repo = _DropResponseAfterCommitRepo(settings.to_ledger_config())
    app = create_app(settings=settings, repo=repo)
    app.state.settings = settings
    app.state.repo = repo
    transport = httpx.ASGITransport(app=app, raise_app_exceptions=True)
    batch = [
        _sale_payload(str(uuid4()), "S-DROP", 1000),
        _sale_payload(str(uuid4()), "S-DROP", 2500),
        _sale_payload(str(uuid4()), "S-DROP", 500),
    ]

    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        # Act 1: initial upload commits on server, then connection drops before response
        with pytest.raises(ConnectionResetError):
            await client.post("/events/batch", json={"events": batch})

        # Act 2: client retries exact same batch
        retry_resp = await client.post("/events/batch", json={"events": batch})

        # Assert: zero new accepts, all duplicates, totals strictly unchanged (4000)
        assert retry_resp.status_code == 200
        body = retry_resp.json()
        assert body["accepted"] == 0
        assert body["duplicates"] == 3
        assert body["quarantined"] == 0
        totals = (await client.get("/stores/S-DROP/totals")).json()["totals"]
        assert len(totals) == 1
        assert totals[0]["net_total_minor"] == 4000


# ---------------------------------------------------------------------------
# 9. Concurrent rebuild during active batch ingestion
# ---------------------------------------------------------------------------


async def test_chaos_concurrent_rebuild_during_active_batch_ingestion() -> None:
    # Arrange
    app, repo = _make_asgi_app()
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        batch_count = 12
        amount_per_sale = 250

        async def ingest_worker(idx: int) -> int:
            resp = await client.post(
                "/events/batch",
                json={"events": [_sale_payload(str(uuid4()), "S-REB-LIVE", amount_per_sale)]},
            )
            assert resp.status_code == 200
            return idx

        async def rebuild_worker() -> dict[str, Any]:
            await asyncio.sleep(0)
            resp = await client.post("/admin/rebuild", json={"use_snapshots": False})
            assert resp.status_code == 200
            return cast(dict[str, Any], resp.json())

        # Act: run concurrent batch ingestion alongside rebuild
        rebuild_task = asyncio.create_task(rebuild_worker())
        await asyncio.gather(
            *(ingest_worker(i) for i in range(batch_count)),
            rebuild_task,
        )
        rebuild_mid = await rebuild_task
        assert rebuild_mid["aggregate_sha256"]

        # Final post-quiescent rebuild must match live state and preserve all 12 events
        totals_out = (await client.get("/stores/S-REB-LIVE/totals?include_checksum=true")).json()
        final_reb = (await client.post("/admin/rebuild", json={"use_snapshots": False})).json()
        snap_out = (await client.post("/admin/snapshot")).json()

        # Assert: zero committed events lost & checksums match
        assert totals_out["totals"][0]["net_total_minor"] == batch_count * amount_per_sale
        assert final_reb["totals_sha256"] == totals_out["totals_sha256"]
        assert final_reb["aggregate_sha256"] == snap_out["aggregate_sha256"]
        assert (await repo.list_totals(TotalsQuery(store_id="S-REB-LIVE"))).totals[
            0
        ].gross_sales_minor == 3000

    # PG lock boundary check: ingest_batch_pg acquires shared LOCK_NS_REBUILD before entity locks
    calls: list[tuple[str, Any]] = []
    ev_trace = LedgerEvent(uuid4(), EventType.SALE, "S-LOCK", "T-1", _TS, date(2026, 12, 8), {})

    class _LockTraceConn:
        async def execute(self, sql: str, params: Any = None) -> _FakeDayCloseCursor:
            s = " ".join(sql.split())
            calls.append((s, params))
            if s.startswith("INSERT INTO events"):
                return _FakeDayCloseCursor([(ev_trace.event_id, 1)])
            return _FakeDayCloseCursor([])

    with pytest.raises(Exception, match="requires integer amount_minor"):
        await ingest_batch_pg(cast(Any, _LockTraceConn()), [ev_trace], LedgerConfig())
    assert "pg_advisory_xact_lock_shared" in calls[0][0]
    assert calls[0][1] == (LOCK_NS_REBUILD, 1)
