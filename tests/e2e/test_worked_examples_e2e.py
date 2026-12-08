"""End-to-end tests exercising all 8 Page-6 worked examples across Nginx -> api-1/api-2."""

import asyncio
import os
from datetime import UTC, datetime
from uuid import uuid4

import httpx
import pytest

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(
        os.getenv("POS_LEDGER_RUN_LIVE_TESTS") != "1",
        reason="Set POS_LEDGER_RUN_LIVE_TESTS=1 with running Docker stack to execute E2E tests",
    ),
]


def _base_url() -> str:
    return os.getenv("BASE_URL", "http://127.0.0.1:8080")


def _admin_headers() -> dict[str, str]:
    token = os.getenv("ADMIN_API_TOKEN", "")
    return {"X-Admin-Token": token} if token else {}


async def test_both_replicas_serve_health_and_all_worked_examples_pass() -> None:
    headers = _admin_headers()
    async with httpx.AsyncClient(base_url=_base_url(), timeout=15.0, trust_env=False) as client:
        # 0. Verify both api-1 and api-2 respond via Nginx round-robin
        seen_replicas: set[str] = set()
        for _ in range(12):
            hr = await client.get("/health")
            assert hr.status_code == 200
            body = hr.json()
            assert body["status"] == "ok"
            seen_replicas.add(str(body["replica_id"]))
        assert seen_replicas == {"api-1", "api-2"}

        tag = uuid4().hex[:6]
        mon = "2026-12-07"
        mon_ts = datetime(2026, 12, 7, 15, 0, tzinfo=UTC).isoformat()

        # 1. Duplicate event ($12.50 arrives 3 times -> +1250)
        s_dup = f"E2E-DUP-{tag}"
        dup_id = str(uuid4())
        dup_ev = {
            "event_id": dup_id,
            "event_type": "sale",
            "store_id": s_dup,
            "terminal_id": "T-1",
            "occurred_at": mon_ts,
            "business_day": mon,
            "payload": {"sale_id": dup_id, "amount_minor": 1250},
        }
        for _ in range(3):
            r = await client.post("/events/batch", json={"events": [dup_ev]})
            assert r.status_code == 200
        t_dup = (await client.get(f"/stores/{s_dup}/totals")).json()["totals"]
        assert t_dup[0]["net_total_minor"] == 1250

        # 2. Out-of-order void before sale -> net 0
        s_void = f"E2E-VOID-{tag}"
        sale_v = str(uuid4())
        await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "void",
                        "store_id": s_void,
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "business_day": mon,
                        "payload": {"sale_id": sale_v},
                    }
                ]
            },
        )
        await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": sale_v,
                        "event_type": "sale",
                        "store_id": s_void,
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "business_day": mon,
                        "payload": {"sale_id": sale_v, "amount_minor": 3000},
                    }
                ]
            },
        )
        t_void = (await client.get(f"/stores/{s_void}/totals")).json()["totals"]
        assert t_void[0]["net_total_minor"] == 0

        # 3. Orphan return parked then resolved when sale arrives
        s_ret = f"E2E-RET-{tag}"
        sale_r = str(uuid4())
        await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "return",
                        "store_id": s_ret,
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "business_day": mon,
                        "payload": {"sale_id": sale_r, "amount_minor": 400},
                    }
                ]
            },
        )
        assert len((await client.get(f"/stores/{s_ret}/parked-returns")).json()) == 1
        await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": sale_r,
                        "event_type": "sale",
                        "store_id": s_ret,
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "business_day": mon,
                        "payload": {"sale_id": sale_r, "amount_minor": 1500},
                    }
                ]
            },
        )
        assert (await client.get(f"/stores/{s_ret}/parked-returns")).json() == []
        assert (await client.get(f"/stores/{s_ret}/totals")).json()["totals"][0][
            "net_total_minor"
        ] == 1100

        # 4. Day close + late $4.50 event -> Monday unchanged, +450 adjustment on Tuesday
        s_dc = f"E2E-DC-{tag}"
        s_dc_id = str(uuid4())
        await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": s_dc_id,
                        "event_type": "sale",
                        "store_id": s_dc,
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "business_day": mon,
                        "payload": {"sale_id": s_dc_id, "amount_minor": 1000},
                    }
                ]
            },
        )
        await client.post(
            "/days/close", json={"store_id": s_dc, "business_day": mon}, headers=headers
        )
        late_id = str(uuid4())
        await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": late_id,
                        "event_type": "sale",
                        "store_id": s_dc,
                        "terminal_id": "T-1",
                        "occurred_at": datetime(2026, 12, 7, 21, 0, tzinfo=UTC).isoformat(),
                        "business_day": mon,
                        "payload": {"sale_id": late_id, "amount_minor": 450},
                    }
                ]
            },
        )
        dc_totals = {
            r["business_day"]: r["net_total_minor"]
            for r in (await client.get(f"/stores/{s_dc}/totals")).json()["totals"]
        }
        assert dc_totals[mon] == 1000
        assert dc_totals["2026-12-08"] == 450
        adjs = (await client.get(f"/stores/{s_dc}/adjustments")).json()
        assert adjs[0]["original_business_day"] == mon
        assert adjs[0]["delta_minor"] == 450

        # 5. Gift card offline:
        # (a) leased store S-X ($25) + 2 unleased fallback stores S-Y & S-Z ($4 each = C_fallback)
        #     -> $33 total on $30 card => $3 overspend flagged & logged (within H_c = $20)
        # (b) unleased store S-EXCESS submits $15 (> C_fallback = $4) -> quarantined, zero mutation
        gc_off = f"GC-E2E-OFF-{tag}"
        await client.post(
            "/gift-cards",
            json={
                "card_id": gc_off,
                "balance_minor": 3000,
                "max_offline_overspend_minor": 2000,
                "per_store_offline_cap_minor": 2500,
            },
            headers=headers,
        )
        lease_resp = await client.post(
            f"/gift-cards/{gc_off}/leases",
            json={"store_id": f"S-X-{tag}", "leased_minor": 2500},
            headers=headers,
        )
        assert lease_resp.status_code == 200
        pol_sx = (
            await client.get(f"/gift-cards/{gc_off}/offline-policy?store_id=S-X-{tag}")
        ).json()
        excess_ev_id = str(uuid4())
        off_batch = await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "giftcard_redeem",
                        "store_id": f"S-X-{tag}",
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "business_day": mon,
                        "payload": {
                            "card_id": gc_off,
                            "amount_minor": 2500,
                            "mode": "offline",
                            "lease_id": pol_sx["lease_id"],
                        },
                    },
                    {
                        "event_id": str(uuid4()),
                        "event_type": "giftcard_redeem",
                        "store_id": f"S-Y-{tag}",
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "business_day": mon,
                        "payload": {
                            "card_id": gc_off,
                            "amount_minor": 400,
                            "mode": "offline",
                            "auth_epoch": 0,
                        },
                    },
                    {
                        "event_id": str(uuid4()),
                        "event_type": "giftcard_redeem",
                        "store_id": f"S-Z-{tag}",
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "business_day": mon,
                        "payload": {
                            "card_id": gc_off,
                            "amount_minor": 400,
                            "mode": "offline",
                            "auth_epoch": 0,
                        },
                    },
                    {
                        "event_id": excess_ev_id,
                        "event_type": "giftcard_redeem",
                        "store_id": f"S-EXCESS-{tag}",
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "business_day": mon,
                        "payload": {
                            "card_id": gc_off,
                            "amount_minor": 1500,
                            "mode": "offline",
                            "auth_epoch": 0,
                        },
                    },
                ]
            },
        )
        assert off_batch.status_code == 200
        off_batch_body = off_batch.json()
        assert off_batch_body["accepted"] == 3
        assert off_batch_body["quarantined"] == 1

        gc_off_state = (await client.get(f"/gift-cards/{gc_off}")).json()
        assert gc_off_state["balance_minor"] == -300
        assert gc_off_state["overspend_minor"] == 300
        assert gc_off_state["flagged_overspend"] is True

        overspends = (await client.get("/gift-cards/overspends", headers=headers)).json()
        assert any(o["card_id"] == gc_off and o["overspend_minor"] == 300 for o in overspends)

        q_rows = (
            await client.get(
                f"/reconciliation/quarantine?store_id=S-EXCESS-{tag}",
                headers=headers,
            )
        ).json()
        assert len(q_rows) == 1
        assert q_rows[0]["event_id"] == excess_ev_id
        assert q_rows[0]["reason_code"] == "GC_EXCEEDS_FALLBACK_ALLOWANCE"

        # 6. Gift card online ($30 balance, two concurrent $20 spends -> 1 succeeds, $10 left)
        gc_on = f"GC-E2E-ON-{tag}"
        await client.post(
            "/gift-cards", json={"card_id": gc_on, "balance_minor": 3000}, headers=headers
        )

        async def redeem_20(i: int) -> int:
            resp = await client.post(
                f"/gift-cards/{gc_on}/redeem",
                json={
                    "event_id": str(uuid4()),
                    "store_id": f"S-ON-{i}",
                    "terminal_id": "T-1",
                    "amount_minor": 2000,
                },
            )
            return resp.status_code

        res_codes = await asyncio.gather(redeem_20(1), redeem_20(2))
        assert sorted(res_codes) == [200, 409]
        assert (await client.get(f"/gift-cards/{gc_on}")).json()["balance_minor"] == 1000

        # 7. Loyalty merge (500 - 300 - 300 = -100, frozen)
        acc_id = f"ACC-E2E-{tag}"
        await client.post(
            "/events/batch",
            json={
                "events": [
                    {
                        "event_id": str(uuid4()),
                        "event_type": "loyalty_burn",
                        "store_id": "S-X",
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "business_day": mon,
                        "payload": {"account_id": acc_id, "points": 300},
                    },
                    {
                        "event_id": str(uuid4()),
                        "event_type": "loyalty_earn",
                        "store_id": "S-HQ",
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "business_day": mon,
                        "payload": {"account_id": acc_id, "points": 500},
                    },
                    {
                        "event_id": str(uuid4()),
                        "event_type": "loyalty_burn",
                        "store_id": "S-Y",
                        "terminal_id": "T-1",
                        "occurred_at": mon_ts,
                        "business_day": mon,
                        "payload": {"account_id": acc_id, "points": 300},
                    },
                ]
            },
        )
        loy = (await client.get(f"/loyalty/{acc_id}")).json()
        assert loy["balance"] == -100
        assert loy["burn_frozen"] is True

        # 8. Rebuild read models -> totals_sha256 and aggregate_sha256 match
        sha_before = (await client.get("/totals/checksum")).json()["totals_sha256"]
        reb = (
            await client.post("/admin/rebuild", json={"use_snapshots": False}, headers=headers)
        ).json()
        assert reb["totals_sha256"] == sha_before
        assert reb["aggregate_sha256"]
        assert "quarantine_sha256" in reb["projection_hashes"]
