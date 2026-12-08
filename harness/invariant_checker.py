"""End-to-end Definition-of-Done and Level-3 invariant verification suite."""

import random
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import httpx

from harness.generator import GeneratedWorkload, generate_100k_workload
from harness.load_runner import (
    LoadRunMetrics,
    run_concurrent_ingest_and_reads,
    run_online_gift_card_race,
)
from harness.mock_terminals import simulate_40_offline_gift_cards


@dataclass(frozen=True, slots=True)
class HarnessSummary:
    """Aggregated verification report across all DoD and Level-3 checks."""

    load_metrics: LoadRunMetrics
    oracle_mismatches: int
    closed_day_mutations: int
    missing_adjustments: int
    online_race_ok: int
    online_race_conflicts: int
    online_final_balance: int
    offline_cards_tested: int
    offline_max_overspend: int
    offline_unflagged_overspends: int
    loyalty_converged_balance: int
    loyalty_burn_frozen: bool
    loyalty_fraud_flagged: bool
    sha_before: str
    sha_after_full: str
    sha_after_snapshot: str
    full_rebuild_ms: float
    snapshot_rebuild_ms: float


async def _verify_day_close_and_totals(
    client: httpx.AsyncClient,
    workload: GeneratedWorkload,
) -> tuple[int, int, int, str]:
    """Close target days, capture snapshot, upload post-close events, verify oracle parity."""
    for store_id, bday in workload.closed_store_days:
        close_resp = await client.post(
            "/days/close",
            json={"store_id": store_id, "business_day": bday.isoformat()},
            timeout=15.0,
        )
        close_resp.raise_for_status()

    snap_resp = await client.post("/admin/snapshot", timeout=30.0)
    snap_resp.raise_for_status()

    before_totals_resp = await client.get("/totals", timeout=30.0)
    before_totals_resp.raise_for_status()
    closed_snapshot = {
        (r["store_id"], r["business_day"]): int(r["net_total_minor"])
        for r in before_totals_resp.json()["totals"]
        if (r["store_id"], r["business_day"])
        in {(s, d.isoformat()) for s, d in workload.closed_store_days}
    }

    for late_batch in workload.post_close_batches:
        resp = await client.post("/events/batch", json={"events": late_batch}, timeout=30.0)
        resp.raise_for_status()

    after_totals_resp = await client.get("/totals", timeout=30.0)
    after_totals_resp.raise_for_status()
    after_payload = after_totals_resp.json()
    actual_map = {
        (r["store_id"], r["business_day"]): int(r["net_total_minor"])
        for r in after_payload["totals"]
    }

    closed_mutations = sum(
        1 for key, old_val in closed_snapshot.items() if actual_map.get(key) != old_val
    )
    mismatches = 0
    for key, expected_val in workload.oracle_net_totals.items():
        if actual_map.get(key, 0) != expected_val:
            mismatches += 1

    missing_adj = 0
    for store_id, _eff, orig, delta in workload.oracle_adjustments:
        adj_resp = await client.get(f"/stores/{store_id}/adjustments", timeout=15.0)
        adj_resp.raise_for_status()
        found = any(
            a["original_business_day"] == orig and int(a["delta_minor"]) == delta
            for a in adj_resp.json()
        )
        if not found:
            missing_adj += 1

    return mismatches, closed_mutations, missing_adj, str(after_payload["totals_sha256"])


async def _verify_offline_gift_cards(client: httpx.AsyncClient) -> tuple[int, int, int]:
    """Verify 40 offline gift cards across 2-5 offline stores stay bounded and flagged."""
    scenarios = simulate_40_offline_gift_cards()
    all_events: list[dict[str, Any]] = []
    for sc in scenarios:
        c_resp = await client.post(
            "/gift-cards",
            json={
                "card_id": sc.card_id,
                "balance_minor": sc.initial_balance_minor,
                "max_offline_overspend_minor": sc.max_offline_overspend_minor,
                "per_store_offline_cap_minor": sc.per_store_offline_cap_minor,
            },
            timeout=15.0,
        )
        c_resp.raise_for_status()
        if sc.leased_store is not None:
            l_resp = await client.post(
                f"/gift-cards/{sc.card_id}/leases",
                json={"store_id": sc.leased_store, "leased_minor": sc.leased_minor},
                timeout=15.0,
            )
            l_resp.raise_for_status()
        all_events.extend(sc.events)

    for i in range(0, len(all_events), 50):
        resp = await client.post(
            "/events/batch", json={"events": all_events[i : i + 50]}, timeout=30.0
        )
        resp.raise_for_status()

    overspends_resp = await client.get("/gift-cards/overspends", timeout=15.0)
    overspends_resp.raise_for_status()
    logged_cards = {o["card_id"] for o in overspends_resp.json()}

    max_over = 0
    unflagged = 0
    for sc in scenarios:
        card_resp = await client.get(f"/gift-cards/{sc.card_id}", timeout=15.0)
        card_resp.raise_for_status()
        card = card_resp.json()
        over_val = int(card["overspend_minor"])
        assert (
            over_val <= sc.max_offline_overspend_minor
        ), f"{sc.card_id} exceeded hard bound: {over_val} > {sc.max_offline_overspend_minor}"
        assert over_val == sc.expected_overspend_minor
        max_over = max(max_over, over_val)
        if over_val > 0 and (not card["flagged_overspend"] or sc.card_id not in logged_cards):
            unflagged += 1

    return len(scenarios), max_over, unflagged


async def _verify_loyalty_convergence(client: httpx.AsyncClient) -> tuple[int, bool, bool]:
    """Verify multi-store loyalty convergence across 3 shuffled arrival orders and freeze policy."""
    rng = random.Random(99)
    now = datetime(2026, 12, 7, 16, 0, tzinfo=UTC).isoformat()
    base_ops = [
        ("loyalty_earn", "S-001", 500),
        ("loyalty_burn", "S-002", 300),
        ("loyalty_burn", "S-003", 300),
        ("loyalty_burn", "S-004", 500),
    ]
    balances: list[int] = []
    frozen_flags: list[bool] = []
    fraud_flags: list[bool] = []

    for order_idx in range(3):
        acc_id = f"ACC-CONV-{order_idx}"
        ops = list(base_ops)
        rng.shuffle(ops)
        batch = [
            {
                "event_id": str(uuid4()),
                "event_type": etype,
                "store_id": store_id,
                "terminal_id": "T-1",
                "occurred_at": now,
                "business_day": "2026-12-07",
                "payload": {"account_id": acc_id, "points": pts},
            }
            for etype, store_id, pts in ops
        ]
        r = await client.post("/events/batch", json={"events": batch}, timeout=15.0)
        r.raise_for_status()
        acc_resp = await client.get(f"/loyalty/{acc_id}", timeout=15.0)
        acc_resp.raise_for_status()
        data = acc_resp.json()
        balances.append(int(data["balance"]))
        frozen_flags.append(bool(data["burn_frozen"]))
        fraud_flags.append(bool(data["fraud_flagged"]))

    assert len(set(balances)) == 1, f"Loyalty balances diverged: {balances}"
    assert balances[0] == -600
    assert all(frozen_flags)
    assert all(fraud_flags)
    return balances[0], all(frozen_flags), all(fraud_flags)


async def run_full_invariant_suite(base_url: str, target_events: int = 100_000) -> HarnessSummary:
    """Execute the full live harness verification suite and assert every DoD invariant."""
    workload = generate_100k_workload(target_events=target_events)
    async with httpx.AsyncClient(base_url=base_url) as client:
        load_metrics = await run_concurrent_ingest_and_reads(
            client, workload.batches, workload.sentinel_batches, target_read_rps=50
        )
        mismatches, closed_mutations, missing_adj, sha_before = await _verify_day_close_and_totals(
            client, workload
        )
        race_ok, race_conf, race_bal = await run_online_gift_card_race(client)
        off_count, off_max, off_unflagged = await _verify_offline_gift_cards(client)
        loy_bal, loy_frozen, loy_fraud = await _verify_loyalty_convergence(client)

        snap_final = await client.post("/admin/snapshot", timeout=30.0)
        snap_final.raise_for_status()

        reb_snap = await client.post("/admin/rebuild", json={"use_snapshots": True}, timeout=120.0)
        reb_snap.raise_for_status()
        reb_snap_data = reb_snap.json()

        reb_full = await client.post("/admin/rebuild", json={"use_snapshots": False}, timeout=120.0)
        reb_full.raise_for_status()
        reb_full_data = reb_full.json()

        after_totals = await client.get("/totals", timeout=30.0)
        after_totals.raise_for_status()
        sha_live_after = str(after_totals.json()["totals_sha256"])

        assert load_metrics.partial_batches_observed == 0
        assert load_metrics.achieved_read_rps >= 40.0
        assert mismatches == 0
        assert closed_mutations == 0
        assert missing_adj == 0
        assert race_ok == 1
        assert race_conf == 19
        assert race_bal == 1000
        assert off_unflagged == 0
        assert (
            sha_before
            == reb_snap_data["totals_sha256"]
            == reb_full_data["totals_sha256"]
            == sha_live_after
        )

        return HarnessSummary(
            load_metrics=load_metrics,
            oracle_mismatches=mismatches,
            closed_day_mutations=closed_mutations,
            missing_adjustments=missing_adj,
            online_race_ok=race_ok,
            online_race_conflicts=race_conf,
            online_final_balance=race_bal,
            offline_cards_tested=off_count,
            offline_max_overspend=off_max,
            offline_unflagged_overspends=off_unflagged,
            loyalty_converged_balance=loy_bal,
            loyalty_burn_frozen=loy_frozen,
            loyalty_fraud_flagged=loy_fraud,
            sha_before=sha_before,
            sha_after_full=str(reb_full_data["totals_sha256"]),
            sha_after_snapshot=str(reb_snap_data["totals_sha256"]),
            full_rebuild_ms=float(reb_full_data["elapsed_ms"]),
            snapshot_rebuild_ms=float(reb_snap_data["elapsed_ms"]),
        )
