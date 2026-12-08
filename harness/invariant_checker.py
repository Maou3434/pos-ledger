"""End-to-end Definition-of-Done and Level-3 invariant verification suite."""

import os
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


def _admin_headers(admin_token: str | None = None) -> dict[str, str]:
    """Return X-Admin-Token header when an admin token is configured."""
    token = admin_token if admin_token is not None else os.getenv("ADMIN_API_TOKEN", "")
    return {"X-Admin-Token": token} if token else {}


async def _fetch_all_totals(
    client: httpx.AsyncClient,
    store_id: str | None = None,
    page_size: int = 200,
    *,
    include_checksum: bool = False,
) -> tuple[list[dict[str, Any]], str]:
    """Keyset-cursor paginate /totals and optionally fetch /totals/checksum."""
    path = "/totals" if store_id is None else f"/stores/{store_id}/totals"
    rows: list[dict[str, Any]] = []
    cursor: str | None = None
    while True:
        params: dict[str, Any] = {"limit": page_size}
        if cursor is not None:
            params["cursor"] = cursor
        resp = await client.get(path, params=params, timeout=30.0)
        resp.raise_for_status()
        payload = resp.json()
        page = list(payload.get("totals", []))
        rows.extend(page)
        next_cursor = payload.get("next_cursor")
        if not next_cursor or not page:
            break
        cursor = str(next_cursor)

    sha = ""
    if include_checksum:
        chk_resp = await client.get("/totals/checksum", timeout=30.0)
        chk_resp.raise_for_status()
        sha = str(chk_resp.json()["totals_sha256"])
    return rows, sha


async def _fetch_all_paginated(
    client: httpx.AsyncClient,
    path: str,
    headers: dict[str, str] | None = None,
    page_size: int = 200,
) -> list[dict[str, Any]]:
    """Paginate any list endpoint supporting limit/offset query parameters."""
    rows: list[dict[str, Any]] = []
    offset = 0
    while True:
        resp = await client.get(
            path,
            params={"limit": page_size, "offset": offset},
            headers=headers or {},
            timeout=30.0,
        )
        resp.raise_for_status()
        page = list(resp.json())
        rows.extend(page)
        if len(page) < page_size:
            return rows
        offset += page_size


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
    quarantined_events_seen: int = 0
    aggregate_sha_full: str = ""
    aggregate_sha_snapshot: str = ""


async def _verify_day_close_and_totals(
    client: httpx.AsyncClient,
    workload: GeneratedWorkload,
    headers: dict[str, str],
) -> tuple[int, int, int, str]:
    """Close target days, capture snapshot, upload post-close events, verify oracle parity."""
    for store_id, bday in workload.closed_store_days:
        close_resp = await client.post(
            "/days/close",
            json={"store_id": store_id, "business_day": bday.isoformat()},
            headers=headers,
            timeout=15.0,
        )
        close_resp.raise_for_status()

    snap_resp = await client.post("/admin/snapshot", headers=headers, timeout=30.0)
    snap_resp.raise_for_status()

    before_rows, _ = await _fetch_all_totals(client)
    closed_snapshot = {
        (r["store_id"], r["business_day"]): int(r["net_total_minor"])
        for r in before_rows
        if (r["store_id"], r["business_day"])
        in {(s, d.isoformat()) for s, d in workload.closed_store_days}
    }

    for late_batch in workload.post_close_batches:
        resp = await client.post("/events/batch", json={"events": late_batch}, timeout=30.0)
        resp.raise_for_status()

    after_rows, after_sha = await _fetch_all_totals(client, include_checksum=True)
    actual_map = {(r["store_id"], r["business_day"]): int(r["net_total_minor"]) for r in after_rows}

    closed_mutations = sum(
        1 for key, old_val in closed_snapshot.items() if actual_map.get(key) != old_val
    )
    mismatches = 0
    for key, expected_val in workload.oracle_net_totals.items():
        if actual_map.get(key, 0) != expected_val:
            mismatches += 1

    missing_adj = 0
    for store_id, _eff, orig, delta in workload.oracle_adjustments:
        adj_rows = await _fetch_all_paginated(client, f"/stores/{store_id}/adjustments")
        found = any(
            a["original_business_day"] == orig and int(a["delta_minor"]) == delta for a in adj_rows
        )
        if not found:
            missing_adj += 1

    return mismatches, closed_mutations, missing_adj, after_sha


async def _verify_offline_gift_cards(
    client: httpx.AsyncClient,
    headers: dict[str, str],
) -> tuple[int, int, int]:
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
            headers=headers,
            timeout=15.0,
        )
        c_resp.raise_for_status()
        if sc.leased_store is not None:
            l_resp = await client.post(
                f"/gift-cards/{sc.card_id}/leases",
                json={"store_id": sc.leased_store, "leased_minor": sc.leased_minor},
                headers=headers,
                timeout=15.0,
            )
            l_resp.raise_for_status()
        all_events.extend(sc.events)

    for i in range(0, len(all_events), 50):
        resp = await client.post(
            "/events/batch", json={"events": all_events[i : i + 50]}, timeout=30.0
        )
        resp.raise_for_status()

    overspends = await _fetch_all_paginated(client, "/gift-cards/overspends", headers=headers)
    logged_cards = {o["card_id"] for o in overspends}

    max_over = 0
    unflagged = 0
    for sc in scenarios:
        card_resp = await client.get(f"/gift-cards/{sc.card_id}", timeout=15.0)
        card_resp.raise_for_status()
        card = card_resp.json()
        over_val = int(card["overspend_minor"])
        limit = sc.max_offline_overspend_minor
        assert over_val <= limit, f"{sc.card_id} exceeded hard bound: {over_val} > {limit}"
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


async def run_full_invariant_suite(
    base_url: str,
    target_events: int = 100_000,
    admin_token: str | None = None,
) -> HarnessSummary:
    """Execute the full live harness verification suite and assert every DoD invariant."""
    workload = generate_100k_workload(target_events=target_events)
    headers = _admin_headers(admin_token)
    async with httpx.AsyncClient(base_url=base_url, trust_env=False) as client:
        load_metrics = await run_concurrent_ingest_and_reads(
            client, workload.batches, workload.sentinel_batches, target_read_rps=50
        )
        mismatches, closed_mutations, missing_adj, sha_before = await _verify_day_close_and_totals(
            client, workload, headers
        )
        race_ok, race_conf, race_bal = await run_online_gift_card_race(client, headers=headers)
        off_count, off_max, off_unflagged = await _verify_offline_gift_cards(client, headers)
        loy_bal, loy_frozen, loy_fraud = await _verify_loyalty_convergence(client)
        quarantined_rows = await _fetch_all_paginated(
            client, "/reconciliation/quarantine", headers=headers
        )

        snap_final = await client.post("/admin/snapshot", headers=headers, timeout=30.0)
        snap_final.raise_for_status()

        reb_snap = await client.post(
            "/admin/rebuild", json={"use_snapshots": True}, headers=headers, timeout=120.0
        )
        reb_snap.raise_for_status()
        reb_snap_data = reb_snap.json()

        reb_full = await client.post(
            "/admin/rebuild", json={"use_snapshots": False}, headers=headers, timeout=120.0
        )
        reb_full.raise_for_status()
        reb_full_data = reb_full.json()

        _, sha_live_after = await _fetch_all_totals(client, include_checksum=True)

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
        assert reb_snap_data.get("aggregate_sha256", "") == reb_full_data.get(
            "aggregate_sha256", ""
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
            quarantined_events_seen=len(quarantined_rows),
            aggregate_sha_full=str(reb_full_data.get("aggregate_sha256", "")),
            aggregate_sha_snapshot=str(reb_snap_data.get("aggregate_sha256", "")),
        )
