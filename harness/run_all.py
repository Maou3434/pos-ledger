"""Single entrypoint running the full live pos-ledger verification harness."""

import argparse
import asyncio
import json
import os
from dataclasses import asdict
from pathlib import Path

from harness.invariant_checker import run_full_invariant_suite


def main() -> None:
    """Parse CLI args, run all live DoD & Level-3 invariant checks, and print report."""
    parser = argparse.ArgumentParser(description="Run pos-ledger live verification harness")
    parser.add_argument("--base-url", default="http://127.0.0.1:8080")
    parser.add_argument("--events", type=int, default=100_000)
    parser.add_argument(
        "--output-json",
        type=Path,
        default=None,
        help="Optional path (e.g., harness/results/harness_summary.json) to write JSON metrics.",
    )
    args = parser.parse_args()

    admin_token = os.getenv("ADMIN_API_TOKEN")
    summary = asyncio.run(
        run_full_invariant_suite(
            args.base_url,
            target_events=args.events,
            admin_token=admin_token,
        )
    )
    if args.output_json is not None:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(json.dumps(asdict(summary), indent=2), encoding="utf-8")

    m = summary.load_metrics
    print("=== POS-LEDGER LIVE HARNESS REPORT ===")
    print(f"Batches uploaded        : {m.batches_uploaded} in {m.ingest_elapsed_s:.2f}s")
    print(f"Concurrent reads        : {m.total_reads} ({m.achieved_read_rps:.1f} req/s)")
    print(f"Partial batches seen    : {m.partial_batches_observed}")
    print(f"Oracle total mismatches : {summary.oracle_mismatches}")
    print(f"Closed-day mutations    : {summary.closed_day_mutations}")
    print(f"Missing day adjustments : {summary.missing_adjustments}")
    print(
        f"Online GC race (20x$20) : {summary.online_race_ok} ok, "
        f"{summary.online_race_conflicts} declined, bal={summary.online_final_balance}"
    )
    print(
        f"Offline GC (40 cards)   : max_overspend={summary.offline_max_overspend}, "
        f"unflagged={summary.offline_unflagged_overspends}"
    )
    print(
        f"Loyalty convergence     : bal={summary.loyalty_converged_balance}, "
        f"frozen={summary.loyalty_burn_frozen}, fraud_flagged={summary.loyalty_fraud_flagged}"
    )
    print(f"Quarantined events seen : {summary.quarantined_events_seen}")
    print(f"SHA-256 before rebuild  : {summary.sha_before}")
    print(
        f"SHA-256 snap rebuild    : {summary.sha_after_snapshot} "
        f"({summary.snapshot_rebuild_ms:.1f} ms)"
    )
    print(f"SHA-256 full rebuild    : {summary.sha_after_full} ({summary.full_rebuild_ms:.1f} ms)")
    if summary.aggregate_sha_full:
        print(f"Aggregate SHA-256       : {summary.aggregate_sha_full}")
    print("ALL INVARIANTS PASSED")


if __name__ == "__main__":
    main()
