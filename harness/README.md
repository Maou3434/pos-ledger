# Verification Harness (`harness/`)

This directory is intentionally kept **separate from application code** (`src/pos_ledger/`). It contains standalone synthetic data generators, offline store/terminal simulators, concurrent load drivers, invariant checkers, and a 10M-event snapshot rebuild benchmark used to verify `pos-ledger` against the P2 Definition of Done and Level-3 criteria against a live PostgreSQL 16 + Docker Compose stack.

## Modules

1. **`generator.py`** — Deterministic synthetic workload generator & independent reference oracle:
   - **100k-event soak pack**: `12%` duplicate events, shuffled arrival across a 48-hour window, `3%` orphan returns (arriving before their referenced sale), pre-arrival voids, and `20` simulated store outages (up to 6 hours).
   - **Marker-day `S-SENTINEL` atomicity batches**: Generates `60` distinct sentinel batches (`marker_day = 2026-01-01 + b_idx days`), each containing `10` events (`9` sales + `1` partial return with batch-unique prime offsets) and exact `(gross_sales_minor, returns_minor, net_total_minor)` expectations per marker day.
2. **`mock_terminals.py`** — Simulates `40` gift cards across `2–5` offline stores with persistent per-`(card_id, store_id, lease_id | fallback_epoch)` spend counters enforcing hybrid escrow leases vs. bounded cumulative fallback caps locally before upload.
3. **`load_runner.py`** — Concurrent ingest + read stress driver:
   - Uploads interleaved main and sentinel batches concurrently while polling `GET /stores/S-SENTINEL/totals?limit=500` at `50+ req/s` and asserting every observed `marker_day` equals either `(0, 0, 0)` (pre-batch) or the exact complete `(expected_gross, expected_returns, expected_net)` tuple (zero partially applied batches).
   - Exercises the `20 × $20` online gift-card race on a `$30` card (`1` success, `19` `409 Conflict` declines, final balance `1000`).
4. **`invariant_checker.py`** — Independent oracle & paginated audit suite:
   - Uses keyset `cursor` pagination on `/totals` (and `GET /totals/checksum` for global hash verification), plus `offset` pagination on `/stores/{id}/adjustments`, `/gift-cards/overspends`, and `/reconciliation/quarantine` so 300+ stores across multiple days are never truncated.
   - Forwards `ADMIN_API_TOKEN` via `X-Admin-Token` header on `/admin/*`, `/reconciliation/*`, `POST /days/close`, `POST /gift-cards`, `POST /gift-cards/{id}/leases`, and `GET /gift-cards/overspends` when configured.
   - Verifies zero oracle net-total mismatches, zero closed-day mutations, zero missing `day_adjustments`, zero unflagged gift-card overspends within `max_offline_overspend_minor` (`H_c`), loyalty PN-counter convergence across 3 shuffled arrival orders, and exact parity of `totals_sha256` and `aggregate_sha256` across live state, snapshot-accelerated rebuild, and full rebuild.
5. **`run_all.py`** & **`benchmark_10m.py`** — Live CLI entrypoints supporting `--output-json` to write reproducible evidence artifacts into `harness/results/`:
   - `benchmark_10m.py` seeds `10,000,000` events (`9.94M` bulk `loyalty_earn` + `10k` pre-snapshot mixed + `50k` tail mixed spanning all 11 read-model tables), builds a complete 7-projection v2 snapshot at `seq = 9,950,000` with zero omitted rows, runs `rebuild_read_models_pg(..., use_snapshots=True)`, and asserts exact parity against an independent full-state oracle across `totals_sha256`, `aggregate_sha256`, all 7 individual projection hashes, and all 11 table row counts.

```powershell
# With docker compose up --build -d (and optional $env:ADMIN_API_TOKEN set):
uv run python -m harness.run_all --base-url http://127.0.0.1:8080 --output-json harness/results/harness_summary.json
uv run python -m harness.benchmark_10m --database-url postgresql://pos_ledger:pos_ledger_dev@127.0.0.1:5432/postgres --output-json harness/results/benchmark_10m.json
```

> **Note:** Both `harness.run_all` and `harness.benchmark_10m` require a running Docker/PostgreSQL 16 instance. Local verification without Docker uses `uv run pytest` (which executes unit, differential PG/memory parity, and local chaos/fault-injection suites).
