# Verification Harness (`harness/`)

This directory is intentionally kept **separate from application code** (`src/pos_ledger/`). It will hold standalone synthetic data generators, offline store/terminal simulators, concurrent load drivers, and invariant checkers used to verify `pos-ledger` against the P2 Definition of Done.

## Planned Modules (Next Phase)

1. **`generator.py`** — Deterministic synthetic workload generator:
   - **100k-event soak pack**: `12%` duplicate events, shuffled arrival across a 48-hour window, `3%` orphan returns (arriving before their referenced sale), pre-arrival voids, and `20` simulated store outages (up to 6 hours).
   - **10M-event snapshot benchmark pack**: Generates a 10M-event history to validate snapshot-accelerated rebuild latency and exact canonical `SHA-256` parity.
2. **`mock_terminals.py`** — Simulates 300 stores / 2,400 terminals buffering events offline, enforcing hybrid gift-card lease vs. fallback caps locally, and re-uploading batches on reconnect.
3. **`load_runner.py`** — Concurrent ingest + read stress driver:
   - Fires batch uploads across both `api-1` and `api-2` (via Nginx `:8080` and directly) while querying store-day totals at `50 req/s` to verify atomic batch isolation (no partially applied batches).
   - Exercises online gift-card races and `40` concurrent gift-card redemptions across `2–5` offline stores.
4. **`invariant_checker.py`** — Independent oracle & audit suite:
   - Verifies every `(store_id, business_day)` net total matches the reference checksum in integer minor units.
   - Confirms closed days never mutate after `day_closed` (late events appear strictly as `day_adjustments` on the next open day).
   - Verifies zero online gift-card overspend, offline overspend bounded by configured `max_offline_overspend_minor` (`H_c`), and 100% overspend flagging/logging.
   - Verifies loyalty PN-counter convergence regardless of arrival order and burn-freeze enforcement when `balance < 0`.
   - Drops read models, triggers rebuild (full and snapshot-accelerated), and asserts identical `SHA-256` over `store_daily_totals`.
