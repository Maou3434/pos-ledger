# ADR-0004: Event-Logged 02:00 Day Close and Periodic Snapshots for 10M-Event Rebuilds

- **Status:** Accepted
- **Date:** 2026-12-08

## Context

At `02:00` local time in the configured `STORE_TIMEZONE`, each store's business day closes for Finance reporting. Late events arriving up to 48 hours later must never mutate a closed day's total and must instead create adjustments in the next open day linked to the original day, even under concurrent day-close and late-ingest races or consecutive closed days. Furthermore, dropping and rebuilding all 11 read-model tables must always yield identical per-projection and aggregate `SHA-256` checksums—and remain fast at 10 million events.

## Decision

1. **Persist `day_closed` as an event in `events` with deterministic timestamps:** Triggered by both the `02:00` scheduler (using `ZoneInfo(STORE_TIMEZONE)` and durable `scheduler_checkpoints`) and an idempotent `POST /days/close` endpoint, each `day_closed(store_id, business_day)` event receives a monotonic `ingest_seq` and a deterministic `occurred_at` computed from `(business_day + 1 day, day_close_hour_local, store_timezone)` in UTC (so retries produce the exact same canonical `payload_hash`).
2. **Atomic `FOR UPDATE` day-close & consecutive closed-day routing:** `_ensure_store_day` locks `(store_id, business_day)` `FOR UPDATE`, and `_book_delta_safe` loops through `_find_next_open_day()` (`ORDER BY business_day ASC` skipping consecutive `is_closed = TRUE` days) while locking and re-verifying the candidate open row `FOR UPDATE` before writing `day_adjustments`.
3. **Deterministic replay boundary & 7-projection checksums:** Both live ingest and full rebuild process events strictly in `ORDER BY ingest_seq ASC`. Rebuilds compute `ProjectionChecksums` covering all 7 independent projection groups (`store_totals_sha256`, `adjustments_sha256`, `sales_index_sha256`, `parked_returns_sha256`, `gift_cards_sha256`, `loyalty_sha256`, `quarantine_sha256`) plus `aggregate_sha256`.
4. **Periodic `projection_snapshots` (`SNAPSHOT_SCHEMA_VERSION = 2`):** Serialize all 11 read-model tables plus embedded `totals_sha256` and `aggregate_sha256` into `projection_snapshots` under exclusive `LOCK_NS_REBUILD`. `deserialize_ledger_state` validates schema version `2` and both checksums, restoring the latest valid checkpoint and replaying only trailing events (`ingest_seq > snapshot_seq`).

## Consequences

- **Positive:**
  - Rebuilding from `events` is a pure deterministic fold—no dependence on wall-clock time or mutable external close tables, guaranteeing identical 7-projection and aggregate `SHA-256` hashes every run.
  - `scheduler_checkpoints` (`GET/PUT /admin/scheduler-state`) survives scheduler container restarts without re-closing already-closed days and is preserved across read-model `TRUNCATE`.
  - 10M-event rebuilds replay only trailing events on top of the latest v2 checkpoint.
- **Negative / Trade-offs:**
  - `projection_snapshots` `SNAPSHOT_SCHEMA_VERSION = 2` invalidates v1 blobs on schema changes, falling back automatically to full `ingest_seq = 1` replay until a v2 snapshot is captured.

## Alternatives Considered

1. **Separate `closed_days` metadata table without an event log entry** — Wall-clock `closed_at` timestamps race with `ingest_seq` during rebuilds, risking non-deterministic `SHA-256` hashes if an event arrived near `02:00`.
2. **Full replay without snapshots** — Guarantees determinism, but linear $O(N)$ replay at 10M events is too slow for operational recovery and automated Level 3 verification.
