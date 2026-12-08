# ADR-0004: Event-Logged 02:00 Day Close and Periodic Snapshots for 10M-Event Rebuilds

- **Status:** Accepted
- **Date:** 2026-12-08

## Context

At 02:00 local time, each store's business day closes for Finance reporting. Late events arriving up to 48 hours later must never mutate a closed day's total and must instead create adjustments in the next open day linked to the original day. Furthermore, dropping and rebuilding the read models must always yield the exact same `SHA-256` hash—and remain fast at 10 million events.

## Decision

1. **Persist `day_closed` as an event in `events`:** Triggered by both the 02:00 day-close scheduler and an idempotent `POST /days/close` endpoint, each `day_closed(store_id, business_day)` event receives a monotonic `ingest_seq`.
2. **Deterministic replay boundary:** Both live ingest and full rebuild process events strictly in `ORDER BY ingest_seq ASC`. Any financial event processed at `ingest_seq > closed_at_seq` for a closed `(store_id, business_day)` is routed to `day_adjustments` on the store's next open business day, leaving `store_daily_totals` for the closed day untouched.
3. **Periodic `projection_snapshots`:** Every `100,000` events (`SNAPSHOT_INTERVAL_EVENTS`), serialize all read-model state and its canonical `totals_sha256` at `snapshot_seq` into `projection_snapshots`. Rebuilds restore the latest verified snapshot and replay only the trailing events.

## Consequences

- **Positive:**
  - Rebuilding from `events` is a pure deterministic fold—no dependence on wall-clock time or mutable external close tables, guaranteeing an identical `SHA-256` every run.
  - 10M-event rebuilds replay at most `< 100,000` tail events on top of the latest checkpoint.
- **Negative / Trade-offs:**
  - `projection_snapshots` schema must be versioned alongside read-model schema changes (or invalidated/regenerated on schema bump).

## Alternatives Considered

1. **Separate `closed_days` metadata table without an event log entry** — Wall-clock `closed_at` timestamps race with `ingest_seq` during rebuilds, risking non-deterministic `SHA-256` hashes if an event arrived near 02:00.
2. **Full replay without snapshots** — Guarantees determinism, but linear $O(N)$ replay at 10M events is too slow for operational recovery and automated Level 3 verification.
