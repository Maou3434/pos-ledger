# ADR-0005: Two-Tier Reconciliation Quarantine and Exclusive-vs-Shared Rebuild Safety

- **Status:** Accepted
- **Date:** 2026-12-08

## Context

Two cross-cutting consistency hazards surfaced during adversarial review:
1. **Asynchronous offline reconciliation vs. batch ingestion:** An offline terminal buffer batch (`POST /events/batch`) may contain up to 5,000 events where one offline gift-card redemption violates central limits (`GC_UNKNOWN_CARD`, expired/mismatched `lease_id` or `auth_epoch`, exceeded lease or fallback cap, or `> K_max` cloned stores breaching `H_c`), or where an out-of-order `sale`/`void` causes a previously parked `parked_returns` entry to exceed `sale.amount_minor` or target a voided sale. Rejecting the entire batch would permanently poison terminal uploads or block legitimate subsequent `sale` batches; silently applying them would violate financial invariants.
2. **Concurrent read-model rebuilds vs. active batch writes:** `POST /admin/rebuild` truncates and bulk-`COPY` loads all 11 read-model tables. Without an explicit concurrency boundary against `ingest_batch_pg`, in-flight batch transactions could commit before `TRUNCATE` or after the `events` cursor scan, silently losing committed events from the rebuilt read models.

## Decision

1. **Two-Tier Reconciliation Policy (Quarantine vs. Hard Batch Rollback):**
   - **Quarantine (`quarantined_events`)** for asynchronous/offline gift-card violations and invalid/excess returns (both immediate and deferred from `parked_returns`):
     - Persist the immutable `events` row (preserving `event_id` deduplication and `payload_hash` conflict detection).
     - Insert a `QuarantinedEvent` into `quarantined_events` (`quarantine_id = uuid5(..., event_id)`, `reason_code`, `detail`, `amount_minor > 0`, `resolved = FALSE`) using **deterministic `detected_at = triggering_event.occurred_at`** (never wall-clock `now()`).
     - Apply **zero financial mutation** to `store_daily_totals`, `day_adjustments`, `sales_index.returned_minor`, `gift_cards`, `gift_card_leases`, or `gift_card_offline_usage`.
     - Preserve the batch invariant `accepted + duplicates + quarantined == len(events)` (`deferred_quarantined` separately tracks prior-batch `parked_returns` quarantined during the current batch) and expose paginated audit inspection via `GET /reconciliation/quarantine` (admin-guarded when `ADMIN_API_TOKEN` is set).
   - **Hard Batch Transaction Rollback (`BatchRollbackErrorOut`)** for integrity, schema, and synchronous online violations (`409 EVENT_PAYLOAD_CONFLICT`, `409 INSUFFICIENT_FUNDS`, `409 LEASE_LIMIT_EXCEEDED`, `404 ENTITY_NOT_FOUND`, `422 INVALID_EVENT`): rolls back the entire transaction with zero writes and returns `{detail, error_code, event_id, batch_rolled_back: true}`.
2. **Exclusive-vs-Shared Rebuild Lock Boundary (`LOCK_NS_REBUILD = 99`):**
   - `ingest_batch_pg` acquires `pg_advisory_xact_lock_shared(LOCK_NS_REBUILD, 1)` **before** entity locks (`LOCK_NS_STORE`, `LOCK_NS_CARD`, `LOCK_NS_LOYALTY`, `LOCK_NS_SALE`). Concurrent ingest batches share lock `99` with zero mutual blocking.
   - `rebuild_read_models_pg` and `create_snapshot_pg` acquire `pg_advisory_xact_lock(LOCK_NS_REBUILD, 1)` (exclusive) **first**, draining all in-flight batch commits, blocking new writes until commit, capturing the exact quiescent `MAX(ingest_seq)` high-water mark, truncating and `COPY`-loading all 11 read-model tables (explicitly **preserving** `scheduler_checkpoints`), and committing atomically while concurrent `50+ req/s` readers observe clean pre-rebuild MVCC state.

## Consequences

- **Positive:**
  - Legitimate terminal batches and out-of-order `sale` batches never get blocked by a single invalid offline receipt or excess orphan return, while all violations remain auditable in `quarantined_events` with deterministic `quarantine_sha256`.
  - Concurrent `rebuild` during live ingestion has zero lost events, zero torn reads, and zero deadlock risk (since `LOCK_NS_REBUILD` strictly precedes all entity locks).
- **Negative / Trade-offs:**
  - Operators must monitor `GET /reconciliation/quarantine` for offline settlement exceptions (`GC_*`, `RETURN_*`).
  - Write ingestion pauses briefly while an exclusive rebuild transaction executes (minimized to sub-second/few-second duration via `SNAPSHOT_SCHEMA_VERSION = 2` checkpoints).

## Alternatives Considered

1. **Batch-wide rollback for offline gift-card / deferred return violations** — Permanently stalls terminal upload queues when a single offline receipt is invalid, and causes legitimate `sale` batches to fail when a previously parked orphan return exceeds the sale amount.
2. **Non-blocking watermark + catch-up loop rebuild** — Adds multi-phase lockless catch-up complexity and subtle `ingest_seq` gap-visibility edge cases in PostgreSQL `READ COMMITTED` transactions compared to a single atomic `LOCK_NS_REBUILD` transaction accelerated by v2 snapshots.
