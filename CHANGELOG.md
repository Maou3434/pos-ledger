# Changelog

All notable changes to **pos-ledger** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Initial project scaffold with pre-commit hooks, CI quality gates, and Commit-1 smoke tests (`python`, `devops`).
- Docker Compose topology (`postgres:16-alpine`, `api-1`, `api-2`, `nginx:1.27-alpine`, `scheduler`) and `harness/` verification suite.
- P2 Design Document (`docs/design.md`) and ADRs (`0001`–`0005`).
- Pure domain core (`pos_ledger.domain`) implementing idempotent event projection, out-of-order void/orphan-return resolution, hybrid escrow-lease + cumulative epoch fallback gift-card protection, commutative PN-counter loyalty with negative-balance freeze/flagging and `mode="online"` checks, canonical `SHA-256` event/projection hashing, and v2 compressed snapshots.
- Two-tier reconciliation quarantine (`quarantined_events`, `GET /reconciliation/quarantine`) with deterministic `detected_at` and structured `BatchRollbackErrorOut` (`409`/`404`/`422`) batch rollback contracts.
- Shared-secret `ADMIN_API_TOKEN` auth guarding `/admin/*`, `/reconciliation/*`, `POST /days/close`, `POST /gift-cards`, `POST /gift-cards/{id}/leases`, and `GET /gift-cards/overspends`, with fail-closed enforcement (`ValidationError` / `503`) when `APP_ENV=production` lacks a token.
- Durable `scheduler_checkpoints` (`GET/PUT /admin/scheduler-state`), timezone-aware `STORE_TIMEZONE` day-close cutoff, SQL-pushed totals filtering and offset/keyset `cursor` pagination (`next_cursor`), and decoupled `GET /totals/checksum` (`include_checksum` flag).
- Differential PG-vs-memory parity suite (`tests/unit/test_differential_parity.py`) across all 11 read-model tables and local/live chaos suites (`tests/chaos/test_chaos_local.py`, `tests/chaos/test_chaos_live.py`).
- Standalone `harness/` with marker-day `S-SENTINEL` batch-atomicity verification, cursor-paginated invariant checks, `--output-json` evidence output (`harness/results/`), and complete 7-projection 10M-event snapshot rebuild benchmark.
- Clean submission packager script (`scripts/package_submission.ps1`).

### Fixed
- Central PostgreSQL enforcement of offline gift-card lease allowances, cumulative `fallback_epoch` caps, mandatory policy-binding auth evidence (`lease_id` / `auth_epoch`), and lease-reserving hard overspend bounds (`GC_EXCEEDS_HARD_OVERSPEND_BOUND`).
- Canonical `payload_hash` conflict detection (`409 EVENT_PAYLOAD_CONFLICT`) across intra-batch, cross-batch, and concurrent replica ingestions, plus deterministic `close_day` and idempotent `redeem_online` timestamps.
- Cumulative return/void state machine enforcing `returned_minor <= amount_minor`, void after partial return, and orphan `parked_returns` draining/quarantine.
- Materialized SQL advisory lock ordering (`ORDER BY ns, hashtext(k), k`), atomic `FOR UPDATE` day-close and `_find_next_open_day()`, and exclusive-vs-shared `LOCK_NS_REBUILD` rebuild safety boundary.
- SQL-pushed `WHERE`, keyset cursor, and `LIMIT/OFFSET` in `fetch_totals()` plus complete 7-projection snapshot & oracle verification in `harness/benchmark_10m.py`.
- Deployment hardening in `docker-compose.yml` (`no-new-privileges`, memory limits, `STORE_TIMEZONE`, `APP_ENV`, `ADMIN_API_TOKEN`) and `deploy/nginx/nginx.conf` (`client_max_body_size 16m`, `X-Content-Type-Options: nosniff`).
