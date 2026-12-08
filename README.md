# pos-ledger

Offline-first POS ledger with centrally enforced hybrid gift-card protection, deterministic timezone-aware `02:00` day-close adjustments, commutative PN-counter loyalty balances, non-mutating reconciliation quarantine, and snapshot-accelerated read-model rebuilds (Aptos Coding Assessment — **Problem 2**).

> Built under the Project Engineering Blueprint (see [AGENTS.md](./AGENTS.md)).
> Architecture & hard-core design: [docs/design.md](./docs/design.md) and [docs/adr/](./docs/adr/).

---

## Architecture Overview

- **Nginx (`:8080`, overridable via `NGINX_PORT`)** load-balancing **2 stateless FastAPI replicas (`api-1`, `api-2`)** with hardened body limits (`16m`) and `X-Content-Type-Options: nosniff`.
- **PostgreSQL 16** single source of truth:
  - Append-only `events` log ordered by monotonic `ingest_seq` with canonical SHA-256 `payload_hash` conflict detection and provenance (`schema_version`, `batch_id`, `terminal_seq`, `received_at`) under materialized sorted `pg_advisory_xact_lock`
  - Synchronous ACID projections across 11 read-model tables (`store_daily_totals`, `day_adjustments`, `sales_index`, `parked_returns`, `gift_cards`, `gift_card_leases`, `gift_card_offline_usage`, `gift_card_overspends`, `loyalty_accounts`, `loyalty_negative_events`, `quarantined_events`)
  - Exclusive-vs-shared `LOCK_NS_REBUILD` rebuild safety boundary, 7-projection + `aggregate_sha256` checksums, and verified v2 checkpoints in `projection_snapshots` (preserving `scheduler_checkpoints`)
- **`scheduler` (`pos_ledger.scheduler`)**: triggers idempotent timezone-aware `02:00` (`STORE_TIMEZONE`) day-close, persists durable `scheduler_checkpoints` via `GET/PUT /admin/scheduler-state`, paginates `/totals`, and triggers snapshots.

---

## Quickstart

### Prerequisites

- Python `>= 3.11` & [`uv`](https://docs.astral.sh/uv/)
- Docker & Docker Compose (required only for live PostgreSQL 16 / Compose integration, E2E, live chaos, and `harness/` runs)
- [`pre-commit`](https://pre-commit.com/)

### 1. Run Local Static & Automated Verification (No Docker Required)

```powershell
uv sync --all-groups

# Static quality gates, complexity ceiling (CCN <= 10), dependency audit & Compose validation
uv run ruff format --check .
uv run ruff check .
uv run mypy src tests harness
uv run lizard -C 10 -L 60 -a 5 src/
uv run pip-audit
docker compose config -q

# Automated unit, differential PG/memory parity, and local chaos/fault-injection suites (>= 80% coverage enforced)
uv run pytest
```

### 2. Start the Full Stack (`docker compose up`)

Configure optional runtime variables in `.env` (see `.env.example`, including `STORE_TIMEZONE`, `APP_ENV`, `ADMIN_API_TOKEN`, and `NGINX_PORT`; `APP_ENV=production` fails closed unless `ADMIN_API_TOKEN` is non-empty), then launch:

```powershell
# Default port 8080 (set NGINX_PORT=18080 if 8080 is busy locally)
docker compose up --build -d

# Verify replicas respond healthy through Nginx
curl http://127.0.0.1:8080/health
```

### 3. Run Live Integration, Chaos, E2E & Standalone `harness/`

With `docker compose up --build -d` running (and `$env:ADMIN_API_TOKEN` set if configured on the stack):

```powershell
# Live PostgreSQL 16 concurrency, live Docker SIGKILL chaos, and all worked-example E2E tests
$env:POS_LEDGER_RUN_LIVE_TESTS = "1"
$env:DATABASE_URL = "postgresql://pos_ledger:pos_ledger_dev@127.0.0.1:5432/pos_ledger"
$env:BASE_URL = "http://127.0.0.1:8080"
uv run pytest

# Standalone 100,000-event DoD + Level-3 verification harness (writes JSON summary to harness/results/)
uv run python -m harness.run_all --base-url http://127.0.0.1:8080 --output-json harness/results/harness_summary.json

# Level-3 10,000,000-event snapshot rebuild benchmark (isolated temp DB, cleaned up on exit)
uv run python -m harness.benchmark_10m --database-url postgresql://pos_ledger:pos_ledger_dev@127.0.0.1:5432/postgres --output-json harness/results/benchmark_10m.json
```

### 4. Package Clean Submission Zip

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\package_submission.ps1 -FullName "YourName"
```

---

## HTTP API Endpoints

| Method & Path | Purpose |
| :--- | :--- |
| `GET /health` | Replica ID (`api-1` / `api-2`) and PostgreSQL connectivity check |
| `POST /events/batch` | Atomic idempotent batch ingest (`sale`, `return`, `void`, `giftcard_*`, `loyalty_*`, `day_closed`); returns `accepted`, `duplicates`, `quarantined`, `deferred_quarantined`, `max_ingest_seq`, or `BatchRollbackErrorOut` (`409`/`404`/`422`) |
| `POST /days/close` | Idempotent `02:00` day close (`day_closed` event with deterministic timestamp in `STORE_TIMEZONE`; admin-guarded when `ADMIN_API_TOKEN` is set or `APP_ENV=production`) |
| `GET /totals`, `GET /stores/{id}/totals` | SQL-filtered & paginated (`limit`, `offset`, or keyset `cursor`) store-day totals returning `next_cursor` (optional `include_checksum=true` for `totals_sha256`) |
| `GET /totals/checksum` | Dedicated canonical `SHA-256` checksum across all `store_daily_totals` rows |
| `GET /stores/{id}/adjustments` | Paginated (`limit`, `offset`) post-close adjustments linked to `original_business_day` |
| `GET /stores/{id}/parked-returns` | Paginated (`limit`, `offset`) unresolved orphan returns awaiting parent `sale` |
| `POST /gift-cards`, `GET /gift-cards/{id}` | Issue/top-up gift cards (admin-guarded) and inspect balance/leases/overspend flags |
| `POST /gift-cards/{id}/leases` | Grant or top up store-level offline escrow lease (preserving `lease_id`/`lease_epoch`; admin-guarded) |
| `GET /gift-cards/{id}/offline-policy?store_id=...` | Resolve store offline allowance (`lease_id`, `auth_epoch`, lease vs. cumulative fallback cap) |
| `POST /gift-cards/{id}/redeem` | Strictly exact online redemption (`SELECT ... FOR UPDATE`, `409` on insufficient funds, idempotent on retry) |
| `GET /gift-cards/overspends` | Paginated (`limit`, `offset`) audit list of detected offline gift-card overspends (admin-guarded) |
| `GET /loyalty/{account_id}` | Convergent PN-counter balance, `burn_frozen`, `fraud_flagged`, and negative-event audit log |
| `GET /reconciliation/quarantine` | Paginated (`limit`, `offset`) non-mutating quarantined reconciliation events (`store_id`, `reason_code`, `resolved` filters; admin-guarded) |
| `POST /admin/snapshot`, `POST /admin/rebuild` | Persist v2 snapshot and drop/rebuild all 11 read models (`use_snapshots: true \| false`), returning 7-projection & `aggregate_sha256` checksums (admin-guarded) |
| `GET /admin/scheduler-state`, `PUT /admin/scheduler-state` | Read/update durable `scheduler_checkpoints` state (admin-guarded) |

---

## Verification & Test Status (Directly Observed)

All results below were **directly observed** at commit `0e7f308` on Windows 11 (`10.0.26200`, 13th Gen Intel Core i7-13620H 10c/16t, 15.6 GB RAM) against Docker Desktop (`29.1.2`) with Compose container limits (`postgres: 1g`, `api-1: 512m`, `api-2: 512m`, `nginx: 128m`, `scheduler: 256m`):

- **Static & Complexity Gates:**
  - `uv run ruff format --check .` — **Passed** (`68 files already formatted`)
  - `uv run ruff check .` — **Passed** (`All checks passed!`)
  - `uv run mypy src tests harness` — **Passed** (`Success: no issues found in 51 source files`)
  - `uv run lizard -C 10 -L 60 -a 5 src/` — **Passed** (`32` files analyzed, `5,266` NLOC, `229` functions, `0` warnings; `CCN <= 10`, `<= 60` lines, `<= 5` parameters)
  - `uv run pip-audit` — **Passed** (`No known vulnerabilities found`)
  - `docker compose config -q` — **Passed** (`exit 0`)
- **Full Automated Test Suite (Live Docker + PostgreSQL 16, `POS_LEDGER_RUN_LIVE_TESTS=1`):**
  - Command: `NGINX_PORT=18080 ADMIN_API_TOKEN=pos-ledger-live-test-token POS_LEDGER_RUN_LIVE_TESTS=1 BASE_URL=http://127.0.0.1:18080 DATABASE_URL=postgresql://pos_ledger:pos_ledger_dev@127.0.0.1:5432/pos_ledger uv run pytest`
  - **74 passed, 0 skipped** in `18.43s`, **`96.62%` line coverage** on `src/pos_ledger` (`2,335` statements, `79` missed).
  - Includes all unit suites (`tests/unit/`), 9 local chaos scenarios (`tests/chaos/test_chaos_local.py`), live PG16 concurrency (`tests/integration/test_postgres_concurrency.py`), live E2E worked examples (`tests/e2e/test_worked_examples_e2e.py`), and live PG16 + `docker kill -s KILL pos-ledger-api-1` failover/recovery (`tests/chaos/test_chaos_live.py`).
- **Live 100,000-Event Verification Harness (`harness.run_all`, 1 run):**
  - Command: `uv run python -m harness.run_all --base-url http://127.0.0.1:18080 --output-json harness/results/harness_summary.json`
  - Evidence artifact: [harness/results/harness_summary.json](./harness/results/harness_summary.json)
  - **ALL INVARIANTS PASSED**: `259` batches in `80.63s`, `5,281` concurrent reads (`65.5 req/s`), `0` partial batches observed, `0` oracle mismatches, `0` closed-day mutations, `0` missing adjustments, online GC race `1` ok / `19` declined (`bal=1000`), offline GC `40` cards (`max_overspend=1600`, `0` unflagged), loyalty converged (`bal=-600`, `burn_frozen=True`, `fraud_flagged=True`), snapshot rebuild `816.0 ms` vs full rebuild `28,425.4 ms` (`34.8x` speedup) with identical `totals_sha256` (`b8e39fb9...`) and `aggregate_sha256` (`5ce1bec2...`).
- **Live 10,000,000-Event Complete 7-Projection Rebuild Benchmark (`harness.benchmark_10m`, 1 run):**
  - Command: `uv run python -m harness.benchmark_10m --database-url postgresql://pos_ledger:pos_ledger_dev@127.0.0.1:5432/postgres --output-json harness/results/benchmark_10m.json`
  - Evidence artifact: [harness/results/benchmark_10m.json](./harness/results/benchmark_10m.json)
  - **PASS**: `10,000,000` events (`9,940,000` bulk loyalty + `10,000` pre-snapshot mixed + `50,000` tail mixed; seeded in `661.04s`), complete v2 snapshot at `seq = 9,950,000` (`183,622` bytes), `50,000` tail events replayed in **`1,134.4 ms`**, matching independent full-state oracle across `totals_sha256` (`7594b205...`), `aggregate_sha256` (`c8fc9999...`), all 7 individual projection hashes, and all 11 read-model table row counts.

---

## Project Structure

```text
.
├── AGENTS.md                 # Engineering rules & quality standards
├── CHANGELOG.md              # Release history
├── Dockerfile                # Multi-stage non-root Python 3.12 runtime
├── docker-compose.yml        # Postgres 16 + api-1 + api-2 + Nginx + scheduler
├── deploy/nginx/nginx.conf   # Hardened round-robin upstream config across api-1 & api-2
├── docs/
│   ├── design.md             # P2 architecture, hard overspend bound proof & consistency design
│   └── adr/                  # Architecture Decision Records (0001–0005)
├── harness/                  # Standalone 100k/10M generator, mock stores, invariant checker & results/
├── scripts/                  # Submission archive & automation scripts
├── src/pos_ledger/           # Production source code (pure domain + Postgres/FastAPI adapters)
└── tests/                    # Automated tests (unit / chaos / integration / e2e)
```

---

## Known Limits

1. **Single-Primary PostgreSQL Writer**: All batch writes serialize through one PostgreSQL 16 primary; multi-region active-active database replication is out of scope.
2. **Offline Gift-Card Cloning Across `> K_max` Unleased Stores & Non-Cryptographic Auth Evidence**: Locally offline terminals cannot see concurrent clones until reconnect, and mandatory `lease_id`/`auth_epoch` identifiers prove policy alignment/freshness rather than cryptographic terminal identity (which requires mTLS/HMAC signing); central ingestion enforces `overspend_minor <= H_c` via `GC_EXCEEDS_HARD_OVERSPEND_BOUND` quarantine on upload, while keeping `C_fallback` small and issuing home-store leases limits local uncollected exposure.
3. **32-Bit Advisory Lock Key Space**: `pg_ingest.py` orders advisory locks in a `MATERIALIZED` CTE by `(ns, hashtext(k), k)` so 32-bit `hashtext` collisions remain deadlock-free (benign mutual exclusion); scaling to millions of concurrent entity keys would motivate migrating to 64-bit `hashtextextended`.
4. **Monolithic Snapshot Cardinality (`sales_index`)**: `projection_snapshots` stores one zlib-compressed JSON document for all 11 tables; workloads dominated by tens of millions of unarchived `sales_index` rows would motivate partitioned or incremental table checkpoints.

## What We Would Do Next With Another Week

- **PostgreSQL HA & Read Replicas**: Add Patroni/streaming replication and route read-only totals/reporting queries to a replica with causal-consistency tokens (`min_ingest_seq`).
- **Dynamic Lease Rebalancing**: Auto-tune store gift-card lease sizes from store redemption velocity and reclaim idle leases before scheduled outage windows.
- **Range-Partitioned Event Log & Incremental Snapshots**: Partition `events` by `ingest_seq` / `business_day` and maintain incremental partition checkpoints for sub-second audit verification at 100M+ events.
- **Terminal Authentication & Signed Batches**: Add per-terminal mTLS certificates, HMAC-signed event payloads, and tamper-evident hash chaining on `events`.
