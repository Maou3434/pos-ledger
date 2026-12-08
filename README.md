# pos-ledger

Offline-first POS ledger with gift card protection, deterministic `02:00` day-close adjustments, convergent PN-counter loyalty balances, and snapshot-accelerated read-model rebuilds (Aptos Coding Assessment — **Problem 2**).

> Built under the Project Engineering Blueprint (see [AGENTS.md](./AGENTS.md)).
> Architecture & hard-core design: [docs/design.md](./docs/design.md) and [docs/adr/](./docs/adr/).

---

## Architecture Overview

- **Nginx (`:8080`, overridable via `NGINX_PORT`)** load-balancing **2 stateless FastAPI replicas (`api-1`, `api-2`)**
- **PostgreSQL 16** single source of truth:
  - Append-only `events` log ordered by monotonic `ingest_seq` under causal sorted `pg_advisory_xact_lock`
  - Synchronous ACID read-model projections (`store_daily_totals`, `day_adjustments`, `sales_index`, `parked_returns`, `gift_cards`, `gift_card_leases`, `gift_card_overspends`, `loyalty_accounts`, `loyalty_negative_events`)
  - Verified compressed checkpoints in `projection_snapshots` for ~1s tail rebuilds at 10M-event scale
- **`scheduler` (`pos_ledger.scheduler`)**: triggers idempotent `02:00` store day-close and checkpoint snapshots

---

## Quickstart

### Prerequisites

- Python `>= 3.11` & [`uv`](https://docs.astral.sh/uv/)
- Docker & Docker Compose
- [`pre-commit`](https://pre-commit.com/)

### 1. Start the Full Stack (`docker compose up`)

```powershell
# Default port 8080 (set NGINX_PORT=18080 if 8080 is busy locally)
docker compose up --build -d

# Verify both replicas respond healthy through Nginx
curl http://127.0.0.1:8080/health
```

### 2. Run Automated Tests & Quality Gates

```powershell
uv sync --all-groups

# Static & unit suite (zero Docker required, >= 80% coverage enforced)
uv run ruff format --check .
uv run ruff check .
uv run mypy src tests harness
uv run pytest
uv run lizard -C 10 -L 60 -a 5 src/
uv run pip-audit
docker compose config -q
```

### 3. Run Live Integration, E2E & Standalone `harness/`

With `docker compose up --build -d` running:

```powershell
# Live PostgreSQL 16 concurrency tests + all 8 Page-6 worked examples E2E
$env:POS_LEDGER_RUN_LIVE_TESTS = "1"
$env:DATABASE_URL = "postgresql://pos_ledger:pos_ledger_dev@127.0.0.1:5432/pos_ledger"
$env:BASE_URL = "http://127.0.0.1:8080"
uv run pytest

# Standalone 100,000-event DoD + Level-3 verification harness
uv run python -m harness.run_all --base-url http://127.0.0.1:8080

# Level-3 10,000,000-event snapshot rebuild benchmark (isolated temp DB, cleaned up on exit)
uv run python -m harness.benchmark_10m --database-url postgresql://pos_ledger:pos_ledger_dev@127.0.0.1:5432/postgres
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
| `POST /events/batch` | Atomic idempotent batch ingest (`sale`, `return`, `void`, `giftcard_*`, `loyalty_*`, `day_closed`); rejects floats |
| `POST /days/close` | Idempotent `02:00` day close (`day_closed` event) |
| `GET /totals`, `GET /stores/{id}/totals` | Store-day totals + global canonical `totals_sha256` |
| `GET /stores/{id}/adjustments` | Post-close adjustments linked to `original_business_day` |
| `GET /stores/{id}/parked-returns` | Unresolved orphan returns awaiting parent `sale` |
| `POST /gift-cards`, `GET /gift-cards/{id}` | Issue/top-up gift cards and inspect balance/leases/overspend flags |
| `POST /gift-cards/{id}/leases` | Grant store-level offline escrow lease |
| `GET /gift-cards/{id}/offline-policy?store_id=...` | Resolve store offline allowance (lease vs. bounded fallback cap) |
| `POST /gift-cards/{id}/redeem` | Strictly exact online redemption (`SELECT ... FOR UPDATE`, `409` on insufficient funds) |
| `GET /gift-cards/overspends` | Audit list of all detected offline gift-card overspends |
| `GET /loyalty/{account_id}` | Convergent PN-counter balance, `burn_frozen`, `fraud_flagged`, and negative-event audit log |
| `POST /admin/snapshot`, `POST /admin/rebuild` | Persist snapshot checkpoint and drop/rebuild read models (`use_snapshots: true \| false`) |

---

## Verified Benchmark & Harness Results (Directly Observed)

- **Automated Test Pyramid (`tests/unit`, `tests/integration`, `tests/e2e`)**: **32 passed in 2.63s**, **93.97% line coverage** on `src/pos_ledger` (0 skips, 0 failures against live PostgreSQL 16 + Nginx + `api-1`/`api-2`).
- **100,000-Event Live Harness (`harness.run_all`)**:
  - `259` batches ingested (`12%` duplicates, 48h shuffled window, `3%` pre-arrival orphan returns, pre-arrival voids, `20` store outages) in `73.36s`
  - **Concurrent reads (`50+ req/s` target)**: `4,840` reads at **`66.0 req/s`** with **`0` partially applied batches**
  - **Oracle checksum parity**: **`0` net-total mismatches** across all `(store_id, business_day)` rows
  - **Day-close immutability**: **`0` closed-day mutations**, **`0` missing adjustments**
  - **Online gift-card race (20 × \$20 on \$30 card)**: **`1` succeeded (`200`), `19` declined (`409`), final balance `1000` (\$10.00)**
  - **Offline gift-card protection (40 cards across 2–5 offline stores)**: max overspend `1600` (`<= 2000` configured hard limit), **`0` unflagged overspends**
  - **Loyalty convergence**: identical `-600` balance across 3 shuffled arrival orders, `burn_frozen = True`, `fraud_flagged = True`
  - **Read-model drop & rebuild**: identical `totals_sha256` (`892cd7fe...`) before, after snapshot rebuild (**`479.8 ms`**), and after full rebuild (**`25,279.0 ms`** — **52.7×** speedup)
- **10,000,000-Event Snapshot Benchmark (`harness.benchmark_10m`)**:
  - `10,000,000` events seeded (`358.26s`), snapshot at `9,950,000` (`1,103` compressed bytes), `50,000` trailing events replayed in **`1,038.1 ms` (~1.04s)** with exact oracle `SHA-256` match (`2e1f86ba...`).

---

## Project Structure

```text
.
├── AGENTS.md                 # Engineering rules & quality standards
├── CHANGELOG.md              # Release history
├── Dockerfile                # Multi-stage non-root Python 3.12 runtime
├── docker-compose.yml        # Postgres 16 + api-1 + api-2 + Nginx + scheduler
├── deploy/nginx/nginx.conf   # Round-robin upstream config across api-1 & api-2
├── docs/
│   ├── design.md             # P2 architecture & hard-core design
│   └── adr/                  # Architecture Decision Records (0001–0004)
├── harness/                  # Standalone 100k/10M generator, mock stores & invariant checker
├── scripts/                  # Submission archive & automation scripts
├── src/pos_ledger/           # Production source code (pure domain + Postgres/FastAPI adapters)
└── tests/                    # Automated tests (unit / integration / e2e)
```

---

## Known Limits

1. **Single-Primary PostgreSQL Writer**: All batch writes serialize through one PostgreSQL 16 primary; multi-region active-active database replication is out of scope.
2. **Offline Gift-Card Cloning Across `> K_max` Unleased Stores**: The hybrid scheme mathematically bounds overspend to `H_c` across up to `K_max` concurrent unleased offline stores; coordinated cloning across more than `K_max` simultaneous offline unleased stores remains a bounded residual risk.
3. **Full Unsnapshotted Replay Scaling**: Full rebuild from `ingest_seq = 1` scales linearly with total event count (`~25.3s` at 100k events); periodic `projection_snapshots` bound recovery to `~1.04s` at 10M events.

## What We Would Do Next With Another Week

- **PostgreSQL HA & Read Replicas**: Add Patroni/streaming replication and route read-only totals/reporting queries to a replica with causal-consistency tokens (`min_ingest_seq`).
- **Dynamic Lease Rebalancing**: Auto-tune store gift-card lease sizes from store redemption velocity and reclaim idle leases before scheduled outage windows.
- **Range-Partitioned Event Log & Incremental Snapshots**: Partition `events` by `ingest_seq` / `business_day` and maintain incremental partition checkpoints for sub-second audit verification at 100M+ events.
- **Terminal Authentication & Signed Batches**: Add per-terminal mTLS certificates, HMAC-signed event payloads, and tamper-evident hash chaining on `events`.
