# pos-ledger

Offline-first POS ledger with gift card protection, deterministic day-close adjustments, convergent loyalty balances, and snapshot-accelerated read-model rebuilds (Aptos Coding Assessment — Problem 2).

> Built under the Project Engineering Blueprint (see [AGENTS.md](./AGENTS.md)).
> Architecture & hard-core design: [docs/design.md](./docs/design.md) and [docs/adr/](./docs/adr/).

## Current Status

This repository currently contains **Commit-1 engineering scaffolding + full P2 Design Documentation & ADRs** (`docs/design.md`, `docs/adr/0001..0004`). Application domain handlers, PostgreSQL migrations, and the standalone verification `harness/` will be implemented in the next phase.

## Architecture Overview

- **2 Stateless FastAPI Replicas (`api-1`, `api-2`)** behind **Nginx (`:8080`)**
- **PostgreSQL 16** as the single source of truth:
  - Append-only `events` log ordered by monotonic `ingest_seq`
  - Synchronous transactional read-model projections (`store_daily_totals`, `day_adjustments`, `sales_index`, `parked_returns`, `gift_cards`, `gift_card_leases`, `loyalty_accounts`)
  - Periodic `projection_snapshots` for fast deterministic rebuilds at 10M-event scale

## Quickstart

### Prerequisites

- Python `>= 3.11` & [`uv`](https://docs.astral.sh/uv/)
- Docker & Docker Compose
- [`pre-commit`](https://pre-commit.com/)

### Local Development & Quality Gates

```powershell
# Install git hooks (run once after cloning)
pre-commit install
pre-commit install --hook-type commit-msg

# Install Python dev dependencies and verify all gates
uv sync --all-groups
uv run ruff format --check .
uv run ruff check .
uv run mypy src tests
uv run pytest
uv run lizard -C 10 -L 60 -a 5 src/
uv run pip-audit
```

### Container Stack

```powershell
# Validate Compose topology
docker compose config -q

# Start PostgreSQL 16 + 2 API replicas + Nginx
docker compose up --build
```

## Project Structure

```text
.
├── AGENTS.md                 # Engineering rules & quality standards
├── CHANGELOG.md              # Release history
├── Dockerfile                # Multi-stage non-root Python 3.12 runtime
├── docker-compose.yml        # Postgres 16 + api-1 + api-2 + Nginx
├── deploy/nginx/nginx.conf   # Load-balancer config across replicas
├── docs/
│   ├── design.md             # 1–2 page P2 architecture & hard-core design
│   └── adr/                  # Architecture Decision Records (0001–0004)
├── harness/                  # Standalone generator, mock stores & invariant checker
├── sonar-project.properties  # SonarQube configuration
├── src/pos_ledger/           # Production source code (pure core + I/O adapters)
└── tests/                    # Automated tests (unit / integration / e2e)
```

## Known Limits

1. **Single-Region PostgreSQL Writer**: All batch transactions serialize through one PostgreSQL 16 primary; multi-region active-active database replication is out of scope.
2. **Offline Gift-Card Cloning Across `> K_max` Unleased Stores**: The hybrid scheme mathematically bounds overspend to `H_c` across up to `K_max` concurrent unleased offline stores; coordinated cloning across more than `K_max` simultaneous offline unleased stores remains a bounded residual risk.
3. **Synchronous Day-Close & Snapshot Overhead**: Rebuilding from scratch without snapshots scales linearly with total events; periodic snapshots every `100,000` events keep tail replay bounded at 10M-event scale.
4. **Placeholder Runtime in Commit 1**: `Dockerfile` currently runs the Commit-1 health-check stub until the FastAPI endpoints and Postgres schema are implemented.

## What We Would Do Next With Another Week

- **PostgreSQL HA & Read Replicas**: Add Patroni/streaming replication and route read-only totals/reporting queries to a replica with strict causal-consistency tokens (`min_ingest_seq`).
- **Dynamic Lease Rebalancing**: Auto-tune store gift-card lease sizes from store redemption velocity and automatically revoke idle leases before 6-hour outage windows.
- **Partitioned Event Log & Streaming Snapshots**: Range-partition `events` by `ingest_seq` / `business_day` and compute incremental Merkle/checkpoint hashes per partition for sub-second audit verification.
- **Authentication, mTLS & Audit Signing**: Add per-terminal mTLS client certificates, signed event batches, and tamper-evident hash chains on `events`.
