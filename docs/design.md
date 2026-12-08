# P2 Design Document — Offline-First POS Ledger with Gift Card Protection

**Scope & Targets:** 300 stores, 2,400 POS terminals, outages up to 6 hours, duplicated/out-of-order events up to 48 hours late. All monetary values are stored strictly as signed integer minor units (`BIGINT`, e.g., cents). Targets **Level 1 (Pass Bar)**, **Level 2 (Strong)**, and **Level 3 (Exceptional)** including convergent loyalty with a negative-balance policy and snapshot-accelerated 10M-event read-model rebuilds.

---

## 1. System Architecture

Two stateless FastAPI replicas (`api-1`, `api-2`) sit behind Nginx (`:8080`, configurable via `NGINX_PORT`) and serialize all durable state through a single **PostgreSQL 16** primary. A dedicated `scheduler` service runs idempotent `02:00` day-close and checkpoint snapshots. No external message broker or cache is required: PostgreSQL acts as both the append-only event log (`events`) and the transactional projection store, guaranteeing atomic batch commits and zero stale-cache drift.

```mermaid
flowchart LR
    T["Offline Stores & Terminals (300 stores / 2,400 terminals)<br/>Local buffer + hybrid lease/fallback rules"] -->|Batch upload / Online GC / Queries| N["Nginx (:8080)"]
    H["Standalone Harness (harness/)<br/>generator · mock_terminals · load_runner<br/>invariant_checker · benchmark_10m"] -->|HTTP| N
    S["scheduler (pos_ledger.scheduler)<br/>02:00 Day-Close + Snapshots"] -->|POST /days/close & /admin/snapshot| N
    N --> A1["FastAPI Replica: api-1"]
    N --> A2["FastAPI Replica: api-2"]
    A1 -->|ACID TX + Advisory Locks| PG[("PostgreSQL 16<br/>events (ingest_seq)<br/>store_daily_totals & day_adjustments<br/>sales_index & parked_returns<br/>gift_cards, leases & overspends<br/>loyalty_accounts & negative_events<br/>projection_snapshots")]
    A2 -->|ACID TX + Advisory Locks| PG
```

---

## 2. Data Model (PostgreSQL 16)

| Table | Key Columns | Purpose |
| :--- | :--- | :--- |
| **`events`** | `ingest_seq BIGSERIAL PK`, `event_id UUID UNIQUE`, `event_type`, `store_id`, `terminal_id`, `occurred_at`, `business_day`, `payload JSONB` | Immutable, append-only source of truth; `ingest_seq` defines the canonical replay order. |
| **`store_daily_totals`** | `(store_id, business_day) PK`, `gross_sales_minor`, `returns_minor`, `voids_minor`, `adjustments_minor`, `net_total_minor`, `is_closed`, `closed_at_seq` | Authoritative store-day read model; frozen once `is_closed = TRUE`. |
| **`day_adjustments`** | `adjustment_id BIGSERIAL PK`, `store_id`, `effective_business_day`, `original_business_day`, `source_event_id UNIQUE`, `delta_minor BIGINT` | Books late post-close financial deltas into the next open day, linked to `original_business_day`. |
| **`sales_index`** | `sale_id UUID PK`, `store_id`, `business_day`, `amount_minor`, `is_seen BOOLEAN`, `is_voided BOOLEAN`, `returned_minor` | Tracks known sales and pre-arrival void tombstones (`is_seen = FALSE` until `sale` arrives). |
| **`parked_returns`** | `return_id UUID PK`, `sale_id UUID INDEX`, `store_id`, `business_day`, `amount_minor BIGINT`, `resolved BOOLEAN` | Holds orphan returns arriving before their parent `sale`; resolved atomically when `sale` arrives. |
| **`gift_cards`** | `card_id TEXT PK`, `balance_minor`, `leased_total_minor`, `max_offline_overspend_minor`, `per_store_offline_cap_minor`, `flagged_overspend`, `overspend_minor` | Master gift-card state; online spends lock the row (`SELECT ... FOR UPDATE`). |
| **`gift_card_leases`** | `(card_id, store_id) PK`, `leased_minor BIGINT`, `spent_minor BIGINT` | Central escrow balances granted to home/regional stores. |
| **`gift_card_overspends`** | `overspend_id BIGSERIAL PK`, `card_id`, `store_id`, `event_id UNIQUE`, `overspend_minor BIGINT`, `detected_at` | Audit log of every offline overspend discovered upon reconnect. |
| **`loyalty_accounts`** | `account_id TEXT PK`, `earned_total`, `burned_total`, `balance`, `burn_frozen`, `fraud_flagged` | Convergent PN-Counter state + negative-balance enforcement flags. |
| **`loyalty_negative_events`** | `neg_id BIGSERIAL PK`, `account_id`, `store_id`, `event_id UNIQUE`, `resulting_balance`, `fraud_flagged`, `occurred_at` | Audit log emitted whenever an offline burn pushes `balance < 0`. |
| **`projection_snapshots`** | `snapshot_seq BIGINT PK`, `schema_version INT`, `totals_sha256 TEXT`, `state_blob BYTEA`, `created_at` | Zlib-compressed read-model checkpoint for fast 10M-event rebuilds. |

---

## 3. The Hard Core & Consistency Model

### 3.1 Exactly-Once Effects & Causal `ingest_seq` (Batch ACID + MVCC)
- **Idempotency:** Every terminal event carries a deterministic `event_id` (`UUID`). Ingest acquires sorted `pg_advisory_xact_lock` keys per touched `(store_id, card_id, account_id)` **before** executing `INSERT INTO events (...) ON CONFLICT (event_id) DO NOTHING RETURNING ingest_seq`. This guarantees zero deadlocks and guarantees `ingest_seq` matches commit/projection order across replicas.
- **Transactional Projections:** Each uploaded batch runs inside a single PostgreSQL transaction (`READ COMMITTED` MVCC). Concurrent `50+ req/s` readers querying `store_daily_totals` never observe a partially applied batch.
- **Out-of-Order Resolution:**
  - *Void before Sale:* Upsert a tombstone into `sales_index (sale_id, is_seen = FALSE, is_voided = TRUE)`. When the late `sale` arrives, it sees `is_voided = TRUE` and contributes `0` net to totals.
  - *Return before Sale (Orphan Return):* Insert into `parked_returns` without altering totals. When the matching `sale` arrives, the projector applies the sale and drains all matching rows in `parked_returns` in the same transaction.

### 3.2 Hybrid Offline Gift-Card Protection (Provable Bound vs. Friction)
- **Online Redemption (Exact Linearizability):** Acquire `SELECT ... FOR UPDATE` on `gift_cards`. Available online funds are `balance_minor - leased_total_minor`. Approve iff `amount_minor <= available`; otherwise decline (`409 Conflict`). Zero online overspend is possible even across concurrent requests on `api-1` and `api-2`.
- **Offline Redemption (Hybrid Escrow Leases + Bounded Fallback Cap):**
  1. **Escrow Leases (Home/Regional Stores):** Stores hold pre-allocated central leases $l_{c,s}$ such that $\sum_{s \in \mathcal{L}} l_{c,s} \le B_c$ (reserved out of `leased_total_minor`). Offline spends at leased stores never exceed $l_{c,s}$, yielding **zero overspend** across leased stores.
  2. **Per-Card Fallback Cap (Unleased Stores):** Unleased offline stores accept up to $C_{\text{fallback}} = \min\left(L_{\text{card}}, \left\lfloor \frac{H_c}{K_{\max}} \right\rfloor\right)$ per card per outage, where $H_c$ is the configured hard overspend limit (`max_offline_overspend_minor`) and $K_{\max}$ is the bounded concurrent unleased offline-store parameter.
  - **Bound Proof & Flagging:** Total offline spend is at most $\sum l_{c,s} + K_{\max} \cdot C_{\text{fallback}} \le B_c + H_c$, bounding worst-case overspend to $\le H_c$ across up to $K_{\max}$ simultaneous offline unleased stores. When reconnect reveals `balance_minor < 0`, the ledger sets `flagged_overspend = TRUE`, tracks `overspend_minor = -balance_minor`, and records each incremental shortfall in `gift_card_overspends`.
  - **Customer Friction Trade-off:** Tightening $C_{\text{fallback}}$ lowers fraud exposure at the cost of declining larger offline purchases at unleased stores during connectivity loss.

### 3.3 Convergent Loyalty Balances (PN-Counter + Debt Carryover / Burn-Freeze)
- **Commutative State:** Loyalty balances use an operation-based **PN-Counter** (`earned_total - burned_total`), deduplicated by `event_id`. Integer addition is commutative and associative, so any upload ordering across offline stores converges to the exact same `balance`.
- **Negative-Balance Policy:** If concurrent offline burns drive `balance < 0` (e.g., `500 - 300 - 300 = -100`): carry the exact negative debt, set `burn_frozen = TRUE`, record `loyalty_negative_events`, and set `fraud_flagged = TRUE` if `balance < LOYALTY_NEGATIVE_GRACE_FLOOR` (`-500`). Subsequent `loyalty_earn` events automatically pay down debt and clear `burn_frozen` once `balance >= 0`.

### 3.4 02:00 Day-Close, Deterministic Rebuild & 10M-Event Snapshots
- **Explicit Day-Close Event:** Triggered by `scheduler` (`02:00` cutoff) and `POST /days/close`, a deterministic `day_closed(store_id, business_day)` event is appended to `events` at a concrete `ingest_seq`. Once closed, `store_daily_totals.is_closed = TRUE` and that day's stored total **never mutates**.
- **Late Events as Adjustments:** Any financial event arriving after `day_closed` for that `(store_id, business_day)` appends a `day_adjustments` row in the **next open business day**, explicitly linked to `original_business_day`.
- **Deterministic Rebuild & 10M-Event Snapshots:** Replaying `events ORDER BY ingest_seq ASC` uses the unified pure `domain.projector.apply_event` fold and bulk-writes rebuilt tables via PostgreSQL `COPY`. Canonical `SHA-256` hashes `store_daily_totals` ordered by `(store_id, business_day)`. Verified `projection_snapshots` let 10M-event rebuilds restore the checkpoint and replay only the trailing events in ~1s with identical `SHA-256`.

---

## 4. Failure Modes & Mitigations

| Failure Mode | Impact / Hazard | Mitigation in Design |
| :--- | :--- | :--- |
| Duplicate event delivery / client retry | Double-counted sales, gift cards, or points | `UNIQUE(event_id)` with `ON CONFLICT DO NOTHING` inside the projection transaction. |
| Out-of-order `void` or `return` before `sale` | Negative orphan math or missed cancellation | `sales_index` void tombstone + `parked_returns` queue drained atomically on `sale` arrival. |
| Late event arrives after `02:00` day close | Corrupts Finance's reported closed-day total | Persisted `day_closed` boundary routes post-close effects exclusively to `day_adjustments` on the next open day. |
| API replica `kill -9` mid-batch | Partial batch or lost acknowledgment | PostgreSQL rolls back uncommitted tx; Nginx retries or terminal re-sends batch idempotently. |
| Concurrent online gift-card redemptions | Double-spend past card balance | Row-level `SELECT ... FOR UPDATE` on `gift_cards` + sorted advisory lock serializes concurrent spends. |
| Offline gift-card spending across `2–5` stores | Unbounded fraud exposure | Hybrid leases (`0` overspend) + capped fallback (`<= H_c`); reconnect flags card & logs exact overspend. |
| Concurrent offline loyalty burns | Divergent balances or unrecovered debt | Order-independent PN-Counter convergence + `burn_frozen` debt carryover + fraud flag below grace floor. |
| Corrupt snapshot during 10M rebuild | Incorrect totals hash | Validate `totals_sha256` on load; on mismatch, fall back to prior snapshot or full `ingest_seq = 1` replay. |

---

## 5. Deliberately Left Out & Residual Risks

- **Left Out:** Multi-currency FX conversion; terminal authentication/mTLS & RBAC; PCI-DSS/HSM card tokenization; multi-region active-active PostgreSQL (Patroni HA); and POS terminal UI/hardware drivers.
- **Residual Risks:** (1) Coordinated cloning of a physical gift card across $> K_{\max}$ simultaneous offline *unleased* stores can exceed $H_c$ proportionally to excess stores (mitigated by keeping $C_{\text{fallback}}$ small and issuing home-store leases); (2) single-primary Postgres vertical scaling caps peak write throughput before horizontal sharding by `store_id` would be needed.
