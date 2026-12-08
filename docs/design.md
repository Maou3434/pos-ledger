# P2 Design Document — Offline-First POS Ledger with Gift Card Protection

**Scope & Targets:** 300 stores, 2,400 POS terminals, outages up to 6 hours, duplicated/out-of-order events up to 48 hours late. All monetary values and loyalty points are stored strictly as signed integer minor units (`BIGINT`, e.g., cents). Targets **Level 1 (Pass Bar)**, **Level 2 (Strong)**, and **Level 3 (Exceptional)** including convergent loyalty with a negative-balance policy and snapshot-accelerated 10M-event read-model rebuilds.

---

## 1. System Architecture

Two stateless FastAPI replicas (`api-1`, `api-2`) sit behind Nginx (`:8080`, configurable via `NGINX_PORT`) and serialize all durable state through a single **PostgreSQL 16** primary. A dedicated `scheduler` service runs idempotent timezone-aware `02:00` day-close (`STORE_TIMEZONE`), persists its progress in `scheduler_checkpoints`, and triggers checkpoint snapshots. No external message broker or cache is required: PostgreSQL acts as both the append-only event log (`events`) and the transactional projection store, guaranteeing atomic batch commits and zero stale-cache drift.

```mermaid
flowchart LR
    T["Offline Stores & Terminals (300 stores / 2,400 terminals)<br/>Local buffer + hybrid lease/fallback rules"] -->|Batch upload / Online GC / Queries| N["Nginx (:8080)"]
    H["Standalone Harness (harness/)<br/>generator · mock_terminals · load_runner<br/>invariant_checker · benchmark_10m"] -->|HTTP| N
    S["scheduler (pos_ledger.scheduler)<br/>02:00 Day-Close + Snapshots + Checkpoints"] -->|Authenticated POST /days/close, /admin/snapshot & /admin/scheduler-state| N
    N --> A1["FastAPI Replica: api-1"]
    N --> A2["FastAPI Replica: api-2"]
    A1 -->|ACID TX + Sorted Advisory Locks| PG[("PostgreSQL 16<br/>events (ingest_seq, payload_hash, provenance)<br/>store_daily_totals & day_adjustments<br/>sales_index & parked_returns<br/>gift_cards, leases, offline_usage & overspends<br/>loyalty_accounts & negative_events<br/>quarantined_events · scheduler_checkpoints · projection_snapshots")]
    A2 -->|ACID TX + Sorted Advisory Locks| PG
```

---

## 2. Data Model (PostgreSQL 16)

All 11 read-model tables plus `events`, `scheduler_checkpoints`, and `projection_snapshots` live in `src/pos_ledger/db/schema.sql` with explicit `CHECK` constraints enforcing monetary and invariant bounds at the database layer:

| Table | Key Columns & Constraints | Purpose |
| :--- | :--- | :--- |
| **`events`** | `ingest_seq BIGSERIAL PK`, `event_id UUID UNIQUE`, `event_type`, `store_id`, `terminal_id`, `occurred_at TIMESTAMPTZ`, `business_day DATE`, `payload JSONB`, `payload_hash TEXT NOT NULL`, `schema_version INT CHECK (>= 1)`, `batch_id UUID`, `terminal_seq BIGINT CHECK (>= 0)`, `received_at TIMESTAMPTZ` | Immutable, append-only source of truth with full provenance; `ingest_seq` defines the canonical replay order. |
| **`store_daily_totals`** | `(store_id, business_day) PK`, `gross_sales_minor >= 0`, `returns_minor >= 0`, `voids_minor >= 0`, `adjustments_minor`, `net_total_minor`, `is_closed`, `closed_at_seq` | Authoritative store-day read model; frozen once `is_closed = TRUE`. |
| **`day_adjustments`** | `adjustment_id BIGSERIAL PK`, `store_id`, `effective_business_day`, `original_business_day`, `source_event_id UNIQUE`, `delta_minor BIGINT CHECK (delta_minor <> 0)` | Books late post-close financial deltas into the next open day, linked to `original_business_day`. |
| **`sales_index`** | `sale_id UUID PK`, `store_id`, `business_day`, `amount_minor (> 0)`, `is_seen BOOLEAN`, `is_voided BOOLEAN`, `returned_minor >= 0` (`returned_minor <= amount_minor` when seen) | Tracks known sales, cumulative returns, and pre-arrival void tombstones (`is_seen = FALSE` until `sale` arrives). |
| **`parked_returns`** | `return_id UUID PK`, `sale_id UUID INDEX`, `store_id`, `business_day`, `amount_minor BIGINT CHECK (> 0)`, `resolved BOOLEAN` | Holds orphan returns arriving before their parent `sale`; resolved or quarantined atomically when `sale` or `void` arrives. |
| **`gift_cards`** | `card_id TEXT PK`, `balance_minor` (signed), `leased_total_minor >= 0`, `max_offline_overspend_minor >= 0`, `per_store_offline_cap_minor >= 0`, `flagged_overspend`, `overspend_minor >= 0`, `fallback_epoch >= 0` | Master gift-card state; online spends lock the row (`SELECT ... FOR UPDATE`). |
| **`gift_card_leases`** | `(card_id, store_id) PK`, `leased_minor > 0`, `spent_minor >= 0 AND <= leased_minor`, `lease_id UUID NOT NULL`, `lease_epoch INT CHECK (>= 1)` | Central escrow balances and stable `lease_id` granted to home/regional stores. |
| **`gift_card_offline_usage`** | `(card_id, store_id, fallback_epoch) PK`, `fallback_epoch >= 0`, `spent_minor >= 0` | Cumulative offline fallback spend per `(card_id, store_id, fallback_epoch)` across terminal restarts/reconnects. |
| **`gift_card_overspends`** | `overspend_id BIGSERIAL PK`, `card_id`, `store_id`, `event_id UNIQUE`, `overspend_minor BIGINT CHECK (> 0)`, `detected_at TIMESTAMPTZ` | Audit log of incremental offline overspends discovered upon reconnect. |
| **`loyalty_accounts`** | `account_id TEXT PK`, `earned_total >= 0`, `burned_total >= 0`, `balance = earned_total - burned_total`, `burn_frozen`, `fraud_flagged` | Convergent PN-Counter state + negative-balance enforcement flags. |
| **`loyalty_negative_events`** | `neg_id BIGSERIAL PK`, `account_id`, `store_id`, `event_id UNIQUE`, `resulting_balance < 0`, `fraud_flagged`, `occurred_at` | `ingest_seq`-ordered audit log emitted whenever an offline burn leaves `balance < 0`. |
| **`quarantined_events`** | `quarantine_id UUID PK`, `event_id UUID UNIQUE`, `event_type`, `store_id`, `entity_id`, `reason_code`, `detail`, `amount_minor > 0`, `detected_at TIMESTAMPTZ`, `resolved BOOLEAN` | Non-mutating audit log of rejected offline gift-card spends and invalid/excess returns. |
| **`scheduler_checkpoints`** | `job_name TEXT PK`, `last_closed_day DATE`, `updated_at TIMESTAMPTZ` | Durable scheduler checkpoint (excluded from read-model `TRUNCATE` during rebuilds). |
| **`projection_snapshots`** | `snapshot_seq BIGINT PK`, `schema_version INT` (`2`), `totals_sha256 TEXT`, `state_blob BYTEA`, `created_at` | Zlib-compressed v2 read-model checkpoint embedding all 7 projection hashes and `aggregate_sha256`. |

---

## 3. The Hard Core & Consistency Model

### 3.1 Exactly-Once Effects, Conflict Detection, Reconciliation & Lock Ordering

#### Explicit Advisory-Lock Ordering & 32-Bit `hashtext` Collision Trade-Off
Every batch transaction in `repo/pg_ingest.py` acquires:
1. Shared rebuild-boundary lock `pg_advisory_xact_lock_shared(LOCK_NS_REBUILD, 1)` (`99, 1`) — allowing concurrent batch writers with zero mutual contention while serializing cleanly against `rebuild`/`create_snapshot`.
2. Entity locks across namespaces `LOCK_NS_STORE = 1`, `LOCK_NS_CARD = 2`, `LOCK_NS_LOYALTY = 3`, and `LOCK_NS_SALE = 4` (canonicalized `sale_id` UUIDs via `str(UUID(...))`, falling back to `event_id` on `sale` when `sale_id` is omitted, and safely ignoring malformed IDs so projections return clean `422 InvalidEventError`).

Entity locks are acquired in SQL using a `MATERIALIZED` CTE (preventing PostgreSQL 12+ planner inlining/reordering):

```sql
WITH ordered_locks AS MATERIALIZED (
    SELECT t.ns, t.k, hashtext(t.k) AS lock_key
    FROM unnest(%s::int[], %s::text[]) AS t(ns, k)
    ORDER BY t.ns ASC, hashtext(t.k) ASC, t.k ASC
)
SELECT pg_advisory_xact_lock(ns, lock_key) FROM ordered_locks
```

- **32-bit `hashtext` Trade-Off:** PostgreSQL's two-argument `pg_advisory_xact_lock(int4, int4)` takes signed 32-bit integers, and `hashtext(text)` maps keys into `int4` (~65,536 birthday 50% collision threshold). Ordering the materialized CTE by `(ns ASC, hashtext(k) ASC, k ASC)` guarantees that even if two distinct keys `k1 != k2` collide on `hashtext(k1) == hashtext(k2)`, every concurrent transaction acquires the underlying `(ns, lock_key)` lock IDs in **strict monotonic order**. Collisions degrade solely into benign mutual exclusion with **zero deadlock risk** (whereas sorting only by `(ns, k)` in Python without `hashtext(k)` could invert `lock_key` acquisition order on collision). Scaling to millions of concurrent keys can adopt 64-bit `pg_advisory_xact_lock(bigint)` using `hashtextextended(t.k, 0)`.

#### Canonical `payload_hash` Conflict Detection
- `domain/hashing.py::compute_event_payload_hash` computes a SHA-256 hex digest over canonical UTF-8 JSON (`sort_keys=True, separators=(",", ":"), ensure_ascii=True`) of `{event_id, event_type, store_id, terminal_id, payload, schema_version, terminal_seq}` plus UTC ISO-8601 `occurred_at` and ISO-8601 `business_day` when `include_timestamps_in_hash=True` (default). Server-assigned `ingest_seq`, `batch_id`, and `received_at` are excluded so identical client retries produce the identical hash.
- **Deterministic & Idempotent Server Timestamps:**
  - `close_day(store_id, business_day)` derives `occurred_at` deterministically from `(business_day + 1 day, day_close_hour_local, store_timezone)` converted to UTC, so repeated `POST /days/close` calls produce identical `payload_hash` values and return `newly_closed: false`.
  - `redeem_online` accepts optional `occurred_at`; when omitted (server-stamped), it sets `include_timestamps_in_hash=False` so retries with identical `{event_id, card_id, store_id, terminal_id, amount_minor}` succeed idempotently (`200`), while differing payloads under the same `event_id` raise `409 Conflict` even across `api-1`/`api-2` and across the `02:00` day cutoff.
- **Enforcement:** `_deduplicate_batch` rejects intra-batch `event_id` hash mismatches before SQL insert. `_insert_events_bulk` runs `INSERT INTO events (...) ON CONFLICT (event_id) DO NOTHING RETURNING event_id, ingest_seq` and queries `SELECT event_id, payload_hash FROM events WHERE event_id = ANY(%s::uuid[])` for skipped IDs. Any mismatch raises `EventConflictError`, rolling back the entire transaction. Because `UNIQUE(event_id)` serializes concurrent `INSERT`s across `api-1` and `api-2` even across different `store_id`s, conflicting replicas commit one winner and fail the second with `409`.

#### Two-Tier Reconciliation Policy (Quarantine vs. Hard Batch Rollback)
1. **Quarantine (`quarantined_events`) for Asynchronous / Offline Violations:**
   - Applies to offline gift-card violations (`GC_UNKNOWN_CARD`, `GC_INVALID_AUTH_EVIDENCE`, `GC_EXCEEDS_LEASE_ALLOWANCE`, `GC_EXCEEDS_FALLBACK_ALLOWANCE`, `GC_EXCEEDS_HARD_OVERSPEND_BOUND`) and invalid/excess returns (`RETURN_EXCEEDS_SALE`, `RETURN_ON_VOIDED_SALE`), both immediate and deferred (`parked_returns`).
   - Persists the immutable `events` row (preserving `event_id` dedup/conflict detection) and writes a `QuarantinedEvent` row with deterministic `quarantine_id = uuid5(NAMESPACE_DNS, f"pos-ledger:quarantine:{event_id}")` and deterministic `detected_at = triggering_event.occurred_at` (never wall-clock `now()`, ensuring identical `quarantine_sha256` across memory, PostgreSQL, and `rebuild`).
   - **Zero Financial Mutation:** Never alters `store_daily_totals`, `day_adjustments`, `sales_index.returned_minor`, `gift_cards.balance_minor`, `gift_cards.overspend_minor`, `gift_card_leases.spent_minor`, or `gift_card_offline_usage.spent_minor`.
   - **Batch Contract:** `accepted + duplicates + quarantined == len(events)` holds on every successful `POST /events/batch` (`deferred_quarantined` separately reports prior-batch `parked_returns` drained & quarantined during this batch).
2. **Hard Batch Transaction Rollback (`BatchRollbackErrorOut`) for Integrity, Schema & Online Violations:**
   - Applies to `EventConflictError` (`409 EVENT_PAYLOAD_CONFLICT`), `InsufficientFundsError` (`409 INSUFFICIENT_FUNDS` on online gift-card/loyalty burns), `LeaseLimitExceededError` (`409 LEASE_LIMIT_EXCEEDED`), `EntityNotFoundError` (`404 ENTITY_NOT_FOUND` on online gift-card operations), and `InvalidEventError` (`422 INVALID_EVENT`).
   - Rolls back the entire transaction (both PostgreSQL and `InMemoryLedgerRepository` staged state), writing zero rows and returning `{detail, error_code, event_id, batch_rolled_back: true}`.

#### Sale / Return / Void State Machine
Every `SaleRecord` maintains `0 <= returned_minor` and (once `is_seen = TRUE`) `returned_minor <= amount_minor`:
- **`sale(sale_id, amount_minor)`:**
  - If `is_seen = TRUE`: idempotent no-op.
  - If `is_voided = TRUE` (pre-arrival void tombstone): set `amount_minor`, `is_seen = TRUE`; if open day, add `amount_minor` to both `gross_sales_minor` and `voids_minor` (net `0`); drain all unresolved `parked_returns` for `sale_id` into `quarantined_events` (`RETURN_ON_VOIDED_SALE`).
  - If new sale: create `SaleRecord(is_seen=True)`, book `+amount_minor` sale delta, then drain `parked_returns` ordered by `return_id ASC`: each parked return fitting within `remaining = amount_minor - returned_minor` increments `returned_minor` and books `-amount_minor`; any excess parked return is marked `resolved = TRUE` and quarantined (`RETURN_EXCEEDS_SALE`).
- **`return(sale_id, amount_minor)`:**
  - Acquires `LOCK_NS_SALE` and locks `sales_index` row `FOR UPDATE`.
  - If unseen (`sale is None` or `not is_seen and not is_voided`): park in `parked_returns(resolved=FALSE)` without altering totals.
  - If `is_voided`: quarantine (`RETURN_ON_VOIDED_SALE`), zero mutation.
  - If `is_seen and not is_voided`: if `returned_minor + amount_minor <= amount_minor`, increment `returned_minor` and book `-amount_minor`; else quarantine (`RETURN_EXCEEDS_SALE`), zero mutation.
- **`void(sale_id)`:**
  - **Void after partial return is allowed** and reverses only `unreturned = amount_minor - returned_minor`, keeping `gross_sales - returns - voids == 0` for the sale lifecycle.
  - If `sale is None`: insert pre-arrival void tombstone (`is_seen=False, is_voided=True`) and drain any already-parked returns into `quarantined_events` (`RETURN_ON_VOIDED_SALE`).
  - If already `is_voided`: idempotent no-op.
  - Else: set `is_voided = True`, drain `parked_returns` into `quarantined_events` (`RETURN_ON_VOIDED_SALE`), and if `is_seen` and `unreturned > 0`, book `void` delta `unreturned` on `(sale.store_id, sale.business_day)` (or `day_adjustments` if that day is closed).

---

### 3.2 Hybrid Offline Gift-Card Protection & Hard Overspend Bound Proof

#### Stable Offline Authorization Identities & Budget Semantics
1. **Budget Semantics — Cumulative-Until-Replenished Epoch Budget:**
   - Unleased fallback allowances use a **cumulative-until-replenished epoch budget** keyed by `(card_id, store_id, fallback_epoch)` in `gift_card_offline_usage`, rather than a per-outage reset.
   - *Why not per-outage reset?* Without central coordination during partitions, a terminal or attacker could force repeated restarts, retries, or reconnects to claim $N \times C_{\text{fallback}}$ across $N$ synthetic outages. Tying cumulative spend to a centrally incremented `fallback_epoch` makes the store allowance strictly monotonic across terminal restarts, retries, and reconnects, and shared across all terminals in `store_id`.
2. **Authorization Identities & Replenishment Rules:**
   - **Leased Store Identity:** `(card_id, store_id, lease_id)` in `gift_card_leases` (`lease_epoch >= 1`, `lease_id = payload.get("lease_id") or uuid5(NAMESPACE_DNS, f"pos-ledger:lease:{card_id}:{store_id}:{lease_epoch}")`). Subsequent `giftcard_lease_granted` top-ups for the same `(card_id, store_id)` increment `leased_minor += amount_minor` while preserving `lease_id` and `lease_epoch` so in-flight store receipts remain valid. A leased store with `leased_minor > 0` draws **exclusively** from `leased_minor - spent_minor` and **never** falls back to $C_{\text{fallback}}$. **Mandatory evidence:** offline redemptions at a leased store must present `payload["lease_id"]` matching the active lease (missing, malformed, or mismatched `lease_id` is quarantined as `GC_INVALID_AUTH_EVIDENCE`).
   - **Unleased Store Identity:** `(card_id, store_id, fallback_epoch)` in `gift_card_offline_usage`. `fallback_epoch` starts at `0` on `gift_cards` and increments **only** when a `giftcard_issued` top-up adds `balance_minor > 0` **and** brings `existing.balance_minor >= 0` (also resetting `overspend_minor = 0`, while preserving `flagged_overspend` and `gift_card_overspends` as immutable audit history). `$0` top-ups (`balance_minor == 0`), retries, and terminal restarts never advance `fallback_epoch`. **Mandatory evidence:** offline redemptions at an unleased store must not carry `lease_id` and must supply integer `payload["auth_epoch"] == card.fallback_epoch` (missing, non-int/bool, stale, or future `auth_epoch` is quarantined as `GC_INVALID_AUTH_EVIDENCE`).
   - **Non-Cryptographic Boundary:** `lease_id` and `auth_epoch` are **policy-binding and freshness identifiers** proving which lease or fallback epoch a terminal observed — they are **not** cryptographic credentials against untrusted/spoofed terminals (which require per-terminal mTLS or HMAC-signed payloads).

#### Central Enforcement & Unleased Hard Bound Reservation
- **Online Redemption (`POST /gift-cards/{id}/redeem` or `mode="online"`):** Acquires `SELECT ... FOR UPDATE` on `gift_cards` (under `LOCK_NS_CARD`). Available online funds are `balance_minor - leased_total_minor`. Approves iff `amount_minor <= available`; otherwise raises `InsufficientFundsError` (`409 Conflict`). Unknown card raises `EntityNotFoundError` (`404`).
- **Offline Redemption (`mode="offline"`):**
  - Unknown card -> quarantine `GC_UNKNOWN_CARD`.
  - Leased store (`lease.leased_minor > 0`): require and validate `lease_id` (`GC_INVALID_AUTH_EVIDENCE` on missing/malformed/mismatch), enforce `lease.spent_minor + amount_minor <= lease.leased_minor` (else quarantine `GC_EXCEEDS_LEASE_ALLOWANCE`), then update `lease.spent_minor += amount_minor`, `card.leased_total_minor -= amount_minor`, `card.balance_minor -= amount_minor`.
  - Unleased store: reject supplied `lease_id` and require `auth_epoch == card.fallback_epoch` (`GC_INVALID_AUTH_EVIDENCE` on missing/invalid/stale), enforce `usage.spent_minor + amount_minor <= C_fallback` where $C_{\text{fallback}} = \min\left(L_{\text{card}}, \left\lfloor \frac{H_c}{K_{\max}} \right\rfloor\right)$ (else quarantine `GC_EXCEEDS_FALLBACK_ALLOWANCE`), and enforce the **lease-reserving hard overspend check**:
    $$\max(0, -(\text{balance\_minor} - \text{leased\_total\_minor} - \text{amount\_minor})) \le H_c$$
    (else quarantine `GC_EXCEEDS_HARD_OVERSPEND_BOUND`). Subtracting `leased_total_minor` ensures unspent escrowed store leases remain fully backed without pushing total exposure past $H_c$ when leased stores later redeem their escrowed balances.

#### Formal Hard Overspend Bound Proof ($\max(0, S - B_c) \le H_c$)
Let $B_c \ge 0$ be the card's funded balance in the current epoch $e$ (or remaining balance at epoch start), $\mathcal{L}$ be the set of leased stores with granted leases $\{l_{c,s}\}_{s \in \mathcal{L}}$ and $L_c = \sum_{s \in \mathcal{L}} l_{c,s} \le B_c$, $O$ be cumulative accepted online spends, $x_s$ be cumulative accepted offline spends at leased store $s \in \mathcal{L}$, and $y_s$ be cumulative accepted offline spends at unleased store $s \in \mathcal{U}$ in epoch $e$.

**Stated Assumptions (Demonstrated Against Code & Schema):**
1. **Linearizable Online Escrow Reservation:** Online redemptions serialize under `LOCK_NS_CARD` + `SELECT ... FOR UPDATE` and enforce $O \le B_c - L_c$ (`pg_projections.py` / `domain/gift_cards.py`), while lease grants enforce $L_c \le B_c - O$. Thus $O + L_c \le B_c$.
2. **Store-Level Monotonic Spend Counter:** Within each store $s$, terminals share a persistent monotonic spend counter keyed by `(card_id, store_id, lease_id)` or `(card_id, store_id, fallback_epoch)` across restarts, retries, and reconnects, enforced both by `mock_terminals` locally and authoritatively by `gift_card_leases.spent_minor` / `gift_card_offline_usage.spent_minor` centrally.
3. **Strict Lease vs. Fallback Disjointness:** Any store $s \in \mathcal{L}$ (`leased_minor > 0`) is bound strictly by $x_s \le l_{c,s}$ (`CHECK (spent_minor <= leased_minor)`) and never draws from $C_{\text{fallback}}$ (`GC_EXCEEDS_LEASE_ALLOWANCE`).
4. **Central-Only Epoch Advancement:** `fallback_epoch` advances only on central positive replenishment (`giftcard_issued` with `balance_minor > 0` restoring `balance_minor >= 0`); clients cannot reset or advance `fallback_epoch`.
5. **Central Hard-Bound Guard Against $> K_{\max}$ Cloned Stores:** Even if an adversary clones a card across $|\mathcal{U}| > K_{\max}$ distinct unleased stores while offline, central ingestion enforces $\max(0, -(\text{balance\_minor} - \text{leased\_total\_minor} - \text{amount\_minor})) \le H_c$ (`GC_EXCEEDS_HARD_OVERSPEND_BOUND`), quarantining excess submissions with zero balance mutation.

**Proof:**
Under Assumptions (1)–(4) with $|\mathcal{U}| \le K_{\max}$ unleased stores in epoch $e$:
- Online + leased spend satisfies $O + \sum_{s \in \mathcal{L}} x_s \le (B_c - L_c) + \sum_{s \in \mathcal{L}} l_{c,s} = B_c$.
- Unleased spend satisfies $\sum_{s \in \mathcal{U}} y_s \le |\mathcal{U}| \cdot C_{\text{fallback}} \le K_{\max} \cdot \left\lfloor \frac{H_c}{K_{\max}} \right\rfloor \le H_c$.
- Therefore total accepted spend is:
$$S = O + \sum_{s \in \mathcal{L}} x_s + \sum_{s \in \mathcal{U}} y_s \le B_c + H_c$$
- Hence worst-case overspend is bounded by:
$$\max(0, S - B_c) \le H_c$$
Under Assumption (5), if $|\mathcal{U}| > K_{\max}$ cloned stores submit offline spends concurrently, central ingestion enforces the exact same $\max(0, S - B_c) \le H_c$ invariant (preserving unspent `leased_total_minor`) by quarantining any spend that would breach $H_c$. Whenever `balance_minor < 0`, `flagged_overspend = TRUE`, `overspend_minor = -balance_minor`, and incremental overspends are appended to `gift_card_overspends`.

---

### 3.3 Convergent Loyalty Balances (PN-Counter + Online Mode & Audit Semantics)

- **Order-Invariant Account State:** `loyalty_accounts` implements an operation-based **PN-Counter** (`earned_total`, `burned_total`, `balance = earned_total - burned_total`, deduplicated by `event_id`). Because integer addition is commutative and associative and `burn_frozen` (`balance < 0`) + sticky `fraud_flagged` (`balance < LOYALTY_NEGATIVE_GRACE_FLOOR`, default `-500`) depend strictly on `balance` (with `burn_frozen` cleared once `loyalty_earn` restores `balance >= 0`, while `fraud_flagged` stays sticky once set below `grace_floor`), **`loyalty_accounts` converges identically across every arrival permutation**.
- **`ingest_seq`-Ordered Audit Trail vs. State:** `loyalty_negative_events` records the `resulting_balance` at the moment an offline burn leaves `balance < 0` in canonical `ingest_seq` order (and `gift_card_overspends` similarly records incremental overspend in `ingest_seq` order). Differential and permutation tests explicitly verify full `loyalty_accounts` state convergence across arbitrary arrival orders and deterministic `loyalty_sha256` for fixed `ingest_seq` order.
- **Online vs. Offline Burn Policy (`mode`):** `loyalty_burn` validates `mode` in `{"online", "offline"}` (default `"offline"`; any other value raises `422 InvalidEventError`). Offline burns follow the commutative PN-counter rule. `mode = "online"` enforces `account is not None and not account.burn_frozen and account.balance >= points` — rejecting frozen, unknown, or insufficient accounts with `409 InsufficientFundsError` (full batch rollback, zero row creation).

---

### 3.4 Timezone-Aware `02:00` Day-Close, Safe Rebuild Boundary & Full-Projection Checksums

- **Timezone-Aware `02:00` Day-Close Cutoff (`STORE_TIMEZONE`):**
  - `LedgerConfig.store_timezone` and `Settings.store_timezone` (default `"UTC"`, validated via `zoneinfo.ZoneInfo`) govern both `domain/totals.py::business_day_for_timestamp` and `scheduler.py::due_close_cutoff_day`.
  - Naive `datetime` timestamps (lacking `tzinfo`/`utcoffset`) are rejected at both HTTP schema validation (`EventIn`, `GiftCardOnlineRedeemIn` -> `422`) and domain/scheduler layers (`InvalidEventError` / `ValueError`), even when `business_day` is explicitly provided.
  - `scheduler.py` persists `last_closed_day` in `scheduler_checkpoints` via `GET/PUT /admin/scheduler-state` (paginating `/totals` at `limit=200` so 300+ stores across multiple days are never truncated) and survives restarts without re-closing already-closed days.
- **Atomic Day-Close & Consecutive-Day `_find_next_open_day()`:**
  - `repo/pg_projections.py::_ensure_store_day` inserts `ON CONFLICT DO NOTHING` and acquires `SELECT is_closed FROM store_daily_totals WHERE store_id = %s AND business_day = %s FOR UPDATE`.
  - When `is_closed = TRUE`, `_book_delta_safe` loops through `_find_next_open_day` (scanning `is_closed = TRUE` rows in `ORDER BY business_day ASC`), locks each candidate open row `FOR UPDATE`, and re-verifies `is_closed == FALSE` before applying `adjustments_minor` and inserting `day_adjustments(source_event_id UNIQUE)`.
  - `project_day_closed` runs under both `(LOCK_NS_STORE, store_id)` and the `store_daily_totals` row lock.
- **Safe Rebuild Boundary (`LOCK_NS_REBUILD = 99`):**
  - `rebuild_read_models_pg` and `create_snapshot_pg` acquire exclusive `pg_advisory_xact_lock(99, 1)` first, while `ingest_batch_pg` acquires shared `pg_advisory_xact_lock_shared(99, 1)` first.
  - Exclusive lock drains in-flight ingest transactions, blocks new writers during the rebuild transaction, captures the quiescent `MAX(ingest_seq)` high-water mark, truncates and `COPY`-loads all 11 read-model tables (explicitly **excluding** `scheduler_checkpoints`), and commits atomically. Concurrent readers continue serving pre-rebuild MVCC snapshots at `50+ req/s` until swap, with zero deadlocks because `LOCK_NS_REBUILD` always precedes entity locks.
- **7-Projection Checksums, `SNAPSHOT_SCHEMA_VERSION = 2` & Complete 10M Benchmark:**
  - `domain/hashing.py::compute_projection_checksums` hashes all 7 independent projection groups: `store_totals_sha256` (alias of `compute_totals_sha256`), `adjustments_sha256`, `sales_index_sha256`, `parked_returns_sha256`, `gift_cards_sha256` (cards + leases + offline usage + overspends), `loyalty_sha256` (accounts + negative events), `quarantine_sha256`, plus `aggregate_sha256` (SHA-256 over the ordered JSON list of all 7 digests).
  - `SNAPSHOT_SCHEMA_VERSION = 2` serializes all 11 read-model tables plus embedded `totals_sha256` and `aggregate_sha256`. `deserialize_ledger_state` validates schema version and both digests, falling back to prior snapshots or full `ingest_seq = 1` replay on mismatch.
  - `harness/benchmark_10m.py` seeds a complete 10M-event workload (`9.94M` bulk `loyalty_earn` + `10k` pre-snapshot mixed + `50k` tail mixed spanning all 11 tables/7 projection groups), constructs a full 7-projection v2 snapshot at `9,950,000`, and verifies `totals_sha256`, `aggregate_sha256`, all 7 individual projection hashes, and all 11 SQL table row counts against an independent full-state oracle.
- **SQL-Pushed Totals Pagination & Decoupled Checksum:**
  - `GET /totals` and `GET /stores/{store_id}/totals` push `WHERE`, keyset `(store_id, business_day) > (...)` `cursor` filtering, and `LIMIT`/`OFFSET` directly into PostgreSQL (`pg_queries.py`), returning `next_cursor` and omitting the full-table SHA-256 scan unless `include_checksum=true` or `GET /totals/checksum` is explicitly requested.

---

## 4. Failure Modes & Mitigations

| Failure Mode | Impact / Hazard | Mitigation in Design |
| :--- | :--- | :--- |
| Duplicate event delivery / client retry | Double-counted sales, gift cards, or points | `UNIQUE(event_id)` + `ON CONFLICT DO NOTHING` inside the projection transaction. |
| Same `event_id` reused with different payload | Silent data corruption or divergent state | Canonical SHA-256 `payload_hash` checked intra-batch & against stored `events`; mismatch fails atomically with `409 EVENT_PAYLOAD_CONFLICT`. |
| Invalid/excess offline gift card or over-return | Negative phantom cards or over-refunds | Quarantined non-mutatingly into `quarantined_events` (`accepted + duplicates + quarantined == len(events)`) with deterministic `detected_at`. |
| Out-of-order `void` or `return` before `sale` | Negative orphan math or missed cancellation | `sales_index` void tombstone + `parked_returns` queue drained/quarantined atomically on `sale` or `void` arrival. |
| Late event arrives after `02:00` day close | Corrupts Finance's reported closed-day total | Persisted `day_closed` boundary + `FOR UPDATE` `_find_next_open_day()` routes post-close effects exclusively to `day_adjustments`. |
| Concurrent rebuild during active batch ingest | Lost trailing events or torn projections | `LOCK_NS_REBUILD` exclusive-vs-shared advisory lock boundary captures quiescent `MAX(ingest_seq)` and swaps 11 tables atomically. |
| API replica `kill -9` mid-batch | Partial batch or lost acknowledgment | PostgreSQL rolls back uncommitted tx; Nginx retries or terminal re-sends batch idempotently. |
| Concurrent online gift-card redemptions | Double-spend past card balance | Row-level `SELECT ... FOR UPDATE` on `gift_cards` + sorted advisory lock serializes concurrent spends (`409` on insufficient funds). |
| Offline gift-card spending across `2–5` stores | Unbounded fraud exposure | Hybrid leases (`0` overspend) + cumulative epoch fallback cap (`<= H_c`) + central hard-bound quarantine; reconnect flags card & logs overspend. |
| Concurrent offline loyalty burns | Divergent balances or unrecovered debt | Order-independent PN-Counter convergence + `burn_frozen` debt carryover + sticky fraud flag below grace floor + strict `mode="online"` check. |
| Corrupt snapshot during 10M rebuild | Incorrect totals or projection hashes | Validate `SNAPSHOT_SCHEMA_VERSION = 2`, `totals_sha256`, and `aggregate_sha256` on load; fall back to prior snapshot or full `ingest_seq = 1` replay. |
| Unauthorized admin, day-close, or provisioning access | Unauthenticated rebuilds, closes, card grants, or audit reads | Constant-time `X-Admin-Token` / `Authorization: Bearer` check (`ADMIN_API_TOKEN`) on `/admin/*`, `/reconciliation/*`, `POST /days/close`, `POST /gift-cards`, `POST /gift-cards/{id}/leases`, and `GET /gift-cards/overspends`; `APP_ENV=production` fails closed (`ValidationError` / `503`) when token is unset. |

---

## 5. Deliberately Left Out & Residual Risks

- **Left Out:** Multi-currency FX conversion; per-terminal mTLS certificates & cryptographic payload signing (beyond policy-binding `lease_id`/`auth_epoch` and shared `ADMIN_API_TOKEN`); PCI-DSS/HSM card tokenization; multi-region active-active PostgreSQL (Patroni HA); and POS terminal UI/hardware drivers.
- **Residual Risks:**
  1. **Coordinated offline cloning across $> K_{\max}$ unleased stores & non-cryptographic evidence:** Locally offline registers cannot detect concurrent clones until reconnect, and policy-binding `lease_id`/`auth_epoch` UUID/integer identifiers do not cryptographically authenticate an untrusted terminal; central ingestion enforces `overspend_minor <= H_c` (`GC_EXCEEDS_HARD_OVERSPEND_BOUND` quarantine) upon upload, while keeping $C_{\text{fallback}}$ small and issuing home-store leases limits local uncollected exposure.
  2. **Single-primary PostgreSQL scaling & 32-bit `hashtext` collisions:** All writes serialize on one PostgreSQL 16 primary; at millions of distinct concurrent entity keys, migrating from 32-bit `hashtext` to 64-bit `hashtextextended` prevents benign lock-bucket false sharing.
  3. **Monolithic Snapshot Cardinality (`sales_index`):** `projection_snapshots` stores a single zlib-compressed JSON blob covering all 11 tables; if `sales_index` grows to tens of millions of active historical sales (rather than bounded active retention or loyalty-dominated workloads), snapshots should be partitioned by date/shard or stored via incremental table checkpoints.
