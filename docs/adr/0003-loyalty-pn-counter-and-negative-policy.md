# ADR-0003: Commutative PN-Counter for Loyalty Balances and Negative-Balance Policy

- **Status:** Accepted
- **Date:** 2026-12-08

## Context

Customers can earn and burn loyalty points at multiple offline stores simultaneously. Batches arrive out of order and up to 48 hours late. Merged loyalty balances must converge identically regardless of upload order, online burns must enforce strict freeze/balance checks, and the system must clearly separate order-invariant account state from `ingest_seq`-ordered negative-balance audit logs.

## Decision

Model each loyalty account as an operation-based **PN-Counter** (`earned_total` and `burned_total`, deduplicated by `event_id` in `events`), where `balance = earned_total - burned_total` (`CHECK (earned_total >= 0 AND burned_total >= 0 AND balance = earned_total - burned_total)`).

1. **Burn `mode` validation & online vs. offline semantics:**
   - `loyalty_burn` validates `mode` in `{"online", "offline"}` (default `"offline"`; any other value raises `422 InvalidEventError`).
   - **`mode = "offline"` (commutative PN-Counter):** Always converges identically for `loyalty_accounts` (`earned_total`, `burned_total`, `balance`, `burn_frozen`, `fraud_flagged`) regardless of event arrival order.
   - **`mode = "online"` (strict synchronous check):** Enforces `account is not None and not account.burn_frozen and account.balance >= points`; otherwise raises `InsufficientFundsError` (`409 Conflict`, full batch rollback, zero row creation).
2. **Negative-balance policy (`balance < 0`):**
   - **Debt carryover + Burn-freeze:** Retain the negative balance as debt and set `burn_frozen = TRUE`, blocking online burns until subsequent `loyalty_earn` events bring `balance >= 0` (clearing `burn_frozen`).
   - **Grace threshold & sticky fraud flagging:** Whenever an offline burn leaves `balance < 0`, append an entry to `loyalty_negative_events` ordered by canonical `ingest_seq`; if `balance < LOYALTY_NEGATIVE_GRACE_FLOOR` (default `-500`), set `fraud_flagged = TRUE` (sticky for manual review even after debt repayment).

## Consequences

- **Positive:**
  - Mathematically guaranteed order-independent convergence of `loyalty_accounts` state without vector clocks or cross-store coordination.
  - Strict `mode = "online"` enforcement prevents frozen or underfunded accounts from burning points synchronously.
  - Clear distinction between order-invariant account state and `ingest_seq`-ordered audit history (`loyalty_negative_events`).
- **Negative / Trade-offs:**
  - While offline, a terminal without the latest `burn_frozen` sync may still accept an offline burn within its local grace rules, bounded by reconnect freeze.
  - `loyalty_negative_events` snapshots historical `resulting_balance` at `ingest_seq` arrival time, so `loyalty_sha256` is deterministic for a fixed `ingest_seq` order while `loyalty_accounts` itself is invariant across any arrival permutation.

## Alternatives Considered

1. **Courtesy write-off (clamp to 0)** — Encourages intentional parallel offline burn abuse ("free points" on every outage).
2. **Ordered per-account log with HLC replay** — Unnecessarily complex and equivalent to addition when deltas are purely additive/subtractive, unless rule-dependent point expiration is required later.
