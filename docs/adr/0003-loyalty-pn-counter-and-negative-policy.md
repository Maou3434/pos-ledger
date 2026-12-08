# ADR-0003: Commutative PN-Counter for Loyalty Balances and Negative-Balance Policy

- **Status:** Accepted
- **Date:** 2026-12-08

## Context

Customers can earn and burn loyalty points at multiple offline stores simultaneously. Batches arrive out of order and up to 48 hours late. Merged loyalty balances must converge identically regardless of upload order, and the system must define clear behavior when concurrent offline burns push an account negative.

## Decision

Model each loyalty account as an operation-based **PN-Counter** (`earned_total` and `burned_total`, deduplicated by `event_id` in `events`), where `balance = earned_total - burned_total`. Because integer addition is commutative and associative, every arrival order converges to the identical balance.

When `balance < 0`:
1. **Debt carryover + Burn-freeze:** Retain the negative balance as debt and set `burn_frozen = TRUE`, blocking further online/synced burns until subsequent `loyalty_earn` events bring `balance >= 0`.
2. **Grace threshold & Fraud flagging:** Log every negative-balance event; if `balance < LOYALTY_NEGATIVE_GRACE_FLOOR` (default `-500`), set `fraud_flagged = TRUE` for manual review.

## Consequences

- **Positive:**
  - Mathematically guaranteed order-independent convergence without vector clocks or cross-store coordination.
  - Prevents runaway loyalty abuse once synced while preserving fair debt recovery for legitimate accidental double-burns.
- **Negative / Trade-offs:**
  - While offline, a terminal without the latest `burn_frozen` sync may still accept an offline burn within its local grace rules, bounded by reconnect freeze.

## Alternatives Considered

1. **Courtesy write-off (clamp to 0)** — Encourages intentional parallel offline burn abuse ("free points" on every outage).
2. **Ordered per-account log with HLC replay** — Unnecessarily complex and equivalent to addition when deltas are purely additive/subtractive, unless rule-dependent point expiration is required later.
