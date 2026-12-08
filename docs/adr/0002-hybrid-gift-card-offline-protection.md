# ADR-0002: Hybrid Offline Gift-Card Protection (Escrow Leases + Cumulative Epoch Fallback Cap)

- **Status:** Accepted
- **Date:** 2026-12-08

## Context

Fraud teams discovered gift cards being spent concurrently at multiple offline stores during up to 6-hour outages. We must enforce a configurable worst-case offline overspend hard limit ($H_c$), keep online redemption strictly exact, minimize unnecessary customer declines at offline registers, and ensure offline allowances cannot be multiplied by terminal restarts, retries, or reconnects.

## Decision

Adopt a **hybrid gift-card protection scheme** enforced both on offline terminals (`harness/mock_terminals.py`) and authoritatively inside central ingestion (`domain/gift_cards.py`, `repo/pg_projections.py`):
1. **Online redemption (`mode = "online"` or `POST /gift-cards/{id}/redeem`):** Strictly linearizable via `LOCK_NS_CARD` + `SELECT ... FOR UPDATE` against `balance_minor - leased_total_minor` (zero online overspend; unknown card raises `404`, insufficient funds raises `409`).
2. **Home / regional leased stores:** Central ledger grants explicit per-store escrow leases `(card_id, store_id, lease_id)` (`lease_epoch >= 1`, `leased_minor > 0`) such that $\sum_{s \in \mathcal{L}} l_{c,s} \le B_c$. Subsequent lease top-ups increment `leased_minor` while preserving `lease_id`/`lease_epoch`. Offline terminals at leased stores spend strictly within `leased_minor - spent_minor` (`0 <= spent_minor <= leased_minor`) and **never** fall back to $C_{\text{fallback}}$, yielding **zero overspend** across leased stores.
3. **Unleased offline stores (cumulative-until-replenished epoch budget):** Unleased stores use stable identity `(card_id, store_id, fallback_epoch)` tracked centrally in `gift_card_offline_usage`. Each unleased store shares a cumulative cap $C_{\text{fallback}} = \min(L_{\text{card}}, \lfloor H_c / K_{\max} \rfloor)$ across all terminals in `store_id` for the lifetime of `fallback_epoch` (incremented **only** when a positive `giftcard_issued` top-up restores `balance_minor >= 0`, never on `$0` top-ups, retries, or terminal restarts).
4. **Mandatory policy-binding evidence & central quarantine:** Offline redemptions must supply policy-binding evidence (`lease_id` for leased stores, `auth_epoch == fallback_epoch` for unleased stores; missing/malformed/stale/forged values are quarantined as `GC_INVALID_AUTH_EVIDENCE`). Central ingestion further validates `card_id` existence, lease/fallback remaining allowance, and the lease-reserving hard bound $\max(0, -(\text{balance\_minor} - \text{leased\_total\_minor} - \text{amount\_minor})) \le H_c$. Violations are recorded non-mutatingly in `quarantined_events` (`GC_UNKNOWN_CARD`, `GC_INVALID_AUTH_EVIDENCE`, `GC_EXCEEDS_LEASE_ALLOWANCE`, `GC_EXCEEDS_FALLBACK_ALLOWANCE`, `GC_EXCEEDS_HARD_OVERSPEND_BOUND`). Accepted spends pushing `balance_minor < 0` set `flagged_overspend = TRUE`, update `overspend_minor = -balance_minor`, and append incremental shortfalls to `gift_card_overspends`. Note: `lease_id` and `auth_epoch` enforce policy alignment/freshness, not cryptographic terminal authentication (which requires mTLS/HMAC signing).

## Consequences

- **Positive:**
  - Zero overspend at leased stores and a provable hard bound $\max(0, S - B_c) \le H_c$ centrally (even if $> K_{\max}$ cloned stores appear offline, via `GC_EXCEEDS_HARD_OVERSPEND_BOUND` quarantine).
  - Monotonic cumulative epoch budgeting prevents terminal restart/reconnect attacks from multiplying $C_{\text{fallback}}$.
  - Avoids blocking travelers/customers at unleased stores during outages (unlike pure escrow).
- **Negative / Trade-offs:**
  - More complex state (`gift_card_leases`, `gift_card_offline_usage`, `fallback_epoch`, `leased_total_minor`) than a pure per-card cap.
  - Local uncollected offline exposure can exceed $H_c$ before upload if a physical card is cloned across $> K_{\max}$ simultaneous offline unleased stores (bounded centrally on ingest via quarantine).
  - Tighter $C_{\text{fallback}}$ reduces fraud risk at the direct expense of higher offline decline friction at unleased stores.

## Alternatives Considered

1. **Pure Store Escrow Leases** — Zero overspend even under offline cloning, but causes 100% customer declines at any offline store without a pre-fetched lease.
2. **Per-Outage Resetting Fallback Cap** — Cannot be safely enforced without central coordination; terminal restarts/reconnects would let an attacker claim $N \cdot C_{\text{fallback}}$.
3. **Pure Per-Card Offline Limit** — Simple, but any card spent at $K$ offline stores suffers unbounded $K \cdot L_{\text{card}}$ overspend unless $L_{\text{card}}$ is tiny everywhere.
