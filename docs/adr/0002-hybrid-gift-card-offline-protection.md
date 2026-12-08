# ADR-0002: Hybrid Offline Gift-Card Protection (Escrow Leases + Bounded Fallback Cap)

- **Status:** Accepted
- **Date:** 2026-12-08

## Context

Fraud teams discovered gift cards being spent concurrently at multiple offline stores during up to 6-hour outages. We must enforce a configurable worst-case offline overspend hard limit ($H_c$), keep online redemption strictly exact, and minimize unnecessary customer declines at offline registers.

## Decision

Adopt a **hybrid gift-card protection scheme**:
1. **Online redemption:** Strictly linearizable via `SELECT ... FOR UPDATE` against `balance_minor - leased_total_minor` (zero online overspend).
2. **Home / regional leased stores:** Central ledger grants explicit per-store escrow leases $l_{c,s}$ such that $\sum_{s \in \mathcal{L}} l_{c,s} \le B_c$. Offline terminals spend strictly within $l_{c,s}$, guaranteeing **zero overspend** across leased stores.
3. **Unleased offline stores (fallback):** Enforce a per-card, per-store offline cap $C_{\text{fallback}} = \min(L_{\text{card}}, \lfloor H_c / K_{\max} \rfloor)$, where $H_c$ is the configured overspend limit and $K_{\max}$ is the maximum expected concurrent offline unleased stores.
4. **Reconnect reconciliation:** Any spend pushing `balance_minor < 0` sets `flagged_overspend = TRUE`, clamps usable balance to `0`, and logs the exact overspend amount in `gift_card_overspends`.

## Consequences

- **Positive:**
  - Zero overspend at leased stores and a provable hard bound $\le H_c$ across up to $K_{\max}$ simultaneous unleased offline stores.
  - Avoids blocking travelers/customers at unleased stores during outages (unlike pure escrow).
- **Negative / Trade-offs:**
  - More complex state (`gift_card_leases` + `leased_total_minor` accounting) than a pure per-card cap.
  - Residual risk: physical card cloning across $> K_{\max}$ simultaneous offline unleased stores can exceed $H_c$.
  - Tighter $C_{\text{fallback}}$ reduces fraud risk at the direct expense of higher offline decline friction at unleased stores.

## Alternatives Considered

1. **Pure Store Escrow Leases** — Zero overspend even under cloning, but causes 100% customer declines at any offline store without a pre-fetched lease.
2. **Pure Per-Card Offline Limit** — Simple, but any card spent at $K$ offline stores suffers unbounded $K \cdot L_{\text{card}}$ overspend unless $L_{\text{card}}$ is tiny everywhere.
