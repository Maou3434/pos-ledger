# ADR-0001: PostgreSQL Event Log with Synchronous Transactional Projections

- **Status:** Accepted
- **Date:** 2026-12-08

## Context

The POS ledger must ingest batches of duplicated, out-of-order events across two stateless API replicas while serving store-day total queries at 50 req/s without ever exposing a partially applied batch, and must support exact online gift-card debits and deterministic read-model rebuilds.

## Decision

Use **PostgreSQL 16** as both the append-only event log (`events` ordered by `ingest_seq BIGSERIAL`) and the synchronous read-model store (`store_daily_totals`, `day_adjustments`, `sales_index`, `parked_returns`, `gift_cards`, `loyalty_accounts`). Every ingested batch inserts new events with `ON CONFLICT (event_id) DO NOTHING` and updates all affected read models inside **one ACID database transaction**.

## Consequences

- **Positive:**
  - Zero partially applied batches visible to concurrent readers (MVCC snapshot isolation).
  - Exact online gift-card linearizability via `SELECT ... FOR UPDATE` without distributed lock coordination.
  - Eliminates dual-write / eventual-consistency lag between an external broker and read tables.
  - Simpler `docker compose` footprint (`postgres`, `api-1`, `api-2`, `nginx`).
- **Negative / Trade-offs:**
  - All write throughput funnels through a single PostgreSQL primary.
  - Long-running batch transactions contend on shared store-day rows if batches span many stores without lock-ordering (`ORDER BY store_id, business_day`).

## Alternatives Considered

1. **PostgreSQL + Kafka/RabbitMQ async consumers** — Adds broker operational complexity and eventual-consistency lag where 50 req/s readers can trail recent batch acknowledgments; unnecessary at 300-store scale.
2. **PostgreSQL + Redis distributed locks** — Introduces split-brain lock-expiry hazards on online gift-card debits compared to native ACID `SELECT ... FOR UPDATE`.
