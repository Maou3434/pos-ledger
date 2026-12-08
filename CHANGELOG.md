# Changelog

All notable changes to **pos-ledger** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Initial project scaffold with pre-commit hooks, CI quality gates, and Commit-1 smoke tests (`python`, `devops`).
- Docker Compose topology (`postgres:16-alpine`, `api-1`, `api-2`, `nginx:1.27-alpine`, `scheduler`) and `harness/` verification suite.
- P2 Design Document (`docs/design.md`) and ADRs (`0001`–`0004`).
- Pure domain core (`pos_ledger.domain`) implementing idempotent event projection, out-of-order void/orphan-return resolution, hybrid escrow-lease + bounded-cap gift-card protection, commutative PN-counter loyalty with negative-balance freeze/flagging, canonical `SHA-256` hashing, and compressed snapshots.
- PostgreSQL 16 repository (`pos_ledger.repo`) with sorted advisory locks, `SELECT ... FOR UPDATE` online gift-card debits, `COPY`-based snapshot rebuilds, FastAPI endpoints (`pos_ledger.api`), and `02:00` day-close scheduler.
- Standalone `harness/` (100k-event generator + oracle, 40-card offline store simulator, 50+ req/s concurrent load runner, invariant checker, and 10M-event snapshot benchmark) plus unit, integration, and E2E worked-example suites.
- Clean submission packager script (`scripts/package_submission.ps1`).
