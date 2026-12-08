# Changelog

All notable changes to **pos-ledger** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Initial project scaffold with pre-commit hooks, CI quality gates, and Commit-1 smoke tests (`python`, `devops`).
- Docker Compose topology (`postgres:16-alpine`, `api-1`, `api-2`, `nginx:1.27-alpine`) and `harness/` placeholder.
- P2 Design Document (`docs/design.md`) and ADRs (`0001`–`0004`) covering event sourcing, hybrid gift-card protection, loyalty PN-counter convergence, and 02:00 day-close with snapshots.
