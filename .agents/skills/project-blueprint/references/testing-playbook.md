# Testing Playbook

## Core Discipline

1. **Day-1 Green Pipeline**: Commit 1 always ships a working test runner, coverage config, and at least one passing smoke test so CI is green from the very first push.
2. **Regression-First Bug Fixes**: When fixing a bug, write a failing test that reproduces the exact bug *first*, confirm it fails for the right reason, then implement the fix and verify all tests pass.
3. **Feature Testing**: Every new feature or public behavior ships with tests covering:
   - Happy path(s)
   - Boundary / empty / edge inputs
   - Error / failure paths
4. **Determinism**: Tests must never depend on wall-clock time, real network calls, random unseeded state, or test execution order.

## Test Pyramid & Directory Placement

- **`tests/unit/` (70–80%)**: Fast, isolated, pure logic tests; zero network, zero disk/DB I/O (or uses in-memory fakes). Run in milliseconds.
- **`tests/integration/` (15–25%)**: Verifies adapters against real boundaries (filesystem, SQLite/Postgres container, HTTP router, CLI entrypoint).
- **`tests/e2e/` (5–10%)**: Critical user journeys only (e.g., Playwright browser flows or full CLI/container smoke runs).

## AAA Structure (Arrange – Act – Assert)

Write every test with clear separation and a descriptive name (`test_<unit>_<scenario>_<expected_outcome>`):

```python
def test_calculate_discount_vip_user_applies_twenty_percent() -> None:
    # Arrange
    subtotal = 100.0
    tier = "vip"

    # Act
    total = apply_discount(subtotal, tier)

    # Assert
    assert total == 80.0
```

## Mocking Boundaries

- **Mock/fake at the I/O boundary**, not internal domain helpers.
- Prefer lightweight fakes or dependency injection (passing a `Clock`, `Repository`, or `HttpClient` protocol/interface) over brittle deep monkeypatching.
- Never mock the system under test itself.

## Stack Test & Coverage Commands

- **Python**: `uv run pytest` (uses `pyproject.toml` defaults to emit `coverage.xml` and enforce `--cov-fail-under=80`).
- **TypeScript / JS**: `npm run test:coverage` (Vitest v8 provider emits `coverage/lcov.info` and checks 80% thresholds); `npm run test:e2e` for Playwright.
- **Rust**: `cargo test` for unit/integration tests; `cargo llvm-cov --all-features --workspace --lcov --output-path lcov.info --fail-under-lines 80` for coverage.
