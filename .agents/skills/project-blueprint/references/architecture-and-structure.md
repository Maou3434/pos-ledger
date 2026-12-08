# Architecture & Directory Structure

## Core Design Principle: Separate Pure Core from I/O

Keep business/domain logic pure, typed, and decoupled from frameworks, databases, HTTP clients, and filesystem I/O.

- **`domain` / `core` modules**: Pure functions, immutable data structures, validation rules, and domain errors. Zero imports from web frameworks, ORMs, or OS/network clients.
- **`adapters` / `infra` / `cli` / `api` modules**: Thin wrappers that parse external input, call core logic, persist or send results, and map errors.

## Standard Repository Layout

```text
<project-root>/
├── AGENTS.md                   # Concise non-negotiable agent contract
├── README.md                   # Quickstart, setup, architecture overview
├── CHANGELOG.md                # Release history (Keep a Changelog)
├── sonar-project.properties    # SonarQube key, sources, exclusions, coverage paths
├── .pre-commit-config.yaml     # Tier-1 fast local hooks
├── .coderabbit.yaml            # Automated PR reviewer rules
├── .github/
│   ├── pull_request_template.md
│   └── workflows/
│       ├── quality-core.yml    # Gitleaks + Lizard + optional SonarQube Cloud
│       └── ci-<stack>.yml      # Stack-specific lint, typecheck, test, audit
├── docs/
│   └── adr/
│       └── 0000-template.md    # Architectural Decision Records
├── scripts/                    # Helper automation (ShellCheck/PSScriptAnalyzer clean)
├── src/                        # Application / library source code
└── tests/
    ├── unit/
    ├── integration/
    └── e2e/
```

### Stack Notes

- **Python (`src/<package_name>/`)**: Use `src/` layout so tests always import the installed package rather than accidentally importing from CWD. Keep `pyproject.toml` as the single config file for `uv`, Ruff, Mypy, and Pytest.
- **TypeScript (`src/`)**: Strict ESM (`NodeNext`), `strict: true`, `noUncheckedIndexedAccess: true`. Keep entrypoints (`index.ts` / `cli.ts`) thin and export testable modules.
- **Rust (`src/lib.rs` + `src/bin/`)**: Put core library logic in `lib.rs` (and submodules) and keep `main.rs` a thin binary wrapper so both unit tests (`#[cfg(test)]`) and integration tests (`tests/*.rs`) can exercise the crate directly.

## Documentation & ADR Hygiene

- Write a short ADR in `docs/adr/NNNN-short-title.md` whenever introducing a major dependency, changing data storage, altering public API contracts, or choosing between architectural patterns.
- Update `README.md` when setup commands, environment variables, or architecture change.
- Update `CHANGELOG.md` under `[Unreleased]` for user-visible features, fixes, or breaking changes.
