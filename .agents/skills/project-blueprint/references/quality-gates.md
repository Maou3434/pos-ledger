# Quality Gates & Tooling Matrix

## Five-Layer Quality Architecture

| Method | Primary Focus | Default Tools | Enforced At |
| :--- | :--- | :--- | :--- |
| **Linting & Formatting** | Style consistency & common bug patterns | Ruff (Python), ESLint + Prettier (TS/JS), `rustfmt` + Clippy (Rust), ShellCheck + Hadolint (DevOps) | Local IDE + `pre-commit` + CI |
| **Static Analysis & SAST** | Code smells, duplication, type safety & security flaws | Mypy (Python), `tsc` (TS), `cargo-deny` (Rust), Gitleaks, SonarQube | `pre-commit` (Gitleaks) + CI PR gates + local SonarQube |
| **Complexity Metrics** | Readability & refactoring candidates | Lizard (`CCN <= 10`, length `<= 60`, params `<= 5`), Ruff `C901`, ESLint `complexity`, Clippy cognitive complexity | CI PR gate + periodic audits |
| **Automated Testing** | Functional accuracy & regression prevention | Pytest + `pytest-cov`, Vitest + Playwright, `cargo test` + `cargo-llvm-cov` | Every commit/PR in CI (`>= 80%` coverage) |
| **Code Reviews** | Architecture, business logic & maintainability | GitHub PR template + self-review checklist + CodeRabbit | Pre-merge on every PR into `main` |

## Two-Tier Enforcement Policy

1. **Tier 1 — Fast Local `pre-commit` (must stay fast, under ~10s)**:
   - Trailing whitespace, EOF newline, YAML/JSON/TOML syntax check, large-file guard, merge-conflict marker check.
   - `gitleaks` secret detection.
   - `conventional-pre-commit` on `commit-msg` hook.
   - Fast formatters/linters: Ruff (`--fix` / `ruff-format`), Prettier/ESLint, `rustfmt`, ShellCheck, Hadolint.
2. **Tier 2 — Strict CI PR Gates (blocking on pull requests)**:
   - Format check + lint check (zero warnings/errors).
   - Strict type checking (`mypy` / `tsc --noEmit` / `cargo clippy -- -D warnings`).
   - Full test suite + coverage threshold (`>= 80%`).
   - Lizard complexity gate (`lizard -C 10 -L 60 -a 5 src/`).
   - Dependency vulnerability audit (`pip-audit`, `npm audit --audit-level=high`, `cargo deny check`).
   - Optional SonarQube Cloud scan (`vars.SONAR_PROJECT_KEY` + `secrets.SONAR_TOKEN`).

## Thresholds & Non-Negotiables

- **Cyclomatic Complexity (CCN)**: `<= 10` per function. Refactor into small, single-purpose helpers with early returns rather than suppressing warnings.
- **Function Size & Arity**: `<= 60` lines, `<= 5` parameters (group cohesive parameters into a typed config/DTO object when needed).
- **Test Coverage**: `>= 80%` line/statement coverage on `src/`.
- **Suppression Rule**: Never use `--no-verify`, `# noqa`, `// eslint-disable`, `# type: ignore`, or `#[allow(...)]` unless accompanied by a brief inline reason explaining why the exception is unavoidable.

## Local vs Cloud SonarQube

- **Local dev scans**: Run `c:\ML_Projects\experiMENTAL\scan.ps1 -ProjectPath "<repo_root>"` against the local Docker SonarQube server (`http://localhost:9000`). Ensure `coverage.xml` (Python) or `lcov.info` (TS/Rust) is generated beforehand so SonarQube reports coverage accurately.
- **CI PR gate (optional)**: In GitHub repo settings, add variable `SONAR_PROJECT_KEY` (and `SONAR_ORGANIZATION` for SonarCloud) plus secret `SONAR_TOKEN`. Until set, `quality-core.yml` skips the cloud job cleanly so CI stays green.
