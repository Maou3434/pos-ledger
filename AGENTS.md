# Engineering Rules & Agent Contract

This file is the non-negotiable baseline for **pos-ledger**. Every human contributor and AI coding agent must follow these rules from Commit 1 onward.

For detailed workflows, stack commands, and templates, read [SKILL.md](./.agents/skills/project-blueprint/SKILL.md) and its `references/` playbooks.

## 1. Architecture & Code Quality

- **Separate pure logic from I/O**: Keep business/domain rules in pure, typed functions inside `src/`. Keep CLI, HTTP, database, and filesystem code in thin adapter modules.
- **Complexity ceiling**: Keep every function at Cyclomatic Complexity `CCN <= 10`, `<= 60` lines, and `<= 5` parameters. Split complex flows into small, well-named helpers with early returns.
- **No duplication & no dead code**: Extract shared helpers instead of duplicating logic. Never leave commented-out code, stray `print`/`console.log` debug statements, or unused imports.
- **Explicit error handling**: Fail loudly with clear, contextual errors. Never swallow exceptions silently.

## 2. Testing Discipline

- **Commit-1 green pipeline**: The repository must always have a runnable test suite, coverage reporting, and passing CI checks from the first commit.
- **Regression-first bug fixes**: For any bug report, write a failing test reproducing the bug *before* fixing the implementation, then verify the fix turns it green.
- **Test every feature**: New behavior requires tests using the **Arrange–Act–Assert (AAA)** pattern covering happy paths, edge/boundary cases, and error paths.
- **Test pyramid**: Put fast, isolated unit tests in `tests/unit/`, real adapter/boundary tests in `tests/integration/`, and critical user journeys in `tests/e2e/`.
- **Coverage bar**: Maintain `>= 80%` line coverage on `src/`. Mock only at external I/O boundaries—never mock the system under test.

## 3. Two-Tier Quality Gates

- **Tier 1 (Local `pre-commit`)**: Fast checks on every commit—formatting, linting, Gitleaks secret detection, ShellCheck/Hadolint, and Conventional Commit message validation.
- **Tier 2 (CI Pull Request gates)**: Strict checks—format check, lint, strict typecheck, full test suite with `>= 80%` coverage, Lizard complexity (`CCN <= 10`), dependency vulnerability audit, and optional SonarQube Cloud scan.
- **Never bypass gates**: Do NOT run `git commit --no-verify`, weaken thresholds, or add `# noqa`, `// eslint-disable`, `# type: ignore`, or `#[allow(...)]` without an inline justification explaining why it is unavoidable.
- **Never commit secrets**: Credentials, tokens, and `.env` files stay out of Git. Use `.env.example` for documentation.

## 4. Git, Branches & Reviews

- **Branching**: Keep `main` always green. Work on short-lived branches (`feat/<slug>`, `fix/<slug>`, `refactor/<slug>`, `docs/<slug>`, `chore/<slug>`) and merge via Pull Request.
- **Conventional Commits**: Use `<type>(<optional-scope>): <imperative summary>` (`feat`, `fix`, `refactor`, `test`, `docs`, `chore`, `perf`, `ci`). Keep commits small and atomic.
- **PR hygiene**: Complete `.github/pull_request_template.md` accurately and ensure CI is green before merge.

## 5. Documentation & Definition of Done

- Write an Architecture Decision Record in `docs/adr/` when adding major dependencies, changing storage/schemas, or making cross-cutting design choices.
- Update `README.md` and `CHANGELOG.md` whenever behavior, configuration, or setup steps change.
- **Before claiming any task is complete**, run the project's formatter, linter, typechecker, and test suite, and report only directly observed results.
