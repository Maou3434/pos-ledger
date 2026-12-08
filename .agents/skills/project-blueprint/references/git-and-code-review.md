# Git Workflow, Commits & Code Reviews

## Branching Model

- Keep `main` always releasable and CI-green.
- Do work on short-lived branches named `<type>/<short-slug>`:
  - `feat/user-auth`
  - `fix/null-token-crash`
  - `refactor/extract-parser`
  - `docs/update-setup`
  - `chore/bump-deps`
- Open a Pull Request into `main`, verify all Tier-2 CI checks pass, and squash-merge or rebase-merge cleanly.

## Conventional Commits

Format: `<type>(<optional-scope>): <imperative summary>`

Allowed types:
- `feat`: New user-facing capability
- `fix`: Bug fix
- `refactor`: Code restructure without behavior change
- `test`: Adding or updating tests only
- `docs`: Documentation or ADR updates
- `chore`: Tooling, dependencies, CI, or maintenance
- `perf`: Measurable performance improvement
- `ci`: CI/CD workflow changes

Rules:
- Keep commits atomic (one logical change per commit).
- Never mix unrelated formatting sweeps with functional changes.
- Never bypass hooks (`git commit --no-verify` is prohibited).

## Self-Review & PR Checklist

Before requesting review or merging a PR:
1. All Tier-1 and Tier-2 checks pass locally (formatter, linter, typechecker, tests, coverage `>= 80%`).
2. Diff has zero dead code, debug prints, commented-out blocks, or hardcoded secrets.
3. No new function exceeds `CCN <= 10` or ~60 lines; complex logic is decomposed cleanly.
4. `.github/pull_request_template.md` sections are filled out honestly (Summary, Testing Done, Risk/Rollback).
5. Run local SonarQube scan when available:
   ```powershell
   c:\ML_Projects\experiMENTAL\scan.ps1 -ProjectPath "<repo_root>"
   ```
   Resolve any new Bugs, Vulnerabilities, or high-severity Code Smells before merge.
