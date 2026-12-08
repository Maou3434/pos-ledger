---
name: project-blueprint
description: >-
  Use this skill whenever starting or scaffolding a new project, setting up CI/CD,
  testing, linting, pre-commit hooks, SonarQube, or directory architecture from
  scratch, or when asked to enforce engineering best practices in a repository.
---

# Project Engineering Blueprint

Standardizes new repositories from Commit 1 with a 5-layer quality setup (formatting/linting, static analysis/SAST, complexity metrics, automated testing, and structured code review), clean directory architecture, and Git hygiene.

## When to Activate

- The user starts a new project or asks to scaffold a repo with best practices.
- A workspace lacks `AGENTS.md`, CI workflows, pre-commit hooks, or a working test runner.
- The user asks how to structure code, write tests, commit changes, or run SonarQube checks under this blueprint.

## Commit-1 Bootstrap Procedure

1. **Determine the target stack(s)**:
   - Supported stacks: `python`, `typescript`, `rust`, `devops`.
   - Ask briefly if the stack is not obvious from the workspace or user prompt.
2. **Scaffold the blueprint files into the repository root**:
   - Prefer running the bundled bootstrapper script:
     ```powershell
     powershell -NoProfile -ExecutionPolicy Bypass -File "<skill_or_blueprint_root>\scripts\bootstrap.ps1" `
       -TargetDir "<repo_root>" -Stacks python -ProjectName "<project-name>" -InitGit
     ```
     (Pass comma-separated stacks for polyglot repos, e.g. `-Stacks python,typescript,devops`.)
   - If running manually without the script, copy `resources/core/` (or `core/`) into the repo root, copy `SKILL.md` + `references/` into `.agents/skills/project-blueprint/`, copy each `stacks/<stack>/` overlay (merging `.gitignore.append` and `.pre-commit.append.yaml`), and replace `pos-ledger`, `pos_ledger`, and `pos-ledger`.
3. **Install dependencies and pre-commit hooks**:
   - Install `pre-commit` (`uv tool install pre-commit` or `pip install pre-commit`) and run `pre-commit install` and `pre-commit install --hook-type commit-msg`.
   - Initialize stack dependencies (`uv sync --all-extras` for Python, `npm install` for TypeScript, `cargo fetch` for Rust).
4. **Verify Commit-1 green state before committing**:
   - Run the stack's formatter check, linter, typechecker, and smoke test suite until every check passes locally.
5. **Create Commit 1**:
   - Stage files cleanly (never stage `.env` or secrets) and commit using Conventional Commits:
     `git commit -m "chore: initialize project with quality gates and test pipeline"`

## Day-to-Day Engineering Playbooks

Read only the reference relevant to the current task:

- **Quality gates, thresholds, and SonarQube**: [references/quality-gates.md](./references/quality-gates.md)
- **Testing discipline, AAA pattern, and mocking**: [references/testing-playbook.md](./references/testing-playbook.md)
- **Directory architecture, module boundaries, and ADRs**: [references/architecture-and-structure.md](./references/architecture-and-structure.md)
- **Git branching, Conventional Commits, and PR reviews**: [references/git-and-code-review.md](./references/git-and-code-review.md)

## Local SonarQube Scan

Whenever a local SonarQube server is running at `http://localhost:9000`, run a full local scan from `c:\ML_Projects\experiMENTAL` before opening a PR:

```powershell
c:\ML_Projects\experiMENTAL\scan.ps1 -ProjectPath "<repo_root>"
```
