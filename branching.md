# Trunk-Based Development & Branching Policy: `cdc-lab`

## 0. Effective Date & Bootstrap Exception
- This policy takes effect from **milestone M01**, once the GitHub remote (`origin`), `main` branch protection, and "Automatically delete head branches" are configured.
- **Bootstrap exception:** The initial documentation-only commits (specifications, runbooks, and this policy) were committed directly to `main` before any remote or CI existed. This exception is closed; no further direct commits to `main` are permitted after M01 begins.

---

## 1. Core Principle: Single Trunk (`main`)
`cdc-lab` strictly follows **Trunk-Based Development (TBD)**:
- **`main` is the single long-lived branch** and MUST remain green, buildable, and releasable at all times.
- **Prohibited Branches:** Long-lived integration or environment branches (`develop`, `dev`, `staging`, `qa`, `release/*`, or multi-milestone feature branches) are strictly prohibited.

---

## 2. Short-Lived Branches & Naming
Every milestone or discrete change runs on a single short-lived branch created from the latest `origin/main`:

| Prefix | Usage | Example |
|---|---|---|
| `feat/m<NN>-<slug>` | Milestone feature implementation (1 milestone = 1 branch = 1 PR) | `feat/m01-maven-compose-skeleton` |
| `fix/<slug>` | Bug fix or outage remediation (including hotfixes) | `fix/silver-lsn-snapshot-guard` |
| `test/<slug>` | Test-only additions or test hardening | `test/sink-dlq-poison-pill` |
| `refactor/<slug>` | Behavior-preserving restructuring | `refactor/extract-cursor-codec` |
| `docs/<slug>` | Documentation updates | `docs/update-api-errors` |
| `ci/<slug>` | CI/CD workflow or gate updates | `ci/add-codeql-phase` |
| `chore/<slug>` | Dependency or tooling maintenance | `chore/bump-iceberg-1.7.2` |

### 2.1 Lifespan Rule
- Target branch lifespan is **≤ 48 hours** from creation to merge.
- If a milestone cannot be delivered as a complete, tested vertical slice within 48 hours, **split the milestone in [plan.md](plan.md)** into smaller milestones (each still vertically complete) rather than letting the branch age.

### 2.2 Sync & Push Rules
- Keep branches current with `main` by rebasing before final CI verification:
  ```bash
  git fetch origin
  git rebase origin/main
  git push --force-with-lease origin <branch>
  ```
- `git push --force-with-lease` is permitted **only on your own short-lived branch**. Force pushes of any kind to `main` are prohibited.
- Each PR must be small, focused, and scoped to **one milestone** from [plan.md](plan.md).

---

## 3. Merge Strategy & `main` Branch Protection
- **No Direct Pushes to `main`:** All changes enter `main` via Pull Request (no direct pushes, no force pushes, no branch deletion).
- **Linear History:** Merge PRs using **Squash and Merge** only, with a Conventional Commit title including the milestone scope (e.g., `feat(m03): implement LSN-guarded Iceberg sink`).
- **Single Required Status Check:** Branch protection requires exactly one status check: **Phase 16 `CI gate`**. The CI gate aggregates all 16 phases defined in [.github/ci-cd-rules.md](.github/ci-cd-rules.md) and fails if any applicable phase fails. Phases that do not apply to a change (by path filter) report an explicit `skipped` result that the gate evaluates under the rules in `ci-cd-rules.md`; skipping is never decided ad hoc in a PR.
- **Who Merges:** AI agents MUST NOT merge their own PRs unless the repository owner has explicitly granted merge authority for that run. Agents stop after the PR is open and the CI gate is green, then report the PR link.

---

## 4. Milestone Completion & Branch Cleanup (Mandatory)

### 4.1 Mark the Milestone `DONE` Inside the PR
- The milestone's status in [plan.md](plan.md) is changed to `DONE` **in the same PR** that delivers it, together with the PR number and a verification summary (checks run, results).
- Do not record the merge commit SHA in `plan.md`: squash-merging creates the SHA only after merge, and recording it would require a direct commit to `main`. The SHA is recoverable at any time with:
  ```bash
  git log --oneline --grep "(m03)" origin/main
  ```

### 4.2 Delete the Branch (Remote & Local)
- **Remote:** GitHub "Automatically delete head branches" removes the branch on merge. If disabled, run `git push origin --delete <branch>`.
- **Local:** Squash-merged branches are not recognized as merged by `git branch -d`. Confirm the PR is merged first, then force-delete:
  ```bash
  gh pr view <pr-number> --json state --jq .state   # must print MERGED
  git checkout main
  git pull --ff-only origin main
  git fetch --prune
  git branch -D <branch>
  ```

### 4.3 Zero Stale Branches
Agents and contributors MUST NOT leave merged or abandoned branches in the repository. An abandoned branch is closed (PR closed with a reason) and deleted remotely and locally.

---

## 5. Releases, Tags & Hotfixes
- **Releases:** Tagged directly on `main` using Semantic Versioning (`v0.1.0`, `v0.2.0`), never via `release/*` branches.
- **Hotfixes:** Branch from `main` (`fix/<slug>`), pass the Phase 16 CI gate, squash-merge into `main`, and delete the branch immediately.
- **Feature Flags:** Configuration flags control only whether a **complete, tested** capability is enabled at runtime. Code behind a flag is subject to every rule in [AGENTS.md](AGENTS.md): no stubs, no `TODO` placeholders, full test coverage, and the 80% coverage gate. Flags MUST NOT be used to merge unfinished work.
