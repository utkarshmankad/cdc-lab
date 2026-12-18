# CI/CD Gate Rules: `cdc-lab`

This file is the canonical definition of the **16-phase CI/CD pipeline** required by [specs.md §5.3](../specs.md) and enforced on `main` per [branching.md](../branching.md). Workflow files in `.github/workflows/` MUST implement exactly these rules. If a workflow and this file disagree, the workflow is wrong.

---

## 1. Triggers

| Trigger | Scope | Path filtering |
|---|---|---|
| `pull_request` → `main` | All 16 phases, subject to the applicability matrix (§3) | **Yes** |
| `push` → `main` (post-merge) | All 16 phases¹ | **No**: every phase runs |
| `schedule` (nightly, 02:00 UTC) | All 16 phases¹ + 5 failure experiments and the TLS smoke test (§6) | **No** |
| `workflow_dispatch` | All 16 phases¹ + the failure experiments, in 1 or 3 consecutive rounds, and the TLS smoke test (§6) | **No** |

¹ Phase 2 (PR hygiene) has no PR to inspect on these events. Phase 1 marks it `not-applicable` with reason `non-pr-event`, so the gate accepts its `skipped` result (§2). No other phase may use this reason.

- `pull_request_target` is **prohibited**.
- PR runs use `concurrency: { group: ci-${{ github.ref }}, cancel-in-progress: true }`. `main` and nightly runs never cancel in progress.

---

## 2. Required Status Check

- Branch protection on `main` requires **exactly one** status check: **`Phase 16 / CI gate`**.
- Phase 16 runs with `if: always()`, `needs:` every phase 1–15, and passes **only if** every phase result is either:
  - `success`, or
  - `skipped` **and** Phase 1 marked that phase `not-applicable` for this change.
- Any `failure`, `cancelled`, `timed_out`, or **unexpected** `skipped` (a skip Phase 1 did not mark as allowed) fails the gate.
- The gate logic lives in `scripts/ci/ci-gate.sh` and is unit-tested (§7.4).

---

## 3. Phase 1 Change Classification & Applicability Matrix

### 3.1 Change Classes
Phase 1 (`scripts/ci/detect-state.sh`) diffs the PR against its merge base and assigns one or more classes:

| Class | Paths |
|---|---|
| `docs` | `**/*.md` (excluding `.github/**`), `docs/**`, `LICENSE` |
| `spec-contract` | `api.md`, `database.md`, `contracts/**` |
| `java` | `pom.xml`, `modules/**`, `.mvn/**`, `mvnw*` |
| `infra` | `docker-compose*.yml`, `.env.example`, `infra/**` |
| `scripts` | `scripts/experiments/**` |
| `ci` | `.github/**`, `scripts/ci/**` |

Any file matching no class is treated as `java` (fail-safe: unknown paths run the full pipeline).

### 3.2 Project-State Detection (Capability Markers)
The project is built incrementally ([plan.md](../plan.md)), so a phase can only run once the thing it checks exists. Phase 1 therefore records, per phase, whether its **capability marker** is present in the checked-out tree:

| Phase(s) | Marker (all must exist) | Reason while absent |
|---|---|---|
| 5, 6, 7, 9, 13 | `pom.xml` | `no-maven-project` |
| 8 | `pom.xml` and `contracts/openapi.yaml` | `no-maven-project` / `no-api-contract` |
| 12 | `pom.xml` and at least one `modules/*/Dockerfile` or `infra/*/Dockerfile` | `no-maven-project` / `no-container-images` |
| 14 | `docker-compose.yml` and `scripts/ci/smoke.sh` | `no-compose-stack` / `no-smoke-harness` |
| 15 | `docker-compose.yml` and `scripts/experiments/perf-flash-sale.sh` | `no-compose-stack` / `no-perf-harness` |

Phases 1–4, 10, 11 and 16 have no marker: they always run when the path filter selects them, and their Maven-, Compose- or infra-specific steps activate when the corresponding files exist.

- **Markers are one-way.** On a PR, Phase 1 also evaluates every marker on the merge base. If a marker was satisfied on the base and is not satisfied on the PR head (for example `docker-compose.yml` or `scripts/ci/smoke.sh` deleted), Phase 1 **fails**, so a phase can never be switched off by removing its subject.
- `infra/kafka-connect/Dockerfile` is also checked one-way by Phase 1, although it switches on no phase by itself: once it exists, Phase 3 `compose-budget.sh` requires exactly 3 `connect-N` services, so the Connect HA requirement can never be switched off again (owner decision, 2026-12-12, M02).
- The complete set of allowed `not-applicable` reasons is: `path-filter` (§3.3, PR runs only), the six marker reasons in the table above, and `non-pr-event` (Phase 2 only, §1). Any other skip fails the gate.

### 3.3 Applicability Matrix (PR runs only)

| Phase | `docs` only | `spec-contract` | `java` | `infra` | `scripts` | `ci` |
|---|:-:|:-:|:-:|:-:|:-:|:-:|
| 1 Detect project state | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| 2 PR hygiene | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| 3 Repo guards (PII, secrets, workflows) | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |
| 4 Format and style | — | — | ✅ | ✅ | ✅ | ✅ |
| 5 Build and compile | — | ✅ | ✅ | ✅ | ✅ | ✅ |
| 6 Unit tests | — | — | ✅ | — | — | ✅ |
| 7 Integration tests | — | — | ✅ | ✅ | — | ✅ |
| 8 Contract / OpenAPI and Avro schema check | — | ✅ | ✅ | ✅ | — | ✅ |
| 9 Static analysis (SpotBugs + FindSecBugs) | — | — | ✅ | — | — | ✅ |
| 10 CodeQL (SAST) | — | — | ✅ | — | — | ✅ |
| 11 Dependency vulnerabilities | — | — | ✅ | ✅ | — | ✅ |
| 12 Container build and image scan | — | — | ✅ | ✅ | ✅ | ✅ |
| 13 Coverage gate | — | — | ✅ | — | — | ✅ |
| 14 Smoke test | — | — | ✅ | ✅ | ✅ | ✅ |
| 15 Performance test | — | — | ✅ | ✅ | ✅ | ✅ |
| 16 CI gate | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |

Rules:
- A PR with several classes runs the **union** of applicable phases.
- **`ci` class runs every phase.** A change to workflows or CI scripts can never skip the gates it could weaken.
- `spec-contract` runs Phase 8 so that edits to [api.md](../api.md) or [database.md](../database.md) are checked against the implemented contracts.
- Phases 5 and 12 run for every class that runs Phases 14/15, so the smoke and performance stacks always start from images built and scanned in the same run.

---

## 4. Phase Definitions

Every phase job declares `timeout-minutes` and least-privilege `permissions:` (default `contents: read`).

| # | Phase | Tooling / Command | Pass criteria | Timeout |
|---|---|---|---|---:|
| 1 | **Detect project state** | `scripts/ci/detect-state.sh` | Emits change classes + per-phase `applicable`/`not-applicable` outputs as JSON | 5 |
| 2 | **PR hygiene** | `scripts/ci/pr-hygiene.sh` | PR title is a Conventional Commit (`^(feat\|fix\|test\|refactor\|docs\|ci\|chore)(\(m\d{2}\|[a-z0-9-]+\))?: .+`); branch name matches [branching.md §2](../branching.md); `feat/mNN-*` PRs change `plan.md` for milestone `mNN` only and mark it `DONE` with `PR #<n>` and every checklist box ticked ([branching.md §4.1](../branching.md)); PR body contains a **Verification** section. Skipped on `push`/`schedule`. | 5 |
| 3 | **Repo guards (PII, secrets, workflows)** | `gitleaks` (full history on nightly, diff on PR); `scripts/ci/pii-guard.sh`; `scripts/ci/forbidden-files.sh`; `actionlint`; `scripts/ci/workflow-guard.sh`; `scripts/ci/compose-budget.sh` | Zero secrets; zero PII patterns (emails, phone numbers, PANs) outside `example.com`/`example.org` synthetic allowlist; no `.env`, `*.pem`, `*.key`, `target/`, `.idea/`, `*.log`; workflows pass §5; compose: sum of `mem_limit` across **all services in all profiles** ≤ **8,192 MiB**, 3× ZooKeeper / Kafka, 3× Connect once `infra/kafka-connect/Dockerfile` exists or any `connect-N` service is declared (Connect arrives in M03; one-way, §3.2), `min.insync.replicas=2`, `unclean.leader.election.enable=false`, every Java service sets `-Xms`, `-Xmx`, `-XX:MaxMetaspaceSize`, `-XX:+ExitOnOutOfMemoryError`; the same for the result with `docker-compose.tls.yml` | 10 |
| 4 | **Format and style** (incl. shell, compose, Prometheus, Alertmanager & Grafana config lint) | `./mvnw -B spotless:check checkstyle:check` (when a Maven project exists); `shellcheck` on `scripts/**`; `bats scripts/ci/tests/`; `docker compose config -q`; `promtool check rules infra/prometheus/*.rules.yml` and `promtool check config`; `amtool check-config infra/alertmanager/alertmanager.yml`; `jq empty` on every Grafana dashboard JSON plus a UID-uniqueness check | Zero violations; all configs parse and validate | 10 |
| 5 | **Build and compile** | `./mvnw -B -DskipTests package` (Temurin 21) | All modules compile; `-Werror` on javac warnings | 15 |
| 6 | **Unit tests** | `./mvnw -B test` | 100% pass; no Docker; JaCoCo exec uploaded | 15 |
| 7 | **Integration tests** | `./mvnw -B verify -Pintegration` (Testcontainers) | 100% pass; JaCoCo exec uploaded | 30 |
| 8 | **Contract / OpenAPI and Avro schema check** | `scripts/ci/openapi-parity.sh`: semantic diff (`openapi-diff`/`oasdiff`) of the spec generated by `control-plane-api` vs. the committed `contracts/openapi.yaml`, plus a check that every `errorCode` in `contracts/openapi.yaml` appears in the [api.md §4](../api.md) catalogue and vice versa; `./mvnw -B verify -Pcontracts` (Avro compatibility matrix in [testing.md §4](../testing.md)) | Zero contract drift; error catalogues identical; all compatibility assertions pass | 20 |
| 9 | **Static analysis (SpotBugs + FindSecBugs)** | `./mvnw -B spotbugs:check` with FindSecBugs | Zero SpotBugs findings at threshold `Medium`; **every** FindSecBugs (`SECURITY` category) pattern enforced at any rank, including `Low`; exclusions per §5.4 | 15 |
| 10 | **CodeQL (SAST)** | `github/codeql-action` languages `java-kotlin`, `actions`; query suite `security-extended` | Zero `error`/`warning` alerts introduced; `security-events: write` on this job only | 30 |
| 11 | **Dependency vulnerabilities** | `actions/dependency-review-action` (PR); `trivy fs --scanners vuln` on `pom.xml` tree | No `HIGH`/`CRITICAL` with a fix available; no GPL/AGPL-licensed Maven runtime dependency (applies to code linked into project modules; separately-run third-party containers such as MinIO and Grafana are out of scope) | 10 |
| 12 | **Container build and image scan** | `docker buildx build` per module image; `trivy image` | Builds succeed; no `HIGH`/`CRITICAL` with a fix available; images run as non-root; base images pinned by digest | 25 |
| 13 | **Coverage gate** | `jacoco:merge` (unit + integration) → `jacoco:check` | ≥ **80% line** and ≥ **80% branch** per Maven module (`common-observability`, `cdc-sink`, `control-plane-api`, `traffic-generator`); no module is exempt | 10 |
| 14 | **Smoke test** | `scripts/ci/smoke.sh` against full 22-container `docker compose up` | All steps in [testing.md §6](../testing.md) pass; `docker stats` total ≤ 8,192 MiB | 25 |
| 15 | **Performance test** | `docker compose --profile load up -d traffic-generator`, then `scripts/experiments/perf-flash-sale.sh` (5-minute workload) | All thresholds in [testing.md §7.2](../testing.md) | 20 |
| 16 | **CI gate** | `scripts/ci/ci-gate.sh` | §2 rules | 5 |

### 4.1 Phase Dependency Graph
```text
1 ─┬─> 2
   ├─> 3 ──> 4 ──> 5 ─┬─> 6 ──> 7 ──> 13
   │                  ├─> 8
   │                  ├─> 9
   │                  ├─> 10
   │                  ├─> 11
   │                  └─> 12 ──> 14 ──> 15
   └────────────────────────────────────────> 16 (needs 1–15, if: always())
```

### 4.2 Runner Requirements
- Phases 14–15 run on `ubuntu-latest` standard runners (4 vCPU / 16 GB for public repositories), which fit the full 22-container stack within its 8 GiB budget. The **full HA topology is always used**; a reduced-replica "smoke profile" is prohibited (AGENTS.md §3.1).
  > **Decision D7:** The repository is **public**, so the standard 4 vCPU / 16 GB runner applies. Making it private requires first updating this section with a larger or self-hosted runner; otherwise Phases 14–15 fail (they never skip).
- If a runner is ever too small to host the stack, Phase 14/15 MUST fail, never skip.

### 4.3 GitHub Actions Implementation
The pipeline is implemented as **one** workflow, `.github/workflows/ci.yml`, containing exactly **16 jobs** — one per phase, in this order. Each job's `name:` MUST be exactly `Phase <N> / <Phase name>` as below, because branch protection (§2) matches the check name `Phase 16 / CI gate` literally.

| Job id | Job `name:` (exact) | `needs:` |
|---|---|---|
| `phase-01-detect` | `Phase 1 / Detect project state` | — |
| `phase-02-pr-hygiene` | `Phase 2 / PR hygiene` | 1 |
| `phase-03-repo-guards` | `Phase 3 / Repo guards (PII, secrets, workflows)` | 1 |
| `phase-04-format` | `Phase 4 / Format and style` | 3 |
| `phase-05-build` | `Phase 5 / Build and compile` | 4 |
| `phase-06-unit` | `Phase 6 / Unit tests` | 5 |
| `phase-07-integration` | `Phase 7 / Integration tests` | 6 |
| `phase-08-contract` | `Phase 8 / Contract / OpenAPI and Avro schema check` | 5 |
| `phase-09-static-analysis` | `Phase 9 / Static analysis (SpotBugs + FindSecBugs)` | 5 |
| `phase-10-codeql` | `Phase 10 / CodeQL (SAST)` | 5 |
| `phase-11-dependencies` | `Phase 11 / Dependency vulnerabilities` | 5 |
| `phase-12-container` | `Phase 12 / Container build and image scan` | 5 |
| `phase-13-coverage` | `Phase 13 / Coverage gate` | 7 |
| `phase-14-smoke` | `Phase 14 / Smoke test` | 12 |
| `phase-15-performance` | `Phase 15 / Performance test` | 14 |
| `phase-16-ci-gate` | `Phase 16 / CI gate` | 1–15, `if: always()` |

- Every job 2–15 reads Phase 1's `applicable` output in its job-level `if:`; no other `if:` may skip a phase (§5.1).
- The nightly failure experiments (§6) and the TLS smoke test run in two separate jobs, `nightly-experiments` and `nightly-tls-smoke`, in the same workflow. Their `if:` admits only the `schedule` and `workflow_dispatch` events, which `workflow-guard.sh` checks. They are **not** among the 16 phases and **not** in Phase 16's `needs:`. A third extra job, `nightly-failure-issue`, opens the `ci-nightly-failure` issue of a failed nightly run (§6).
- Build outputs needed downstream (Phase 5 jars, Phase 6/7 JaCoCo exec files, Phase 12 images) pass between jobs via `actions/upload-artifact` / `actions/download-artifact` (images as `docker save` tarballs), subject to §5.3 redaction and 7-day expiry.
- `ci.yml` with all 16 jobs is delivered by milestone **M00** ([branching.md §0](../branching.md)); jobs 4–15 contain their real commands from M00 onward and report `not-applicable` (`no-maven-project` / `no-compose-stack`) until M01 delivers `pom.xml` and `docker-compose.yml`.

### 4.4 Maven Cache
Maven Central limits downloads (HTTP 429) and has failed phases that had nothing to do with the change. One run therefore downloads its Maven artifacts at most once:
- **Phase 4 is the only job that saves the cache.** It runs before every other Maven job. If there is no cache for the current POMs, `scripts/ci/warm-maven-cache.sh` downloads what all jobs need. A saved cache never changes, so a job that saved an incomplete one would spoil it for all others. Nothing is saved if Phase 4 fails.
- **Every other Maven job** sets `cache-read-only: true`. All jobs build the cache key from `MAVEN_CACHE_KEY_FILES`. `workflow-guard.sh` checks both.
- **Every job runs `./mvnw`**, never the Maven of the runner. Maven 3.9 does not accept artifacts that the wrapper's Maven 3.10 recorded, and downloads them again. `workflow-guard.sh` checks this.
- **The cache only saves downloads.** Without it, every job still fetches what it needs. It skips no check, and Maven verifies what it downloads as before.
- **Not covered:** the `infra/iceberg-rest` image build (Phases 7 and 12) downloads inside Docker.

---

## 5. Workflow Integrity Rules (enforced by Phase 3 `workflow-guard.sh`)

### 5.1 Prohibited Constructs
- `continue-on-error: true` on any phase job or step.
- `if: false`, or any `if:` that skips a phase without reading Phase 1 applicability output.
- `pull_request_target`, `workflow_run` with untrusted checkout, or `${{ github.event.* }}` interpolated directly into `run:` scripts (pass via `env:`).
- `-DskipTests`, `-Dmaven.test.skip`, `-Dspotbugs.skip`, `-Djacoco.skip`, `-Dcheckstyle.skip`, `-Dspotless.check.skip` outside Phase 5.
- Lowering JaCoCo thresholds below 0.80, raising the SpotBugs threshold above `Medium`, or excluding/raising the rank of any FindSecBugs `SECURITY` pattern.

### 5.2 Supply-Chain Pinning
- Third-party actions MUST be pinned to a full 40-character commit SHA with a version comment (`uses: actions/checkout@<sha> # v4.2.2`).
- Container base images MUST be pinned by digest.
- Maven plugins MUST declare explicit versions in the parent POM.

### 5.3 Secrets & Permissions
- Workflow-level `permissions: contents: read`; elevate per job only (`security-events: write` for CodeQL, `pull-requests: read` for PR hygiene, `issues: write` for `nightly-failure-issue` only).
- CI uses **only synthetic credentials** from `.env.example`. No repository secrets are required for any phase; adding one needs a documented rationale in this file.
- Uploaded artifacts (test reports, compose logs) MUST pass through `LogSanitizer`-equivalent redaction (`scripts/ci/redact-logs.sh`) and expire after **7 days**.

### 5.4 Suppressions
- SpotBugs exclusions: narrow `<Match>` on class + method + bug pattern, with a `<!-- security rationale: ... -->` comment.
- Trivy / dependency-review ignores: entry in `.trivyignore.yaml` with CVE ID, rationale, and `expired_at` ≤ 90 days. Phase 4 (`scripts/ci/tests/lakehouse_config.bats`) checks every entry has an ID, a scope (`paths` or `purls`), a statement and an expiry no more than 90 days ahead.
- Owner-approved dual-license exceptions use `config/dependency-license-exceptions.json`: exact package names, resolved version, license ID, manifest paths, approval date, rationale, upstream evidence, and expiry ≤ 90 days. Phase 11 checks Trivy JSON with `dependency_policy.py`; it joins license findings to the same target's package inventory and fails closed on missing/ambiguous versions, expired exceptions, malformed input, or any other finding. This is necessary because Trivy YAML license ignores cannot constrain package versions. The approved exceptions are: Logback 1.6.6 under its alternative EPL-2.0 license (M01; extended by the owner to `modules/cdc-sink/pom.xml` in M04, which inherits it through `common-observability`), and Jakarta Servlet API 6.0.0 under its EPL-2.0 alternative in `infra/iceberg-rest/pom.xml` only (M04, a dependency of the separately run REST catalog image). GPL/AGPL prohibitions and vulnerability enforcement remain unchanged.
- CodeQL dismissals: only via the GitHub UI with a written justification; never by excluding queries in config.
- gitleaks false positives: a `[[allowlists]]` entry in `.gitleaks.toml` with a `description` explaining why the match is not a secret, scoped by a regex on the match (never a whole-file or whole-path allowlist).
- PII-guard false positives: the inline marker `pii-guard: allow` plus a reason on the same line; every use is printed in the Phase 3 log.

### 5.5 Required-Check Trust (repository settings, owner-managed)
A pull request's workflow run uses the PR's own `ci.yml`. Running the Phase 1 and Phase 16 logic from the base commit stops a PR from editing those scripts for itself, but not from editing `ci.yml`, so the check name `Phase 16 / CI gate` alone proves nothing. Trust comes from two repository rulesets on the default branch, split so that the owner of this single-maintainer repository can merge their own PRs (GitHub never lets an author approve their own PR) without ever skipping CI:

| Ruleset | Rules | Bypass |
|---|---|---|
| `main: CI gate and history` | required status check `Phase 16 / CI gate` with source **GitHub Actions** (app id 15368), branch up to date before merge; pull requests required, squash merge only, review threads resolved; linear history; no force pushes; no deletion | **none** |
| `main: code owner review` | 1 approving review from a Code Owner; stale approvals dismissed on push; squash merge only | Repository admin, **on pull requests only** |

- [.github/CODEOWNERS](CODEOWNERS) owns `.github/`, `scripts/ci/`, `.gitleaks.toml`, [AGENTS.md](../AGENTS.md) and [branching.md](../branching.md). A PR from anyone else that touches them needs the owner's approval.
- The owner's bypass applies only to the review ruleset, only at merge time in the PR UI ("Merge without waiting for requirements to be met"), and never to the CI gate. Agents never use it ([AGENTS.md §2](../AGENTS.md)).
- Changing either ruleset, or adding a bypass actor to the first one, is a change to these rules and needs a `docs/` PR first.

---

## 6. Nightly Extended Run
In addition to all 16 phases (no path filtering), the nightly run starts `traffic-generator` (`docker compose --profile load up -d --wait traffic-generator`) and executes the 5 controlled failure experiments in `scripts/experiments/` ([testing.md §8](../testing.md)):
`connector-outage.sh`, `worker-crash.sh`, `schema-evolution.sh`, `incremental-snapshot.sh`, `sink-outage.sh`.

- Experiments are **not** a PR merge gate (runtime and fault injection make them unsuitable per-PR).
- **Failure issue:** a scheduled run that fails **anywhere** opens one GitHub issue labelled `ci-nightly-failure`: in any of the 16 phases, in `nightly-experiments` or in `nightly-tls-smoke`. A failing phase skips the nightly jobs, so they cannot report it themselves. The issue is opened by the last job of the workflow, `nightly-failure-issue`, which `needs:` every other job, runs with `if: always()` on `schedule` only, and counts a `failure` or `cancelled` result (a timeout included). It is the only job with `issues: write` and the only one that may run `gh issue create`. The issue lists the jobs that did not succeed and links the run. The title ends with `(run <run id>)`; a re-run of the same run finds the open issue and opens no second one. `workflow-guard.sh` checks all of this.
- **Manual runs** (owner-approved 2026-12-15, M13): `workflow_dispatch` runs the same job on any branch, so a milestone can prove its experiments on hosted runners before it is merged. The input `experiment_rounds` (`1` or `3`) repeats each experiment in a row; the nightly run always uses 1. A failed manual run opens no issue, because it says nothing about `main`.
  ```bash
  gh workflow run ci.yml --ref <branch> -f experiment_rounds=3
  ```
- The redacted Compose logs of the job are uploaded as `experiment-logs`.
- **TLS smoke test** (M16): the job `nightly-tls-smoke` runs `scripts/ci/smoke-tls.sh` ([testing.md §6.1](../testing.md)) on a runner of its own, with the images of Phase 12. The same rules apply: no merge gate, also on manual runs, and a nightly failure opens the run's `ci-nightly-failure` issue. Its logs are uploaded as `tls-smoke-logs`.
- An open `ci-nightly-failure` issue blocks the next release tag (§5 of [branching.md](../branching.md)) until it is resolved.

---

## 7. Change Control for This File & CI Scripts
1. Changes to this file, `.github/workflows/**`, or `scripts/ci/**` go through a `ci/<slug>` branch and PR per [branching.md](../branching.md).
2. Such PRs are classified `ci` and run **all** phases (§3.3).
3. A change that weakens any gate (removing a phase, lowering a threshold, adding a suppression class) requires a matching update to [specs.md](../specs.md) or [AGENTS.md](../AGENTS.md) in the same PR, per AGENTS.md §1.
4. `scripts/ci/ci-gate.sh` and `scripts/ci/detect-state.sh` have tests (`scripts/ci/tests/`, run in Phase 4 via `bats`) covering: docs-only skip allowed, `ci` class forces all phases, unknown paths fail-safe to `java`, unexpected skip fails the gate, and `cancelled` fails the gate.

### Phase 8 rollout approved on 2026-12-12

M07 activates generated OpenAPI parity and full error-catalogue equality. M08 extends parity to lifecycle operations. M09 introduces the schema compatibility endpoint and requires the complete seven-mode Avro suite through that endpoint in the contracts profile. Every implemented contract remains subject to Phase 8.

### M07 Phase 11 approval (2026-12-12)

The owner extended the Logback 1.6.6 EPL-2.0 selection for classic and core to `modules/control-plane-api/pom.xml` and selected EPL-2.0 for Jakarta Annotation API 3.0.0 in that same manifest and the root `pom.xml`. These exceptions expire on 2027-03-11. They cover only the alternative license labels listed in `config/dependency-license-exceptions.json`. All vulnerability checks remain active.
