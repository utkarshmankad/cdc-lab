# Change Log

Record each change with its date, milestone, rationale, per-file inventory, verification, and PR reference. Entries describe changes from their introduction onward; they do not retroactively claim to cover earlier commits.

## 2026-12-11 — Spring Boot 4 specification prerequisite (M01 / M07)

The owner approved an OSS-supported Spring Boot 4 baseline before M01 implementation. This resolves the end of Boot 3 OSS support without weakening project gates or claiming a milestone is complete.

| File | Change and reason |
|---|---|
| `README.md` | Align the overview, diagram, and stack table with the approved Boot 4 baseline. |
| `specs.md` | Update the Control-Plane framework version in the functional and resource specifications. |
| `architecture.md` | Update the topology and framework selection; introduce the architecture change log with the approved decision, sources, compatibility implications, and verification obligations. |
| `design.md` | Update the Control-Plane dashboard heading to match the selected framework. |
| `plan.md` | Require a supported Boot 4 BOM and compatibility evidence in M01; align M07's framework. Milestone statuses and dependencies are unchanged. |
| `testing.md` | Require BOM-aligned JUnit Jupiter rather than the old fixed JUnit generation; all test suites and coverage thresholds still apply. |
| `CHANGELOG.md` | Introduce the per-file change log requested for the milestone runner. |

**Verification:** All 59 CI-script Bats tests pass. PII, forbidden-file, workflow-integrity, actionlint, working-tree gitleaks, and whitespace checks pass. No Compose stack or Maven project exists yet; application build, integration, coverage, and runtime checks are not applicable to this documentation change.

**PR:** [PR #4](https://github.com/utkarshmankad/cdc-lab/pull/4).
