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

## 2026-12-12 — M01 Maven foundation and shared observability

Introduce the first runnable Java module and its enforced verification pipeline. All listed files are added except the existing architecture, plan, change log, CI policy, and workflow documents.

| File | Change and reason |
|---|---|
| `pom.xml` | Add the Java 21 parent, supported BOM pins, strict compilation, analysis, formatting, integration, contract, and merged coverage profiles. |
| `mvnw` | Add the generated Unix Maven wrapper. |
| `mvnw.cmd` | Add the generated Windows Maven wrapper. |
| `.gitattributes` | Normalize wrapper files in Git while preserving Windows CRLF checkout and Unix LF checkout. |
| `.mvn/wrapper/maven-wrapper.properties` | Pin Maven 3.10.3 and its verified distribution SHA-256. |
| `config/checkstyle.xml` | Enforce Java style and structural checks for production and test sources. |
| `.github/dependabot.yml` | Schedule Maven and Actions dependency PRs through normal CI. |
| `modules/common-observability/pom.xml` | Declare BOM-managed library and test dependencies and require both coverage inputs. |
| `docs/m01-observability.md` | Document library usage, verification, lifecycle boundaries, and sanitized failure diagnoses. |
| `architecture.md` | Append verified version/compatibility evidence, observability design, and the owner-approved license decision. |
| `plan.md` | Record M01 implementation, acceptance evidence, and its PR reference after creation. |
| `CHANGELOG.md` | Record every file changed by M01 and its verification. |
| `.github/ci-cd-rules.md` | Document exact, expiring owner-approved alternative-license exceptions. |
| `.github/workflows/ci.yml` | Enforce Phase 11 through a full Trivy JSON report and the exact-scope license policy; preserve vulnerability enforcement. |
| `config/dependency-license-exceptions.json` | Record the approved EPL-2.0 selection for only Logback 1.6.6, expiring 2027-03-11. |
| `scripts/ci/lib/dependency_policy.py` | Join license findings to resolved versions and fail closed outside approved exceptions. |
| `scripts/ci/tests/dependency_policy.bats` | Run license-policy regressions in Phase 4 and reject malformed reports. |
| `scripts/ci/tests/dependency_policy_test.py` | Test exact scope, version ambiguity, paths, expiry, malformed input, and non-suppression of vulnerabilities. |
| `modules/common-observability/src/main/java/com/cdclab/observability/CommonMetrics.java` | Configure validated stable application and instance metric tags. |
| `modules/common-observability/src/main/java/com/cdclab/observability/CorrelationId.java` | Validate or generate UUID correlation IDs. |
| `modules/common-observability/src/main/java/com/cdclab/observability/ErrorResponse.java` | Implement the immutable, sanitized four-field JSON error envelope. |
| `modules/common-observability/src/main/java/com/cdclab/observability/LogEntry.java` | Capture immutable sanitized structured events and exception diagnostics. |
| `modules/common-observability/src/main/java/com/cdclab/observability/LogSanitizer.java` | Bound and redact credential and PII-shaped diagnostic text. |
| `modules/common-observability/src/main/java/com/cdclab/observability/RequestLogBuffer.java` | Retain at most 50 isolated request entries with safe nested MDC cleanup. |
| `modules/common-observability/src/main/java/com/cdclab/observability/RingBufferAppender.java` | Capture real Logback events into the active request buffer. |
| `modules/common-observability/src/main/java/com/cdclab/observability/SanitizingLayout.java` | Apply the shared redaction boundary to console/file logging. |
| `modules/common-observability/src/test/java/com/cdclab/observability/CommonMetricsTest.java` | Verify stable common tags and invalid-label rejection. |
| `modules/common-observability/src/test/java/com/cdclab/observability/CorrelationIdTest.java` | Verify UUID validation, normalization, and fallback generation. |
| `modules/common-observability/src/test/java/com/cdclab/observability/ErrorResponseSerializationTest.java` | Verify real Jackson 3 serialization, bounds, immutability, and correlation validation. |
| `modules/common-observability/src/test/java/com/cdclab/observability/LogSanitizerTest.java` | Verify secrets, malformed/quoted input, synthetic PII, truncation, and adversarial runtime bounds. |
| `modules/common-observability/src/test/java/com/cdclab/observability/RequestLogBufferTest.java` | Verify bounds, isolation, nesting, close semantics, and thread ownership. |
| `modules/common-observability/src/test/java/com/cdclab/observability/RingBufferAppenderIT.java` | Exercise real concurrent Logback capture, MDC isolation, exception sanitization, and safe layout. |

**Verification:** Clean Java 21 wrapper build passes with 28 unit tests and one real concurrent Logback integration test. Merged JaCoCo coverage is 121/121 lines and 42/42 branches (100% each). Spotless, Checkstyle, SpotBugs Low, and FindSecBugs pass with zero findings. The dependency scan finds no HIGH/CRITICAL vulnerabilities with a fix; the approved, version-scoped Logback alternative-license policy passes. All 63 CI-script Bats tests, actionlint, workflow-integrity, secret/PII/forbidden-file scans, and whitespace checks pass. Remote Phase 16 must pass before this draft is marked ready. No Compose/API/Avro marker exists; those runtime checks are not applicable to M01.

**PR:** [PR #6](https://github.com/utkarshmankad/cdc-lab/pull/6).

**M01 CI follow-up:** `.github/workflows/ci.yml` now restores the Java/Maven dependency cache and resolves dependencies before Trivy. The first remote scan failed with Maven Central HTTP 429 on an imported BOM; `docs/m01-observability.md` records the diagnosis. No scanner or gate is bypassed. Actionlint and workflow-integrity checks pass after this edit.

**M01 coverage CI follow-up:** `.github/workflows/ci.yml` transfers the successful integration job's resolved Maven repository to Phase 13 with a one-day artifact retention. This corrects the incomplete immutable cache behind a second Maven Central HTTP 429, documented in `docs/m01-observability.md`. Coverage inputs and the 80% line/branch requirement remain unchanged. Actionlint and workflow-integrity checks pass.
