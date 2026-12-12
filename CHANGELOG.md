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

## 2026-12-12 — M02 HA Kafka layer in Docker Compose

Add the first Compose stack: ZooKeeper ×3, Kafka ×3 and Schema Registry with deterministic healthchecks, a reusable stack-health check, and the owner-approved Phase 3 rule that defers the Connect ×3 requirement until the Connect image exists.

| File | Change and reason |
|---|---|
| `docker-compose.yml` | Add `zookeeper-1..3`, `kafka-1..3` and `schema-registry`. Confluent Platform 7.9.11 images are pinned by digest. Memory limits and JVM flags follow architecture.md §7. Kafka uses RF 3, ISR 2 and no unclean election, and the offsets and transaction topics use RF 3 / ISR 2. The `cdc-net` network has a fixed name, there are no host ports, volumes are named, and every service has a healthcheck. |
| `infra/zookeeper/zk-ready.sh` | Add the ZooKeeper healthcheck. It passes only when `srvr` reports a leader or follower, and it starts no JVM. |
| `infra/kafka/broker-ready.sh` | Add the broker healthcheck. It passes only on a successful raw `ApiVersions` reply, and it starts no JVM. |
| `scripts/ci/stack-health.sh` | Add the stack-health check, reusable by the M11 smoke test. It collects ZooKeeper, broker, `__consumer_offsets` and Schema Registry state from a short-lived container on `cdc-net`, and can save or replay reports. |
| `scripts/ci/lib/stack_health.py` | Add the evaluation of the collected report: quorum of 3 (1 leader + 2 followers), brokers 1–3, ISR 3 on every offsets partition, Schema Registry 200. Exit code 2 marks a malformed report. |
| `scripts/ci/tests/stack_health.bats` | Add 13 regression tests. They use reports recorded from the real stack (healthy, broker killed, ZooKeeper node killed) and synthetic variants, plus wrapper behaviour. |
| `scripts/ci/tests/fixtures/stack-health/healthy.txt` | Add the report recorded from the healthy M02 stack. |
| `scripts/ci/tests/fixtures/stack-health/broker-down.txt` | Add the report recorded after `docker kill kafka-2`. |
| `scripts/ci/tests/fixtures/stack-health/zookeeper-down.txt` | Add the report recorded after `docker kill zookeeper-1`. |
| `scripts/ci/lib/compose_budget.py` | Require Connect ×3 only once `infra/kafka-connect/Dockerfile` exists or a `connect-N` service is declared, and still reject a partial tier (owner decision). All other checks are unchanged. |
| `scripts/ci/compose-budget.sh` | Pass the repository root to the evaluator so it can find the Connect-image marker. Correct the comment about the milestone that introduces the Compose file. |
| `scripts/ci/lib/detect_state.py` | Make `infra/kafka-connect/Dockerfile` a one-way Phase 1 marker, so the Connect requirement cannot be switched off again. |
| `scripts/ci/tests/repo_guards.bats` | Add tests for the deferred Connect tier, the enforced Connect tier, a partial Connect tier, and the repository's real Compose file. Pin the fixture's repository root. |
| `scripts/ci/tests/detect_state.bats` | Add a test that removing the Connect-image marker fails Phase 1. |
| `.github/ci-cd-rules.md` | Document the staged Connect requirement in Phase 3 and the extra one-way marker in §3.2. |
| `.env.example` | Add `COMPOSE_PROJECT_NAME=cdc-lab`, a synthetic, non-secret value. |
| `docs/m02-kafka-ha.md` | Document the configuration, health design, usage, acceptance evidence and a sanitized Tentative RCA for a local network-pool failure. |
| `architecture.md` | Append the M02 change-log entry: image pins, the approved gate clarification, the health design and deferred metrics. |
| `plan.md` | Tick the M02 sub-milestones and acceptance items, then mark M02 done with its PR and verification summary. |
| `CHANGELOG.md` | Record this inventory. |

**Verification:** On Colima, `docker compose up -d --wait` brings all 7 services healthy with no OOM. `stack-health.sh` passes. Killing each broker in turn keeps the `acks=all` round trip lossless (200/200), and the stack recovers after restart. The quorum check fails as expected when one ZooKeeper node is down. 81/81 CI-script Bats tests, shellcheck, actionlint, the compose budget, `compose config`, the PII/forbidden-file/workflow guards, gitleaks and whitespace checks pass. Maven (JDK 21) verify, SpotBugs and the coverage gate pass; Java is unchanged. Remote Phase 16 must pass before the draft is marked ready.

**PR:** [PR #7](https://github.com/utkarshmankad/cdc-lab/pull/7).

## 2026-12-12 — M03 source Postgres, Kafka Connect ×3 and Debezium

Add the CDC source database, a hardened Kafka Connect image with Debezium, the three-worker Connect cluster and the reference connector config. The stack-health check now covers Connect group membership, the Debezium plugin and logical replication on the source.

| File | Change and reason |
|---|---|
| `docker-compose.yml` | Add `postgres-source`: PostgreSQL 16.16 Alpine, digest-pinned, 384 MiB, logical WAL with an unlimited slot WAL keep, init scripts and a named volume. Add `connect-1..3`: the project Connect image, 512 MiB each with the JVM flags of architecture.md §7, distributed group `cdc-connect-cluster`, sessioned protocol, internal topics with RF 3 and ISR 2, Avro converters, the env config provider limited to `CDC_SOURCE_DB_PASSWORD`, a 10 s rebalance delay and a 10 s offset flush, and a `/health` healthcheck. Required credentials fail fast with a message to copy `.env.example`. |
| `infra/kafka-connect/Dockerfile` | New. Builds on digest-pinned cp-kafka-connect 7.9.11 and adds SHA-256-verified Debezium PostgreSQL 3.7.1.Final. Pins the SHA-256 of the Avro converter jar. Restricts the plugin path. Applies the Phase 12 hardening: OS updates, removal of unused Confluent components, Guava 33.8.0 with failureaccess 1.0.3 in the converter plugin, and `pip` uninstalled. Runs as non-root `appuser`. |
| `infra/kafka-connect/retail-pg-source.json` | New. The reference connector config: `topic.prefix=cdc`, signal table and source channel, 15 s heartbeat with a query that reads no column, `tombstones.on.delete=false`, `publication.autocreate.mode=disabled`, the password only as `${env:CDC_SOURCE_DB_PASSWORD}`, the snapshot excluding the write-only heartbeat table, and topics with RF 3 and ISR 2. |
| `infra/postgres-source/01-roles.sh` | New. Creates the six least-privilege roles of security.md §4. Passwords come from the environment as `psql` variables. Revokes PUBLIC's `CONNECT` and `CREATE`. |
| `infra/postgres-source/02-retail-schema.sql` | New. Creates the retail, signal, heartbeat and WAL-ballast tables of database.md §2, sets `REPLICA IDENTITY FULL`, creates the publication over exactly the 6 captured tables, makes `schema_evolver` the owner of the retail tables, and applies the grants. |
| `.env.example` | Add synthetic passwords for the `postgres-source` bootstrap superuser and the five other source roles. |
| `scripts/ci/compose-budget.sh` | Render Compose with `.env.example` when it exists. Required variables then resolve in Phase 3, and the result never depends on a developer's local `.env`. |
| `scripts/ci/stack-health.sh` | Collect the Connect group, the plugin list of each worker, and a logical-replication probe of `postgres-source`. The probe runs from the `postgres-source` image, and its password is passed only through the environment. A failed probe still yields a report. |
| `scripts/ci/lib/stack_health.py` | Add three checks: a Stable `connect` group with exactly members `connect-1..3`; the Debezium plugin on every worker; and `IDENTIFY_SYSTEM` on `retail` with `wal_level=logical`, the `REPLICATION` attribute and exactly the 6 published tables. |
| `scripts/ci/lib/connect_group_probe.py` | New. A standard-library FindCoordinator/DescribeGroups v0 client, because `kafka-consumer-groups` rejects `connect` groups. |
| `scripts/ci/tests/stack_health.bats` | Raise to 26 tests covering the new recorded reports and synthetic group, plugin, WAL, role, publication and password failures. |
| `scripts/ci/tests/connect_group_probe_test.py` | New. Tests the probe against a fake broker: request encoding, response decoding, coordinator errors, an unreachable broker and truncated responses. |
| `scripts/ci/tests/kafka_connect_config.bats` | New. Pins the connector options, the password placeholder, parity between the captured tables and the publication, the heartbeat snapshot exclusion, the digest-pinned non-root image, and the SHA-256 verification. |
| `scripts/ci/tests/fixtures/stack-health/healthy.txt` | Re-record from the healthy M03 stack, which now includes the Connect and source sections. |
| `scripts/ci/tests/fixtures/stack-health/broker-down.txt` | Re-record after `docker kill kafka-2` on the M03 stack. |
| `scripts/ci/tests/fixtures/stack-health/zookeeper-down.txt` | Re-record after `docker kill zookeeper-1` on the M03 stack. |
| `scripts/ci/tests/fixtures/stack-health/connect-down.txt` | New. Recorded after `docker kill connect-1`. |
| `scripts/ci/tests/fixtures/stack-health/postgres-down.txt` | New. Recorded after `docker stop postgres-source`. |
| `docs/m03-source-connect.md` | New. Records the configuration, privilege matrix, image hardening and findings, registration steps, health design, acceptance evidence, two sanitized Tentative RCAs, and an out-of-scope broker-restart observation. |
| `architecture.md` | Append the M03 change-log entry: image pins, failover tuning, the least-privilege heartbeat design, Phase 12 hardening and the health design. |
| `plan.md` | Tick the M03 sub-milestones and acceptance item, then mark M03 done with its PR and verification summary. |
| `CHANGELOG.md` | Record this inventory. |

**Verification:** On Colima, `docker compose up -d --wait` brings all 11 services healthy in about 30 s with no OOM kills, and `stack-health.sh` passes all 7 checks. With the connector registered by hand, inserts into the 4 retail tables and the heartbeat arrive as Avro on `cdc.public.*` with registered subjects. After `docker kill connect-1`, the task runs on a surviving worker 13–22 s later (three runs) from its stored offset, and the post-failover changes arrive with no loss or duplicates. The image is built locally, runs as non-root and has digest-pinned bases; `trivy image` finds 0 fixable HIGH/CRITICAL issues. 100/100 CI-script Bats tests pass, as do shellcheck, actionlint, `py_compile`, the compose budget (4,352 MiB), `compose config`, the PII, forbidden-file and workflow guards, and gitleaks. Maven (JDK 21) Spotless, Checkstyle, `verify -Pintegration`, SpotBugs and the coverage gate pass; Java is unchanged. Remote Phase 16 must pass before the draft is marked ready.

**PR:** [PR #8](https://github.com/utkarshmankad/cdc-lab/pull/8).
