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

## 2026-12-12 — M04 MinIO, Iceberg REST catalog and lakehouse tables

Add the lakehouse storage tier: MinIO with least-privilege accounts, the Iceberg JDBC catalog database on `postgres-control-plane`, and an Iceberg 1.12.0 REST catalog image. Add the `cdc-sink` module's idempotent lakehouse bootstrap. The owner approved the decisions recorded in `docs/m04-iceberg-lakehouse.md`.

| File | Change and reason |
|---|---|
| `docker-compose.yml` | Add `postgres-control-plane` (16.16, digest-pinned, 256 MiB), `minio` (Chainguard, digest-pinned, 256 MiB), one-shot `minio-bootstrap` (128 MiB) and `iceberg-rest` (project image, 256 MiB, architecture.md §7 JVM flags). Configure the JDBC catalog as `iceberg_catalog_user` and `S3FileIO` as `iceberg_rest_catalog`. Add healthchecks that start no JVM, and gate `iceberg-rest` on `service_completed_successfully`. |
| `.env.example` | Add synthetic credentials: the control-plane superuser, `iceberg_catalog_user`, the MinIO root and the three MinIO service accounts. |
| `infra/postgres-control-plane/01-databases.sh` | New. Creates the `iceberg_catalog` database owned by `iceberg_catalog_user` and isolates `control_plane`. |
| `infra/minio/bootstrap.sh` | New. Idempotently creates the bucket `cdc-lakehouse` and the `cdc_sink_rw`, `iceberg_readonly` and `iceberg_rest_catalog` accounts with scoped policies. |
| `infra/iceberg-rest/Dockerfile` | New. Builds Iceberg 1.12.0 `RESTCatalogServer` on a digest-pinned Temurin 21 JRE with checksum-verified jars and Alpine upgrades. Runs non-root, and keeps the server's credential-bearing start-up log at WARN. |
| `infra/iceberg-rest/pom.xml` | New. The runtime classpath of the REST image: Iceberg, Jetty, pgjdbc, Jackson 2.22.3, and minimal Hadoop. |
| `.trivyignore.yaml` | New. One owner-approved, time-boxed suppression (CVE-2026-102554 in `iceberg-bundled-guava-1.12.0.jar`, expiring 2027-03-12). |
| `config/dependency-license-exceptions.json` | Extend the Logback exception to `modules/cdc-sink/pom.xml`. Add the Jakarta Servlet API 6.0.0 EPL-2.0 exception for `infra/iceberg-rest/pom.xml`. Both are owner-approved. |
| `.github/workflows/ci.yml` | Phase 11 resolves `infra/*/pom.xml` with strict checksums before `trivy fs`, so the image's Maven tree is scanned from the cache instead of from Maven Central. No scan is narrowed. |
| `.github/ci-cd-rules.md` | List the approved license exceptions, and document the Phase 4 check of trivy suppressions. |
| `pom.xml` | Add the `modules/cdc-sink` module. |
| `modules/cdc-sink/pom.xml` | New. Declares Iceberg, `common-observability` and Testcontainers dependencies, and the coverage-gate inputs. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/LakehouseTables.java` | New. The Bronze and Silver schemas, field IDs, partition specs and properties of database.md §3. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/TableDefinition.java` | New. An immutable table definition record. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/LakehouseBootstrap.java` | New. Idempotent create-or-verify with drift detection and race tolerance. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/LakehouseBootstrapMain.java` | New. The REST catalog command-line entry point, with validated configuration and exit codes. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/TableOutcome.java` | New. A sealed per-table outcome. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/BootstrapReport.java` | New. The run result. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/LakehouseLayoutException.java` | New. Lists every drift found. |
| `modules/cdc-sink/src/main/resources/logback.xml` | New. INFO level through the shared `SanitizingLayout`. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/lakehouse/LakehouseTablesTest.java` | New. Schema and partition definition tests. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/lakehouse/LakehouseBootstrapTest.java` | New. Idempotency, evolution, drift and race tests on `InMemoryCatalog`. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/lakehouse/LakehouseBootstrapMainTest.java` | New. Exit codes and configuration tests. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/lakehouse/LakehouseBootstrapIT.java` | New. A Testcontainers run against the real storage tier, bootstrapped twice. |
| `scripts/ci/tests/lakehouse_config.bats` | New. Pins the storage-tier, image, policy and suppression invariants. |
| `docs/m04-iceberg-lakehouse.md` | New. Records the decisions, configuration, tests, acceptance evidence and three sanitized Tentative RCAs. |
| `architecture.md` | Append the M04 change-log entry. |
| `plan.md` | Tick the M04 items, then mark M04 done with its PR and verification summary. |
| `CHANGELOG.md` | Record this inventory. |

**Verification:**
- **Compose:** on Colima, from empty volumes, all 15 services are up in about 30 s. `stack-health.sh` passes. The bootstrap creates 10 tables, and a second run verifies all 10 unchanged. DuckDB 2.0.1 `iceberg_scan`, run as `iceberg_readonly`, reads all 10 empty tables, and the REST attach lists 5 + 5. The MinIO account permissions and the catalog database isolation were verified live.
- **Maven (JDK 21):** Spotless, Checkstyle and `verify -Pintegration` pass: 25 + 28 unit tests, plus 2 ITs including Testcontainers `LakehouseBootstrapIT`. SpotBugs/FindSecBugs at Low finds 0. The coverage gate passes; `cdc-sink` is at 97% lines and 93% branches.
- **Images:** both images are built locally, run as non-root and use digest-pinned bases. Trivy reports 0 fixable HIGH/CRITICAL with the approved suppression; without it, only CVE-2026-102554.
- **Phase 11, locally:** the `trivy fs` scan and the license policy pass.
- **CI scripts and guards:** 106/106 Bats tests, shellcheck, actionlint, the workflow guard and the compose budget (5,248 MiB) pass.
- **Not yet done:** remote Phase 16 must pass before the draft is marked ready.

**PR:** [PR #9](https://github.com/utkarshmankad/cdc-lab/pull/9).

## 2026-12-12 — M07 database foundation (in progress)

| File | Change and reason |
|---|---|
| `plan.md` | Mark only M07 in progress on its isolated branch. |
| `.env.example` | Add separate synthetic application and migration credentials. |
| `docker-compose.yml` | Supply both credentials to the control-plane database and mount its role initialization script. |
| `infra/postgres-control-plane/02-api-roles.sh` | Create separate runtime and migration roles after catalog isolation. |
| `modules/control-plane-api/src/main/resources/db/migration/V1__control_plane.sql` | Add seven domain tables, cursor and retention indexes, uniqueness constraints and runtime DML grants. |
| `modules/control-plane-api/src/test/scripts/check-baseline.sh` | Exercise the SQL and grants on a disposable instance of the pinned PostgreSQL image. |
| `architecture.md` | Document ownership, isolation and existing-volume setup. |
| `CHANGELOG.md` | Record this checkpoint and its verification scope. |

ShellCheck, Compose configuration and the direct PostgreSQL 16.16 baseline check passed. Flyway startup, API tests, contracts and full CI remain pending. No PR yet.

### 2026-12-12 — M07 API and contract verification

Java filenames below are relative to the control-plane-api module's com.cdclab.controlplane package in the main or test source tree.

| Files | Change |
| --- | --- |
| `pom.xml`, `modules/control-plane-api/pom.xml` | Build the Boot module, package the application and run integration, contract and coverage checks. |
| `.env.example`, `docker-compose.yml`, `infra/oauth2-server/config.json`, `modules/control-plane-api/Dockerfile` | Add a sample cursor key, local client profiles, bounded services and a non-root API image. |
| `ControlPlaneApplication.java`, `SecurityConfig.java`, `src/main/resources/application.properties` | Start the API, configure migration and runtime connections, validate tokens and enforce scopes. |
| `ApiErrors.java`, `ApiFailure.java`, `src/main/resources/logback-spring.xml` | Return shared error envelopes with sanitized request logs. |
| `Sources.java`, `CollectionPage.java`, `CursorCodec.java` | Read sources with bounded pagination and signed cursors. |
| `IdempotencyService.java` | Claim, replay and expire client-scoped requests. |
| `ApiContract.java`, `contracts/openapi.yaml`, `scripts/ci/openapi-parity.sh` | Publish and compare the API and error catalogue. |
| `modules/control-plane-api/spotbugs-exclude.xml` | Document endpoint inventory and UUID-only header handling at method scope. |
| `CursorCodecTest.java`, `ScopeAuthorizationTest.java`, `IdempotencyServiceTest.java`, `ControlPlaneContractIT.java` | Test cursor integrity, authorization, hashing, live HTTP, database behavior and generated contracts. |
| `.github/ci-cd-rules.md`, `testing.md` | Record the approved Phase 8 rollout. |
| `architecture.md`, `docs/m07-control-plane.md`, `CHANGELOG.md` | Record runtime decisions, usage, test evidence, diagnoses and file changes. |

### 2026-12-12 — M07 license review

- `config/dependency-license-exceptions.json` records the owner-approved EPL-2.0 selections for Logback 1.6.6 and Jakarta Annotation API 3.0.0 until 2027-03-11.
- `scripts/ci/tests/dependency_policy_test.py` checks the approved manifests, other paths, version drift and expiry.
- `.github/ci-cd-rules.md`, `architecture.md` and `CHANGELOG.md` document the decision and scope.

[PR #10](https://github.com/utkarshmankad/cdc-lab/pull/10) updates the M07 checklist and verification summary in `plan.md` and links the implementation in `architecture.md` and `CHANGELOG.md`.

## 2026-12-12 — M05 `cdc-sink` Bronze path, DLQ and offset discipline

Add the running sink: Debezium Avro events from Kafka are appended to Iceberg Bronze, poison pills go to `cdc.dlq`, and offsets are committed only after the data is durable.

| File | Change and reason |
|---|---|
| `docker-compose.yml` | Add the `cdc-sink` service: 512 MiB, architecture.md §7 JVM flags, the `cdc_sink_rw` account, a `/health` check, `restart: unless-stopped` and a 45 s stop grace period. |
| `.github/workflows/ci.yml` | Phase 5 also uploads `modules/*/target/lib/*.jar`, the runtime classpath that Phase 12 copies into the sink image. No gate changes. |
| `pom.xml` | Pin `maven-dependency-plugin` 3.11.0. |
| `infra/iceberg-rest/pom.xml` | Bump commons-configuration2 from 2.10.1 to 2.15.1 to fix a medium advisory. |
| `modules/cdc-sink/pom.xml` | Add Kafka, Iceberg data/Parquet/AWS, Micrometer Prometheus and minimal Hadoop dependencies. Override Parquet, lz4-java and snappy-java to versions without known fixable HIGH findings. Copy the runtime classpath to `target/lib` at package time. |
| `modules/cdc-sink/Dockerfile` | New. Digest-pinned Temurin 21 JRE, non-root, architecture.md §7 JVM flags, JVM as PID 1. |
| `modules/cdc-sink/.dockerignore` | New. Limits the build context to the packaged jar and its classpath. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/CdcSinkMain.java` | New. Process entry point with a graceful shutdown hook and distinct exit codes. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/CdcSinkApplication.java` | New. Wires the bootstrap, the `cdc.dlq` topic, the metrics endpoint and the loop. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/SinkConfig.java` | New. Validated environment configuration that never prints the object-store secret. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/pipeline/SinkLoop.java` | New. Micro-batch poll, process and `commitSync` loop with rewind and backoff. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/pipeline/BatchProcessor.java` | New. Sorts a batch into Bronze rows, poison pills and tombstones, and makes it durable. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/pipeline/BatchResult.java` | New. The offsets and counts of one batch. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/pipeline/Sleeper.java` | New. The replaceable backoff wait. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/bronze/CdcEnvelope.java` | New. The Bronze columns of one event. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/bronze/EnvelopeParser.java` | New. Validates and flattens a Debezium envelope. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/bronze/BronzeWriter.java` | New. The append contract. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/bronze/IcebergBronzeWriter.java` | New. One Parquet file and one Iceberg commit per table and batch. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/decode/ConfluentAvroDecoder.java` | New. Decodes the Confluent Avro wire format. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/decode/SchemaLookup.java` | New. The schema-by-ID contract. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/decode/SchemaRegistrySchemaLookup.java` | New. A cached Schema Registry REST client. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/decode/AvroJson.java` | New. Deterministic JSON for `before_json` and `after_json`. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/decode/PoisonPillException.java` | New. Marks a record that no retry can fix. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/decode/TransientSinkException.java` | New. Marks a failure to retry. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/dlq/DlqRouter.java` | New. Writes poison pills to `cdc.dlq` with bounded, sanitized metadata and a correlation ID. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/metrics/SinkMetrics.java` | New. The sink meters named in design.md. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/metrics/MetricsServer.java` | New. Serves `/metrics` and `/health`. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/LakehouseBootstrapMain.java` | Make `restCatalog` public so the sink reuses it. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/DebeziumAvro.java` | New. Debezium-shaped Avro fixtures. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/SinkBronzeIT.java` | New. The whole sink against Kafka, Schema Registry, MinIO and the REST catalog. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/SinkConfigTest.java` | New. Defaults, validation, secret redaction and client properties. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/bronze/EnvelopeParserTest.java` | New. Envelope parsing and rejection. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/bronze/IcebergBronzeWriterTest.java` | New. Parquet append and partitioning on `InMemoryCatalog`. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/decode/AvroJsonTest.java` | New. JSON mapping. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/decode/ConfluentAvroDecoderTest.java` | New. Wire format, corrupt data and hostile lengths. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/decode/SchemaRegistrySchemaLookupTest.java` | New. Caching and error classification. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/dlq/DlqRouterTest.java` | New. Isolation, sanitizing, bounds and failed sends. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/metrics/MetricsServerTest.java` | New. Prometheus names, health and rejected requests. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/pipeline/PipelineFixture.java` | New. An in-memory pipeline for tests. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/pipeline/BatchProcessorTest.java` | New. Per-table commits, offsets, and failures that commit nothing. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/pipeline/SinkLoopTest.java` | New. Commit order, batching, retry, rebalance and shutdown. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/pipeline/TombstoneHandlingTest.java` | New. Tombstones are skipped and counted, never sent to the DLQ. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/lakehouse/StorageTier.java` | New. The Testcontainers storage tier, extracted from `LakehouseBootstrapIT`. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/lakehouse/LakehouseBootstrapIT.java` | Use the shared `StorageTier`. Assertions are unchanged. |
| `scripts/ci/tests/sink_config.bats` | New. Pins the sink service and image invariants. |
| `docs/m05-sink-bronze-dlq.md` | New. Behaviour, configuration, acceptance evidence and two Tentative RCAs. |
| `architecture.md` | Append the M05 change-log entry. |
| `plan.md` | Tick the M05 items and mark M05 done with its PR and verification summary. |
| `CHANGELOG.md` | Record this inventory. |

**Verification:**
- **Maven (JDK 21):** Spotless, Checkstyle and `verify -Pintegration` pass: 97 + 28 unit tests and 3 integration tests, including `SinkBronzeIT`. SpotBugs/FindSecBugs at Low finds 0. `cdc-sink` coverage is 95% lines and 91% branches.
- **Compose:** all 16 services become healthy. A live Debezium stream landed in Bronze, verified with DuckDB. A poison pill reached the DLQ and a tombstone did not. A catalog outage drained without loss. An offset replay only added duplicates.
- **Images and dependencies:** the sink runs as non-root. Trivy reports 0 fixable HIGH/CRITICAL for the `cdc-sink` and `iceberg-rest` images, and the dependency and license policy passes. The existing Guava suppression is the only one.
- **CI scripts and guards:** 110/110 Bats tests, shellcheck, actionlint, the PII, forbidden-file and workflow guards, gitleaks and the compose budget (6,336 MiB, with M07) pass.
- **Not yet done:** remote Phase 16 must pass before the draft is marked ready.

**PR:** [PR #11](https://github.com/utkarshmankad/cdc-lab/pull/11).

### 2026-12-12 — M08 source lifecycle

The abbreviated Java filenames refer to the control-plane-api module's com.cdclab.controlplane package in main or test. Resource paths are relative to that module.

| Files | Change and purpose |
| --- | --- |
| `plan.md` | Track M08 independently from the other milestone branches. |
| `architecture.md`, `database.md`, `api.md` | Record the owner-approved active-slot constraint, registration boundary, deletion sequence and conflict response. |
| `infra/kafka-connect/retail-source-request.json`, `docs/m03-source-connect.md` | Supply the README's credential-free API request and retire the direct Connect registration instructions. |
| `docker-compose.yml` | Pass the separate slot-admin credential to the API. |
| `modules/control-plane-api/pom.xml` | Package the connector template without Maven filtering and add WireMock for tests. |
| `src/main/resources/db/migration/V2__active_slot.sql` | Enforce one active owner per slot while permitting reuse after deletion. |
| `SourceValidation.java`, `ConnectorConfigBuilder.java` | Validate the lab boundary and derive a fixed, credential-free Connect configuration. |
| `ConnectClient.java`, `SourceSlots.java` | Try three workers, observe state and restrict slot operations to the configured source. |
| `SourceLifecycle.java`, `SourceController.java` | Expose five operations with idempotency, row locking, audit records and soft deletion. |
| `SecurityConfig.java`, `ApiErrors.java`, `src/main/resources/application.properties` | Enforce method scopes, reject unknown fields and map malformed JSON to the shared 400 response. |
| `modules/control-plane-api/spotbugs-exclude.xml` | Identify only the five reviewed endpoint inventory findings with their security rationale. |
| `SourceValidationTest.java`, `ConnectorConfigBuilderTest.java` | Test host and table restrictions, secret handling and connector invariants. |
| `ControlPlaneContractIT.java`, `contracts/openapi.yaml` | Exercise the lifecycle through HTTP with PostgreSQL, OAuth and three WireMock workers. Publish the generated contract. |
| `CHANGELOG.md` | Record the file inventory and verification. |

**Tentative RCA.** The first API suite returned 500 on an invalid host and encountered a unique-index error in the older pagination fixture. Spring wrapped constructor validation in a message conversion exception, and the fixture reused a slot for two sources. Confidence is high. Mapping conversion failures to 400 and assigning distinct test slots resolved both. The suite now separately asserts that duplicate and unmanaged slots receive 409. Checkstyle also rejected wildcard imports and missing braces. Static analysis identified mutable constructor exposure and Unicode case conversion. Package-scoped construction and a canonical ASCII UUID pattern resolved these findings. The integration and contract builds passed with the original security thresholds.

**Tentative RCA, local Compose verification.** Registration returned UNASSIGNED and the task reached RUNNING. The Avro probe exited without a record. Docker reported OOMKilled and exit 137 for Schema Registry immediately after a second JVM started inside its 320 MiB limit. Registry logs showed successful product schema registration, the worker was RUNNING and the slot was active. Confidence is high that the probe exhausted the shared limit. Restore only the stopped registry, run the probe in a separate bounded container, and check the original SKU before changing any connector or slot.

**Tentative RCA, re-registration.** The original synthetic insert reached Kafka and the Bronze products table, and pause and resume passed. After successful admin deletion and registration with the same names, Connect reported a RUNNING connector but a FAILED task. Its source-offset endpoint returned one retained offset. Debezium reported that the requested WAL position was no longer available, and the old slot was gone. Confidence is high that retained source offsets prevented a fresh snapshot. The owner approved a scoped reset on intentional deregistration. `api.md`, `architecture.md`, `ConnectClient.java` and `SourceLifecycle.java` specify and implement the ownership, stop and offset checks. `ControlPlaneContractIT.java` tests that a mismatched slot blocks stop and remaining offsets block deletion and slot release.

**Post-fix verification (2026-12-12).** The bounded Avro reader decoded the original product. A separate Iceberg reader using the read-only account found its matching create event after the Bronze commit. The reader needed the test-only Hadoop MapReduce jar for Parquet reads. The updated API successfully deleted and re-registered twice, including with an active slot. Both the task and connector returned to RUNNING, and a new product was independently read back from Bronze. The active slot was present again. The full Maven integration build and merged gate passed with 507/554 API lines and 194/233 branches covered. The API image scan reported zero fixable high or critical findings. Dependency policy, repository guards and 110 Bats tests passed.

[PR #12](https://github.com/utkarshmankad/cdc-lab/pull/12) records the M08 completion checklist in `plan.md` and the PR reference in `architecture.md` and `CHANGELOG.md`. OpenAPI parity passed for all 22 error codes.

## 2026-12-12 — M06 `cdc-sink` Silver path with LSN guard

Each micro-batch is now applied to the Silver tables: one current row per key, soft deletes, and no change on replay. The owner approved amending D16, because the pure LSN rule lost updates of transactions that were open during a snapshot.

| File | Change and reason |
|---|---|
| `modules/cdc-sink/pom.xml` | Move `hadoop-mapreduce-client-core` to runtime scope, because the sink now reads Parquet. Add the DuckDB JDBC driver 2.0.1 for tests. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/CdcSinkApplication.java` | Wire the Silver writer into the pipeline. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/SinkConfig.java` | Add `CDC_SINK_SILVER_INDEX_MAX_KEYS` (default 100,000). |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/bronze/ChangeEvent.java` | New. A parsed event: the Bronze envelope, the typed row image and the commit LSN. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/bronze/EnvelopeParser.java` | Return a `ChangeEvent`. Take the LSN of incremental snapshot reads from `source.sequence`, where Debezium puts it. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/LakehouseTables.java` | Add the guard column `source_commit_lsn` to every Silver table, and name the guard columns and the heartbeat table. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/metrics/HeartbeatStalenessGauge.java` | New. Source time of the last heartbeat committed to Silver. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/metrics/SinkMetrics.java` | Add the Silver outcome counter and the freshness histogram, and expose the heartbeat gauge. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/pipeline/BatchProcessor.java` | Map events before anything is written, and apply them to Silver after the Bronze append. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/ApplyOutcome.java` | New. The outcome labels of design.md. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/BatchCoalescer.java` | New. The last event per primary key of a batch. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/IcebergSilverWriter.java` | New. Guarded merge-on-read writes in one validated `RowDelta` per table and batch. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/RowLocation.java` | New. Where a Silver row is stored, with its guard state. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/SilverChange.java` | New. An event mapped to its Silver table. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/SilverIndex.java` | New. The bounded in-memory index of row locations at one snapshot. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/SilverLsnGuard.java` | New. The comparison rule of D16 as amended. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/SilverResult.java` | New. Outcomes and written keys of one batch. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/SilverRowMapper.java` | New. Converts row images to the current table schema, or rejects them as poison pills. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/SilverState.java` | New. The guard columns of a row. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/SilverWriter.java` | New. The contract of the Silver writer. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/DebeziumAvro.java` | Build envelopes for any table, with `source.sequence`, and snapshot reads without an LSN, as Debezium emits them. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/RetailAvro.java` | New. Full row schemas of the five captured tables. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/SinkStack.java` | New. Containers and helpers shared by the integration tests, extracted from `SinkBronzeIT`. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/SinkBronzeIT.java` | Use `SinkStack`. Assertions are unchanged. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/SinkSilverIT.java` | New. The whole sink, with every Silver row checked by DuckDB. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/SinkConfigTest.java` | Cover the new setting. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/bronze/EnvelopeParserTest.java` | Cover the row image, the commit LSN and snapshot reads without an LSN. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/dlq/DlqRouterTest.java` | Pass a Silver writer to the processor. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/lakehouse/LakehouseTablesTest.java` | Expect `source_commit_lsn`. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/lakehouse/StorageTier.java` | Expose the read-only object-store secret to tests. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/metrics/HeartbeatStalenessGaugeTest.java` | New. The gauge moves only after the Silver commit, and never backwards. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/metrics/MetricsServerTest.java` | Cover the new metric names, and that the histogram reaches past 300 s. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/pipeline/BatchProcessorTest.java` | Cover Silver ordering, replay, misfits and failures. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/pipeline/PipelineFixture.java` | Add an in-memory Silver writer and the heartbeat topic. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/silver/BatchCoalescerTest.java` | New. Coalescing order and skip counts. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/silver/IcebergSilverWriterTest.java` | New. The writer on an in-memory catalog, including replay, restart, a bounded index and racing writers. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/silver/InMemorySilverWriter.java` | New. The guard over maps, for pipeline tests. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/silver/SilverLsnGuardTest.java` | New. The comparison rule, including a transaction open during a snapshot and replay from any point. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/silver/SilverRowMapperTest.java` | New. Type conversion and rejected rows. |
| `AGENTS.md` | Amend the Silver write invariant for live events against snapshot reads (owner decision). |
| `architecture.md` | Amend §4.2 and D16, and append the M06 change-log entry. |
| `database.md` | Document `source_commit_lsn` and the LSN source of snapshot reads. |
| `specs.md` | Align the snapshot-precedence wording with D16. |
| `testing.md` | Align the guard test scope and the experiment 4 assertion with D16. |
| `design.md` | Align the outcome panel description with D16. |
| `security.md` | Refer to the guard rules instead of restating them. |
| `README.md` | Align the Silver summary with D16. |
| `docs/m06-sink-silver.md` | New. Behaviour, metrics, upgrade note, acceptance evidence and five Tentative RCAs. |
| `plan.md` | Record M06 and its amended guard rule. |
| `CHANGELOG.md` | Record this inventory. |

**Verification:**
- **Maven (JDK 21):** Spotless, Checkstyle and `verify -Pintegration` pass for `common-observability` and `cdc-sink`: 28 + 156 unit tests and 4 integration tests, including `SinkSilverIT`. SpotBugs/FindSecBugs at Low finds 0. `cdc-sink` unit tests alone cover 92% of lines and branches.
- **Compose:** after 90 s of load with three concurrent incremental snapshots, Silver equalled the source, with no DLQ record and no duplicate key. A full offset replay added no Silver snapshot. A catalog outage drained without loss. An update held open across a snapshot read reached Silver.
- **Image:** trivy reports 0 fixable HIGH/CRITICAL findings for `cdc-sink`.
- **CI scripts and guards:** 110/110 Bats tests, shellcheck, the PII, forbidden-file and workflow guards, gitleaks and the compose budget pass.
- **Not run locally:** `ControlPlaneContractIT` and the full 18-service stack. Remote Phase 16 must pass before the draft is marked ready.

**PR:** [PR #13](https://github.com/utkarshmankad/cdc-lab/pull/13).

### 2026-12-12 — M09 control-plane verification

**Tentative RCA, Compose startup.** Kafka 1 exited with NodeExists for /brokers/ids/1 while both other brokers and all three ZooKeeper nodes were healthy. The old ephemeral owner expired in the ZooKeeper logs eight seconds after the failed registration. Startup stopped before Connect and the sink, leaving 1,712 bytes retained on the inactive slot. Confidence is high that the previous session outlived the first startup attempt. Retry startup after expiry without deleting state, then verify the broker, task, slot and data flow.

**Changed files**

- `api.md`, `testing.md`, `architecture.md` and `plan.md` record the approved snapshot limits, experiment lifecycle, Avro reader/writer cases, internal listener and M09 progress. `CHANGELOG.md` tracks the file inventory and verification.
- `docker-compose.yml` supplies signal writer and webhook credentials by environment reference. The API module's `pom.xml` adds dependencies for Kafka and integration tests. `spotbugs-exclude.xml` limits endpoint inventory matches to the secured methods and one servlet header match to the secret comparison. The verifier hashes the untrusted header and uses constant-time comparison.
- `ApiContract.java` and `contracts/openapi.yaml` include the experiment lookup error and updated API contract. `Mutations.java` and `SourceController.java` share client-scoped idempotency. `Sources.java` and `CollectionPage.java` share limit validation.
- `OperationsController.java` signals snapshots and records experiment runs. `SchemaController.java` checks and configures compatibility. `DlqIndexer.java` persists sanitized metadata. `HistoryController.java` paginates histories.
- `WebhookSecurity.java`, `AlertWebhookVerifier.java` and `AlertController.java` isolate, authenticate and deduplicate alert groups. `AlertWebhookVerifierTest.java` and `ControlPlaneContractIT.java` exercise delivery, authorization, persistence and all seven registry modes.

**Verification findings.** Broker startup succeeded after session expiry. A source detail request briefly returned 502 while Connect returned 404 for the new connector's status. Retrying after worker assignment succeeded. The registry can return a negative compatibility response for malformed input. The API maps invalid schemas to 400 and valid incompatibilities to 422. Additional test cases brought branch coverage above the unchanged 80% gate after an initial 79.5% result.

**Snapshot delivery.** On the M08 base, the M05 sink rejected two incremental reads missing `source.lsn`. The API indexed the sanitized DLQ metadata. A separate fresh Compose stack with the M06 sink from PR #13 (35e0d75) processed one product create and one incremental read with zero product DLQ entries. Deploy the M06 sink for this path. M09 tracks the signal as REQUESTED until a completion feed exists.

[PR #14](https://github.com/utkarshmankad/cdc-lab/pull/14) records the M09 checklist in `plan.md` and verification in `architecture.md` and `CHANGELOG.md`. Full Maven integration and coverage gates passed with 918/995 API lines and 320/375 branches covered. Nine contract tests exercised all seven registry modes. OpenAPI parity matched all 23 error codes. Dependency policy, API image scan, repository guards and 110 Bats tests passed.

## 2026-12-12 — M10 Prometheus, alerts, Alertmanager and Grafana

Add the observability stack: metrics from every service, the three mandatory alerts with their delivery to the control-plane API, and three Grafana dashboards.

| File | Change and reason |
|---|---|
| `.env.example` | Add the secret of the metrics-only MinIO account and the Grafana and Kafka UI passwords. |
| `docker-compose.yml` | Add `prometheus`, `alertmanager`, `grafana`, `postgres-exporter` and `kafka-exporter` with the limits of architecture.md §7, the JMX exporter agent on the ten Confluent JVMs, the webhook secret, the volume that hands Prometheus its MinIO token, and the on-demand, read-only `kafka-ui` (profile `ui`). |
| `infra/alertmanager/alertmanager.yml` | New. One route to the control-plane webhook, authenticated with the mounted `WebhookSecret`. |
| `infra/grafana/dashboards/cdc-control-plane-iceberg.json` | New. Dashboard 3 of design.md. |
| `infra/grafana/dashboards/cdc-pipeline-overview.json` | New. Dashboard 1 of design.md, also the Grafana home page. |
| `infra/grafana/dashboards/cdc-streaming-ha.json` | New. Dashboard 2 of design.md. |
| `infra/grafana/provisioning/dashboards/cdc-lab.yml` | New. Load the dashboards from files, read-only. |
| `infra/grafana/provisioning/datasources/prometheus.yml` | New. The default datasource, UID `prometheus`. |
| `infra/jmx-exporter/kafka-connect.yml` | New. Rebalance, task state and Debezium snapshot metrics. |
| `infra/jmx-exporter/kafka.yml` | New. Replication, controller and traffic metrics of the brokers. |
| `infra/jmx-exporter/schema-registry.yml` | New. Registered schemas and refused registrations. |
| `infra/jmx-exporter/zookeeper.yml` | New. Leader, latency, connection and znode metrics. |
| `infra/minio/bootstrap.sh` | Create the account `prometheus_metrics` and write its metrics token for Prometheus. |
| `infra/postgres-exporter/queries.yaml` | New. `pg_replication_slot_wal_retained_bytes` per slot. |
| `infra/prometheus/cdc.rules.yml` | New. The three mandatory alerts. |
| `infra/prometheus/prometheus.yml` | New. 15 s scrapes of all 19 targets, and the Alertmanager address. |
| `infra/prometheus/secrets/minio-metrics-token` | New. Placeholder that lets `promtool check config` resolve the token path. The real token is mounted over it. |
| `infra/prometheus/tests/cdc.test.yml` | New. `promtool` unit tests of the alert rules. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/CdcSinkApplication.java` | Export the resident memory of the process. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/lakehouse/LakehouseBootstrapIT.java` | Test that the metrics token opens only the metrics endpoints. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/lakehouse/StorageTier.java` | Give the bootstrap its new variables and expose the token. |
| `modules/common-observability/src/main/java/com/cdclab/observability/ProcessMemoryMetrics.java` | New. `process_resident_memory_bytes`, which Micrometer lacks. |
| `modules/common-observability/src/test/java/com/cdclab/observability/ProcessMemoryMetricsTest.java` | New. Parsing, missing values and platforms without procfs. |
| `modules/control-plane-api/src/main/java/com/cdclab/controlplane/AlertController.java` | Store no end time for a firing alert. Alertmanager sends `0001-01-01`. |
| `modules/control-plane-api/src/main/java/com/cdclab/controlplane/ConnectClient.java` | Expose the worker host names. |
| `modules/control-plane-api/src/main/java/com/cdclab/controlplane/ConnectStatusPoller.java` | New. Connector state, failed tasks and tasks per worker. |
| `modules/control-plane-api/src/main/java/com/cdclab/controlplane/ControlPlaneApplication.java` | Export the resident memory of the process. |
| `modules/control-plane-api/src/main/java/com/cdclab/controlplane/ExperimentMetrics.java` | New. `cdc_experiment_active` for the Grafana annotations. |
| `modules/control-plane-api/src/main/java/com/cdclab/controlplane/IdempotencyService.java` | Count new, replayed and conflicting requests. |
| `modules/control-plane-api/src/main/java/com/cdclab/controlplane/OperationsController.java` | Use the shared list of experiment types. |
| `modules/control-plane-api/src/main/resources/application.properties` | Publish the latency histogram, and give the scheduled jobs three threads so that they do not delay each other. |
| `modules/control-plane-api/src/test/java/com/cdclab/controlplane/ConnectStatusPollerTest.java` | New. How connector and task states combine. |
| `modules/control-plane-api/src/test/java/com/cdclab/controlplane/ControlPlaneContractIT.java` | Cover the new metrics, the Prometheus endpoint and the zero end time. |
| `scripts/ci/lib/compose_budget.py` | Require the JVM bounds for `kafka-ui` too. |
| `scripts/ci/tests/lakehouse_config.bats` | Allow exactly one MinIO admin action, `admin:Prometheus`. Any other still fails. |
| `scripts/ci/tests/observability_config.bats` | New. Run the alert tests and check the observability configuration. |
| `README.md` | Document the Kafka UI and the new memory total. |
| `specs.md` | Add the on-demand `kafka-ui` to the memory budget and Decision D1. |
| `architecture.md` | Record the versions, the Kafka UI, the JMX exporter on ZooKeeper, and the M10 change-log entry. |
| `design.md` | Align panels, queries, alert expressions and metric owners with what the services export. |
| `security.md` | Document the metrics account and the observability interfaces. |
| `docs/m10-observability.md` | New. How it works, acceptance evidence, Tentative RCAs and known limits. |
| `plan.md` | Record M10. |
| `CHANGELOG.md` | Record this inventory. |

**Verification:**
- **Maven (JDK 21):** Spotless, Checkstyle, `verify -Pintegration`, `-Pcontracts` and the coverage gate pass: 204 unit and 16 integration tests. SpotBugs/FindSecBugs at Low finds 0. OpenAPI parity matches all 23 error codes.
- **Compose:** from empty volumes all 22 core containers are healthy and all 19 targets are up. One outage fired and resolved all three alerts, and the API stored each once per state.
- **CI scripts and guards:** 122/122 Bats tests, shellcheck, actionlint, promtool, amtool, the PII, forbidden-file and workflow guards, gitleaks and the compose budget (7,808 MiB) pass.
- **Kafka UI:** login, Avro decoding and read-only mode checked live; stable at about 420 of 512 MiB under parallel searches.
- **Images:** Trivy reports 0 fixable HIGH/CRITICAL findings for the two rebuilt project images. Third-party images are listed in [docs/m10-observability.md](docs/m10-observability.md).

**PR:** [PR #15](https://github.com/utkarshmankad/cdc-lab/pull/15).

## 2026-12-12 — Runbook for the cdc-sink crash loop (incident #16)

| File | Change and reason |
|---|---|
| `debugging.md` | Add Runbook H: detection, RCA matrix, remediation, verification and the full record of incident #16. Runbooks D and G point to `RestartCount`, because `OOMKilled` is reset by a restart. |
| `docs/m06-sink-silver.md` | Link the known small-file limit to the incident. |
| `CHANGELOG.md` | Record this inventory. |

**Verification:** every detection command was run against the live stack. The remediation restored the service: lag fell from 206,869 to 0, the alert resolved, and Silver equals PostgreSQL row by row. No code or configuration changes.

## 2026-12-12 — Sink table maintenance (fix for incident #16)

`cdc-sink` now compacts its tables and expires old snapshots, starts in seconds, and stays within its memory limit.

| File | Change and reason |
|---|---|
| `docker-compose.yml` | Fit the sink's JVM bounds into its 512 MiB: heap 256 MiB, capped code cache and direct buffers, two Iceberg worker threads. |
| `infra/prometheus/cdc.rules.yml` | Add `CdcSinkRestarting` and `CdcConsumerLagGrowing`. |
| `infra/prometheus/tests/cdc.test.yml` | Test both alerts, including a single restart, a short burst and a draining backlog, which must stay silent. |
| `infra/grafana/dashboards/cdc-control-plane-iceberg.json` | Add "Iceberg Files per Table" and "Sink Maintenance & Restarts". |
| `infra/grafana/dashboards/cdc-pipeline-overview.json` | Show the two new alerts in the alert timeline. |
| `modules/cdc-sink/Dockerfile` | Same JVM bounds as Compose. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/CdcSinkApplication.java` | Wire the maintenance, and export the process start time for the restart alert. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/SinkConfig.java` | Add `CDC_SINK_COMPACTION_MIN_FILES` and `CDC_SINK_SNAPSHOT_MAX_AGE_MS`. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/LakehouseBootstrap.java` | Set the metadata limits on existing tables. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/LakehouseTables.java` | Keep only the newest 20 metadata files per table. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/LiveRows.java` | New. Reads a table with every file opened once. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/maintenance/RowRelocation.java` | New. Tells the Silver index where compaction moved its rows. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/maintenance/TableCompactor.java` | New. Merges small files and applies position deletes in one commit. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/maintenance/TableMaintenance.java` | New. Decides when a table is compacted and its snapshots are expired. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/metrics/SinkMetrics.java` | Add file counts, maintenance time and maintenance failures. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/pipeline/SinkLoop.java` | Run the maintenance after a batch whose offsets are committed. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/IcebergSilverWriter.java` | Move the index along with compacted rows. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/KeyFingerprints.java` | New. Recognises new keys without reading the table. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/SilverIndex.java` | Read tables through `LiveRows`, and look up only keys that may exist. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/silver/SilverWriter.java` | Add the relocation contract. |
| `modules/cdc-sink/src/main/resources/logback.xml` | Silence one log line per opened Parquet file. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/SinkConfigTest.java` | Reject invalid maintenance settings. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/SinkSilverIT.java` | Compact the real tables and check with DuckDB that nothing changed. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/SinkStack.java` | Accept extra settings. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/lakehouse/LakehouseBootstrapTest.java` | Cover the metadata limits on older tables. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/maintenance/TableMaintenanceTest.java` | New. Content, guard, schema change, expiry, pacing, fairness, races, and one open per file. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/pipeline/SinkLoopTest.java` | Expect one maintenance call per committed batch. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/silver/InMemorySilverWriter.java` | Implement the relocation contract. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/silver/KeyFingerprintsTest.java` | New. A known key is never reported as new. |
| `scripts/ci/tests/observability_config.bats` | Expect the two early warnings next to the mandatory alerts. |
| `scripts/ci/tests/sink_config.bats` | Expect the new JVM bounds. |
| `architecture.md` | Describe the maintenance, Decision D17 and the new JVM bounds. |
| `database.md` | Document the metadata limits and the reach of time travel. |
| `debugging.md` | Update Runbook H for a sink that compacts, and record the fix. |
| `design.md` | Add the two alerts, the two panels and the owners of the new metrics. |
| `docs/m06-sink-silver.md` | Mark the small-file limit as solved. |
| `README.md` | Mention the early warnings. |
| `specs.md` | Add the early-warning alerts. |
| `CHANGELOG.md` | Record this inventory. |

**Verification:**
- **Maven (JDK 21):** Spotless, Checkstyle, `verify -Pintegration` and the coverage gate pass: 223 unit and 16 integration tests. `cdc-sink` has 96% line and 93% branch coverage. SpotBugs/FindSecBugs at Low finds 0.
- **Live:** the fragmented tables of incident #16 went from 10,798 files to 20 within the committed 512 MiB. After 53 minutes of load, with one forced kill, 1,107,453 live rows and 1,312,835 events were identical to the source. Details in Runbook H ([debugging.md](debugging.md)).
- **CI scripts and guards:** 122/122 Bats tests, including the alert unit tests, shellcheck, the PII and forbidden-file guards, gitleaks and the compose budget (7,808 MiB, unchanged) pass.
- **Image:** Trivy reports 0 fixable HIGH/CRITICAL findings for `cdc-sink`.

**PR:** [PR #18](https://github.com/utkarshmankad/cdc-lab/pull/18).

## 2026-12-14 — M11 Phase 14 smoke test

- `scripts/ci/smoke.sh` starts the complete Compose topology from built images, forces live stack probes and activates the existing Phase 14 marker on PR and scheduled runs.
- `scripts/ci/lib/smoke.py` verifies health, memory, OAuth roles, registration, task assignment, PostgreSQL writes, Iceberg commits and the observability endpoints. It pins and verifies the DuckDB Linux CLI for amd64 and arm64.
- `scripts/ci/tests/smoke.bats` checks memory limits, missing or restarted services, OOM kills, target completeness, archive integrity, fixture identity and query results.
- `README.md` documents local execution and retained data. `architecture.md` explains the isolated read-only probe. `plan.md` tracks M11. This `CHANGELOG.md` entry records the implementation and verification.

**Tentative RCA, token acquisition.** Both client requests returned 401 with no secret field. In a paired probe, adding the synthetic client secret yielded a token and a successful authenticated read for both roles. Confidence is high that the mock issuer requires the field. The harness now follows the README client format.

**Tentative RCA, false timeout.** DuckDB printed a boolean from secret creation and all eight table names. The original count included that extra line. Confidence is high because the captured responses contained every name. The harness now checks membership of each expected result. Regression tests cover extra lines, duplicates and absent tables.

**Post-fix verification.** The repeat run matched all eight tables in 3.55 s. A clean Colima run with fresh volumes and a cold CLI cache matched the new UUIDs in 9.46 s. It measured 3,698.26 and 4,067.58 MiB for 22 healthy services with zero restarts or OOM kills. All 19 Prometheus targets were up and both Grafana requests passed. Local checks passed for 129 Bats cases, 223 unit tests, 16 integration tests, static analysis, merged coverage, the contracts profile, OpenAPI parity (23 error codes), ShellCheck, workflow lint, repository guards and the Compose budget.

[PR #19](https://github.com/utkarshmankad/cdc-lab/pull/19) records the M11 checklist in `plan.md` and links the verification history in `architecture.md` and `CHANGELOG.md`.

### 2026-12-14 — M11 PR #19 integration gate

**Tentative RCA.** Phase 14 passed in 3 min 22 s on GitHub Actions. All eight Iceberg checks passed in 7.85 s and both memory samples stayed below 4,022 MiB. Phase 7 failed separately in `SinkSilverIT.compactionKeepsTheStateThatDuckDbReads`. After 12 committed heartbeats the report still showed four product delete files, completed maintenance on four other tables and no Silver product maintenance. D17 permits a turn to be deferred during the shared pause. Offset commits also precede maintenance. Confidence is high that the fixed batch count raced the scheduler. A maintenance error or persistent nonzero count after bounded progress would contradict this diagnosis.

**Plan.** Change only `modules/cdc-sink/src/test/java/com/cdclab/sink/SinkSilverIT.java` to keep driving committed batches within the existing wait bound until product compaction is observable. Preserve the metric, failure, stale-read and DuckDB content assertions. Repeat local integration checks and hosted CI.

**Post-fix verification.** The test now advances one heartbeat at a time within the existing 60-second wait and checks zero product delete files in both Prometheus and Iceberg. The full Maven integration build, static analysis, merged coverage, contracts and OpenAPI parity passed on Colima. The production maintenance policy is unchanged.

## 2026-12-15 — M12 traffic generator and measurement helpers

- `plan.md` marks M12 in progress. `architecture.md` records the load profile and verification design. `CHANGELOG.md` records this inventory and test evidence.
- Root `pom.xml` adds the reactor module. `modules/traffic-generator/pom.xml` configures JDBC, testing, image dependencies and required coverage inputs. `modules/traffic-generator/Dockerfile` runs the generator as a non-root user. `docker-compose.yml` supplies the optional load profile, memory and JVM bounds, database credential and readiness check.
- In `modules/traffic-generator/src/main/java/com/cdclab/traffic/`, `RetailWorkloadModel.java` allocates deterministic retail operations, `RetailWriter.java` writes related rows atomically, `Workload.java` paces concurrent lanes and `Generator.java` runs the three phases and emits their boundaries.
- In the corresponding test package, `RetailWorkloadModelTest.java` checks pacing, mix and synthetic IDs. `WorkloadIT.java` verifies PostgreSQL 16 writes, missing-row rejection and concurrency against the lab schema.
- `scripts/ci/lib/smoke.py` exposes source registration, DuckDB setup and configurable service checks for reuse. `scripts/ci/lib/perf_metrics.py` measures freshness and lag, checks DLQ offsets and compares source and Silver values. `scripts/ci/lib/flash_sale.py` coordinates concurrent polling, resource checks and phase timing. `scripts/ci/tests/performance.bats` covers invalid samples, threshold boundaries, missing partitions, timing and parity.

**Local verification so far.** The initial static check rejected an overly broad exception declaration in the workload loop. Narrowing the declaration to the JDBC, interruption and asynchronous execution exceptions cleared the finding without exclusions. Two unit tests and one PostgreSQL integration test passed. The module covered 118 of 128 lines and 20 of 20 branches. All 133 Bats tests and the Compose budget passed. Colima verified three retained soft deletes, concurrent status reads and the M11 smoke path with all eight tables in 1.99 seconds. This does not certify the five-minute Phase 15 run.

### 2026-12-15 — M12 flash-sale acceptance

- `testing.md` and `architecture.md` record the approved 45,500-change total and why the 500 launches are additional. `README.md` describes local execution, synthetic data and teardown.
- `scripts/experiments/perf-flash-sale.sh` activates Phase 15 and runs `scripts/ci/lib/flash_sale.py` with a fixed 36,000 paced burst. `RetailWorkloadModelTest.java` verifies the fivefold rate, operation mix and total.

**Fresh Colima acceptance.** The generator completed 45,500 measured changes in 300 seconds. Baseline p95 freshness was 2.837 s. Lag fell to 48 records after 3.37 s of cooldown. API p95 was 13.956 ms. DuckDB matched 36,853 live rows by key and monetary value plus three soft deletes. The DLQ remained empty. Across 23 services peak sampled usage was 4,937.11 MiB with no restarts or OOM kills. All 226 unit tests, 17 integration tests, 133 Bats tests, static analysis, four coverage gates and OpenAPI parity passed. The generator covered 118/128 lines and 20/20 branches.

[PR #20](https://github.com/utkarshmankad/cdc-lab/pull/20) records the M12 checklist in `plan.md` and the PR references in `architecture.md` and `CHANGELOG.md`.

## 2026-12-15 — Graceful stop of cdc-sink

The sink-outage experiment of M13 showed that a planned stop aborts the batch in progress.

| File | Change and reason |
|---|---|
| `modules/cdc-sink/src/main/java/com/cdclab/sink/StopSignal.java` | New. Runs an action on SIGTERM or SIGINT before the JVM starts its shutdown hooks. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/CdcSinkMain.java` | Install the handler; exit with status 0 after a requested stop and 1 after a fatal error. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/CdcSinkApplication.java` | Add `stop()` and `stopRequested()`, so that the loop can end before the resources are closed. |
| `modules/cdc-sink/src/test/java/com/cdclab/sink/StopSignalTest.java` | New. Sends a real SIGTERM to a child JVM that still needs the Iceberg pool, with the handler and with a hook only. |
| `modules/cdc-sink/Dockerfile` | Correct the comment on how SIGTERM is handled. |
| `docs/m05-sink-bronze-dlq.md`, `architecture.md`, `CHANGELOG.md` | Describe the behavior, the decision and this inventory. |

**Tentative RCA.**
- **Symptom:** after `docker compose stop cdc-sink` under load, the next start redelivered 149 records into Bronze. Silver stayed correct.
- **Findings:** the duplicates of all twelve retail partitions came from one batch. The sink had committed its four Bronze tables and one Silver table, then logged `Micro-batch failed` with a `RejectedExecutionException`. In Iceberg 1.12.0, `ThreadPools` creates its worker pool with `MoreExecutors.getExitingExecutorService`, which registers a shutdown hook.
- **Root cause:** the hook of the pool and the hook of the sink run at the same time (High confidence; the hook-only case of `StopSignalTest` reproduces it).

**Post-fix verification.** The sink-outage experiment ran three times against the fixed image on a full Colima stack under load. Each stop ended with status 0, no batch failed, and Bronze held 6,841, 6,865 and 6,972 Kafka offsets with no redelivered copy. Silver matched the source in all three runs. All 228 unit tests, 17 integration tests, SpotBugs, style checks and the four coverage gates passed. 132 of 133 Bats tests passed locally; the alert-rule test needs `promtool`, which this host lacks, and runs in Phase 4.

**PR:** [PR #21](https://github.com/utkarshmankad/cdc-lab/pull/21).

## 2026-12-15 — M13 connector and sink outage experiments

| File | Change and reason |
|---|---|
| `scripts/experiments/connector-outage.sh` | New. Entry point of experiment 1. |
| `scripts/experiments/sink-outage.sh` | New. Entry point of experiment 5. |
| `scripts/experiments/wal-ballast.sh` | New. Churns `wal_ballast` until the slot retains more than 1.1 GiB, with an upper bound. |
| `scripts/experiments/lib/experiment.py` | New. Shared helpers: load, alert polling, lag, freshness, offset and Bronze checks, result recording. |
| `scripts/experiments/lib/connector_outage.py` | New. Pause, three alerts, resume, slot drain, data check, alert resolution. |
| `scripts/experiments/lib/sink_outage.py` | New. Stop, growing lag, restart, offset check, catch-up under load, data check. |
| `scripts/ci/lib/perf_metrics.py` | Compare all changing columns instead of one amount per table, which also tightens Phase 15. Expose the exporter text and the row count for reuse. |
| `scripts/ci/lib/smoke.py` | Let `request` send a given HTTP method, for the PATCH of an experiment. |
| `scripts/ci/lib/workflow_guard.py` | Require that the experiment job runs on the nightly and manual events only. |
| `scripts/ci/tests/experiments.bats` | New. Tests of the helper logic and of `wal-ballast.sh`. |
| `scripts/ci/tests/performance.bats`, `scripts/ci/tests/repo_guards.bats` | Adapt to the stricter comparison; test the new guard rule. |
| `.github/workflows/ci.yml` | Accept manual runs with 1 or 3 rounds, wait for the load generator, upload redacted logs, compile the new Python files in Phase 4. |
| `.github/ci-cd-rules.md` | Describe manual experiment runs (owner-approved 2026-12-15). |
| `debugging.md` | Correct Runbooks A, C, D and H against the observed alerts; add the observed alert times. |
| `testing.md`, `README.md`, `architecture.md`, `plan.md`, `CHANGELOG.md` | Describe the measurements, the usage, the design, the milestone status and this inventory. |

**Tentative RCAs.**
- *Incomplete partition metrics on a fresh stack:* Debezium creates a topic with its first event, so empty tables have none. The experiments now write one change per table first (High confidence; the exporter listed only the heartbeat topic).
- *`wal-ballast.sh` refused a paused connector:* it expected an inactive slot, as Runbooks A and C said. A 45 s probe showed `active = true` with a frozen `confirmed_flush_lsn` while the connector was `PAUSED`. Script and runbooks are corrected (High confidence).
- *First hosted run failed after 2 s:* the workflow did not wait for the load generator, which was still `starting`. The job now uses `--wait` (High confidence).
- *Redelivered Bronze rows after a planned sink stop:* a shutdown-order fault in the sink, fixed separately in [PR #21](https://github.com/utkarshmankad/cdc-lab/pull/21). At-least-once delivery allows these copies, and Silver was correct every time.

- *Second hosted run lost its load 40 s after the WAL ballast:* the checkpoint that the ballast caused stalled the disk, and the generator aborts when one commit takes longer than a second. The ballast is now spread over time, and the load starts again after such an abort, at most three times. Freezing PostgreSQL for 2.5 s reproduced the abort locally, and the next hosted run hit and reported one (High confidence).
- *Two hosted jobs failed outside the project:* Maven Central answered 429 in Phase 12, and the registry of the MinIO client refused a token in Phase 14. Both passed later without a change.

**Verification with the final scripts**, three runs in a row of each experiment in both environments:

| Check | Colima, connector | Colima, sink | GitHub, connector | GitHub, sink |
|---|---|---|---|---|
| Fault | paused 366–378 s | stopped 60 s | paused 352–360 s | stopped 60 s |
| Effect | all three alerts, 1.10–1.11 GiB of WAL | lag grew by 3,610–3,648 | all three alerts, 1.11–1.12 GiB of WAL | lag grew by 3,623–3,630 |
| Recovery | slot drained in 19–31 s, alerts resolved in 331–334 s | caught up in 13–15 s | slot drained in 13–28 s, alerts resolved in 331–332 s | caught up in 22–29 s |
| Kafka offsets, none missing in Bronze | 24,001–25,950 | 6,972–7,152 | 23,290–24,338 | 8,109–8,457 |
| Silver against the source | identical | identical | identical | identical |
| Load restarts after a stall | 0 | 0 | 1 in round 1 | 0 |

The hosted results are from [run 49477108587](https://github.com/utkarshmankad/cdc-lab/actions/runs/49477108587), in which all applicable phases and the CI gate passed as well. No DLQ record, container restart or OOM kill occurred. All 145 Bats tests, shellcheck, actionlint, gitleaks, the PII, forbidden-file and workflow guards and the Compose budget passed. The milestone changes no Java code.

**PR:** [PR #22](https://github.com/utkarshmankad/cdc-lab/pull/22).

## 2026-12-15 — M14 worker crash and incremental snapshot experiments

Automate failure experiments 2 and 4 against the live stack, including the loss of one ZooKeeper node and one broker. Fix the JVM settings of the Connect workers, which did not fit their memory limit. No application code, service or memory limit changes.

| File | Change and reason |
|---|---|
| `scripts/experiments/worker-crash.sh`, `scripts/experiments/lib/worker_crash.py` | New. Kill `connect-1` and the task owner, then the ZooKeeper leader, then the active Kafka controller, all under load. Assert the takeover within 30 s, flowing changes, full recovery, no lost or duplicated change and no mandatory alert. |
| `scripts/experiments/incremental-snapshot.sh`, `scripts/experiments/lib/incremental_snapshot.py` | New. Snapshot `products` through the API while its rows are updated and deleted and while a transaction stays open across the snapshot. Assert that Silver equals the source, that `source_commit_lsn` never decreases between samples, and that reads and live changes did overlap. |
| `scripts/experiments/lib/experiment.py` | Add shared helpers: steady lag, service start, lakehouse queries, replay count, guard counters and the check for unwanted alerts. |
| `scripts/experiments/lib/sink_outage.py` | Use the shared helpers for the steady lag and the service start. |
| `scripts/ci/lib/perf_metrics.py` | Name the `psql` command of the load role, so that a session can stay open. |
| `scripts/ci/tests/experiments.bats` | Test the new logic, including the restart of a killed node after a failed check. |
| `docker-compose.yml`, `docs/m03-source-connect.md` | Connect workers: heap 256 instead of 304 MiB and two malloc arenas (owner-approved 2026-12-16). |
| `scripts/ci/tests/kafka_connect_config.bats` | Keep both settings on all three workers. |
| `debugging.md` | Extend Runbook B with the stale task owner, replays and the restart of a ZooKeeper node or broker; add the observed takeover times. |
| `testing.md`, `README.md`, `architecture.md`, `plan.md`, `CHANGELOG.md` | Describe the measurements, the usage, the design, the milestone status and this inventory. |

**Tentative RCA.** *The first snapshot run ended with "generator sessions are still open":* the check that the load has stopped counts every session of the load role, and the experiment still held its own open transaction session. The session is now closed right after its commit (High confidence; the next run passed).

**Tentative RCA: Connect worker killed for lack of memory.**
- *Symptoms:* `connect-1` was OOM-killed one second after a connector resumed onto 1.1 GiB of WAL. It had served three snapshots before. In a later run it was killed during the third snapshot itself. Another worker took over and Silver equalled the source.
- *Findings:* the resident memory of the task owner rose to the 512 MiB limit during the snapshots. With a limit of 1 GiB it reached 649 MiB: 514 MiB in the JVM's native memory tracking, with a full heap of 304 MiB, and about 135 MiB outside it.
- *First hypothesis, rejected:* too many malloc arenas alone. With two arenas the worker was still killed.
- *Root cause:* heap, JVM overhead and native allocations together exceed the limit (High confidence; measured).
- *Fix:* a heap of 256 MiB and two arenas. The heap in use fell to 45–80 MiB after garbage collections, so 256 MiB is enough.

**Check of the experiment itself.** Against a sink whose guard compared `source_lsn` alone, `incremental-snapshot.sh` failed with "missing Silver soft deletes". That sink existed only in a temporary copy.

**Verification with the final settings**, three runs in a row of each experiment in both environments:

| Check | Colima, worker crash | Colima, snapshot | GitHub, worker crash | GitHub, snapshot |
|---|---|---|---|---|
| Effect | task takeover 20.4–23.4 s, ZooKeeper 1.1–1.2 s, broker 15.0–16.0 s | 10,118–30,338 reads, 207–241 rows both read and changed | task takeover 11.1–14.2 s, ZooKeeper 1.2–1.3 s, broker 18.6–21.2 s | 15,666–35,876 reads, 234–239 rows both read and changed |
| Replays and skips | 484–617 replayed events, no effect on Silver | 0 reads skipped behind a live row | 49–244 replayed events, no effect on Silver | 0 reads skipped behind a live row |
| Kafka offsets, none missing in Bronze | 12,903–16,103 | 22,673–45,546 | 13,269–15,795 | 31,324–59,451 |
| Silver against the source | identical | identical | identical | identical |

On Colima the order was three snapshots, a connector outage, another snapshot, three worker crashes and a sink outage, all on one stack. The task owner peaked at 489 of 512 MiB. A `worker-crash.sh` that was terminated after its first kill started the worker again and recorded the run as `FAILED`.

The hosted results are from [run 49695295377](https://github.com/utkarshmankad/cdc-lab/actions/runs/49695295377), in which all applicable phases, the CI gate and three rounds of the M13 experiments passed as well. All 158 Bats tests, shellcheck, actionlint, gitleaks on the changes, the PII, forbidden-file and workflow guards and the Compose budget passed. The milestone changes no Java code.

One run of the pull request failed in Phase 6 because Maven Central answered 409 to dependency downloads. No test failed, and the hosted run of the same commit passed that phase.

**PR:** [PR #23](https://github.com/utkarshmankad/cdc-lab/pull/23).

## 2026-12-16 — M15 schema evolution experiment

Automate failure experiment 3: add a column to the source, the stream and the lakehouse under load, and prove that incompatible schemas are refused in all 7 compatibility modes. With it, all five experiments of specs.md §4 exist. No service, port, memory limit or API contract changes.

| File | Change and reason |
|---|---|
| `modules/traffic-generator/src/main/java/com/cdclab/traffic/SchemaEvolve.java` | New. The `schema-evolve` command: expand Silver, check compatibility through the API, then alter the source as `schema_evolver`. Every step is repeatable, and the lock on the source is requested only briefly. |
| `modules/traffic-generator/src/main/java/com/cdclab/traffic/CompatibilityGate.java` | New. Read the registered schema, obtain an operator token and submit the candidate. Anything but a positive verdict stops the evolution. |
| `modules/traffic-generator/src/main/java/com/cdclab/traffic/CandidateSchema.java` | New. Derive the envelope schema that Debezium will register for the new column. |
| `modules/traffic-generator/pom.xml` | Add `iceberg-api`, `iceberg-core`, `jackson-databind` and the shared `LogSanitizer`, without the logging dependencies of `common-observability`. |
| `modules/traffic-generator/entrypoint.sh`, `modules/traffic-generator/Dockerfile` | New entrypoint script: it starts the load as before, or `schema-evolve` if that argument is given, and refuses anything else. |
| `modules/traffic-generator/src/test/java/com/cdclab/traffic/CandidateSchemaTest.java`, `CompatibilityGateTest.java`, `SchemaEvolveTest.java`, `StubServices.java` | New. Unit tests and the local HTTP stub they share. |
| `modules/traffic-generator/src/test/java/com/cdclab/traffic/SchemaEvolveIT.java` | New. Run the command against PostgreSQL with the project's roles and the real REST catalog server: a 422 leaves the source unchanged, open transactions are waited for, other roles and column types fail. |
| `modules/traffic-generator/src/test/java/com/cdclab/traffic/SourceDatabase.java`, `WorkloadIT.java` | Move the PostgreSQL test container into a shared class. |
| `docker-compose.yml` | Say why the load service does not have the credentials of `schema-evolve`. |
| `scripts/experiments/schema-evolution.sh`, `scripts/experiments/lib/schema_evolution.py` | New. The experiment. |
| `scripts/experiments/lib/experiment.py` | Let a request choose its client, because only `cdc-admin` may set `NONE`. |
| `scripts/ci/tests/experiments.bats` | Test the candidate schemas, the expected verdicts, the error handling and the entrypoint, and that only the one-off container gets the credentials. |
| `testing.md`, `security.md`, `debugging.md`, `README.md`, `architecture.md`, `plan.md`, `CHANGELOG.md` | Describe the measurements, the accounts, the runbook entry, the usage, the design, the milestone status and this inventory. |

**Verification on Colima:**
- `schema-evolution.sh` passed three times in a row on a fresh stack, and three times in a row again after its credentials had been limited to the one-off container. The new column was visible in Silver 3.0–3.9 s after the first write, and `schema-evolve` took 1.0–1.2 s. In every run the API accepted 18 and rejected 10 schemas as expected, no Kafka offset was missing from Bronze, Silver equalled the source and no mandatory alert fired.
- The sink compacted `products` while files with and without the column were mixed (44 data and 40 delete files became 4 and 0). The values were unchanged afterwards.
- `schema-evolve` peaked at 90 of 128 MiB, with 21 of 32 MiB of metaspace.
- Phase 14 and Phase 15 passed: API p95 14 ms, all 36,853 live rows identical, 4,463 MiB of memory at most.
- Maven: 235 unit tests, 19 integration tests (11 of them also as the contract suite), Spotless, Checkstyle, SpotBugs with FindSecBugs, OpenAPI parity and the coverage gate pass.
- All 165 Bats tests pass (the Prometheus rule test ran in the pinned image, because `promtool` is not installed on the host), as do shellcheck, actionlint, gitleaks on the changes, the PII, forbidden-file and workflow guards and the Compose budget.

**Verification on GitHub runners** ([run 49743190825](https://github.com/utkarshmankad/cdc-lab/actions/runs/49743190825)): three rounds of all five experiments passed, 15 of 15, as did all applicable phases and the CI gate. In the three schema evolution rounds the column was visible after 4.5–6.0 s and `schema-evolve` took 2.0–2.3 s. The load restarted once, in the third connector outage, which the experiment allows.

**PR:** [PR #24](https://github.com/utkarshmankad/cdc-lab/pull/24).

## 2026-12-16 — Complete Maven cache for CI

Maven Central answered HTTP 429 again and failed Phases 6 and 7 of PR #24, whose code was not involved. The owner asked for a fix of the cache.

| File | Change and reason |
|---|---|
| `scripts/ci/warm-maven-cache.sh` | New. Download everything the Maven jobs need, once for each state of the POMs. |
| `.github/workflows/ci.yml` | Phase 4 fills and saves the cache; every other Maven job only reads it. All jobs use the same key files. Remove the copy of the Maven repository that Phase 7 handed to Phase 13, which the cache replaces. |
| `scripts/ci/lib/workflow_guard.py`, `scripts/ci/tests/repo_guards.bats` | Reject a job other than Phase 4 that saves the cache, and a job with another cache key. |
| `.github/ci-cd-rules.md` | New section 4.4 with the rules of the cache. |
| `CHANGELOG.md` | This inventory. |

**Tentative RCA** (High confidence). A saved cache never changes. Phase 4 finished first and saved what Spotless and Checkstyle need, 38 MiB. Every later job restored that, downloaded the rest of about 570 MiB from Maven Central again, and could not save it.

**Verification:** the script filled an empty repository with 572 MiB in 117 s. With that repository, every Maven command of `ci.yml` passed in offline mode, including the integration and contract tests and the coverage gate. A first version without the `test-compile` step failed this test, because `go-offline` resolves some versions differently. The workflow guard with its new tests, actionlint and shellcheck pass.

**PR:** [PR #25](https://github.com/utkarshmankad/cdc-lab/pull/25).

## 2026-12-16 — M16 local TLS stack

Encrypt and authenticate the links between the infrastructure services with an overlay for the default stack, and prove every night that nothing else gets in. The default stack keeps its listeners, limits and JVM settings.

| File | Change and reason |
|---|---|
| `docker-compose.tls.yml` | New. The overlay: TLS 1.3 on ZooKeeper, Kafka, Schema Registry, Connect, PostgreSQL, MinIO and the Iceberg catalog; SCRAM accounts and ACLs on Kafka; the one-shot `kafka-access`; memory settings that fit the old limits. |
| `scripts/dev/gen-local-pki.sh`, `.gitignore` | New script that creates three CAs and the certificates in `.pki/`, which Git ignores. |
| `infra/tls/kafka-access.sh` | New. Create the SCRAM accounts and least-privilege ACLs. |
| `infra/tls/postgres-entrypoint.sh`, `infra/tls/pg_hba.conf` | New. Start PostgreSQL with TLS 1.3 and accept only encrypted network connections. |
| `infra/iceberg-rest/src/com/cdclab/catalog/TlsCatalogServer.java`, `infra/iceberg-rest/Dockerfile` | New launcher that serves the catalog over TLS, which the upstream server cannot, and accepts changes only from the services that write. The image compiles it; the default stack still runs the upstream class. |
| `infra/kafka/broker-ready.sh`, `infra/zookeeper/zk-ready.sh` | Let the health checks speak TLS. |
| `infra/prometheus/prometheus.yml`, `infra/prometheus/scrape/minio.yml`, `infra/prometheus/scrape/minio-tls.yml`, `docker-compose.yml` | Move the MinIO scrape jobs into a file of their own, so that the overlay can replace them. |
| `.env.example` | Add the passwords of the six Kafka accounts. |
| `modules/common-observability/src/main/java/com/cdclab/observability/KafkaClientSecurity.java`, `KafkaClientSecurityTest.java` | New. The Kafka client settings for a SCRAM account, shared by the sink and the API. |
| `modules/cdc-sink/src/main/java/com/cdclab/sink/SinkConfig.java`, `CdcSinkApplication.java`, `SinkConfigTest.java` | Use the account, if there is one, in every Kafka client, and never print its password. |
| `modules/control-plane-api/src/main/java/com/cdclab/controlplane/DlqIndexer.java` | Use the account, if there is one. |
| `modules/control-plane-api/src/main/java/com/cdclab/controlplane/ConnectorConfigBuilder.java`, `ConnectorConfigBuilderTest.java`, `ControlPlaneContractIT.java` | Let the connector verify the source database on the TLS stack. Leave the Avro converters to the Connect workers, which have the same settings. |
| `modules/traffic-generator/src/main/java/com/cdclab/traffic/Generator.java`, `SchemaEvolve.java`, `SchemaEvolveTest.java` | Read the service addresses from the environment; the defaults are unchanged. |
| `scripts/ci/smoke-tls.sh`, `scripts/ci/lib/tls_probe.sh` | New. The TLS smoke test. |
| `scripts/ci/lib/smoke.py`, `scripts/ci/stack-health.sh`, `scripts/ci/lib/connect_group_probe.py` | Probe the stack encrypted if it is the TLS stack. |
| `scripts/ci/compose-budget.sh`, `scripts/ci/lib/compose_budget.py` | Check the merged overlay as well. |
| `.github/workflows/ci.yml`, `scripts/ci/lib/workflow_guard.py`, `scripts/ci/tests/repo_guards.bats` | Add the job `nightly-tls-smoke`, and allow it on nightly and manual runs only. Run `./mvnw` in every job, and reject any other Maven (see the RCA below). |
| `scripts/ci/tests/tls_config.bats`, `scripts/ci/tests/observability_config.bats` | Reject an overlay that opens a link again, accepts older TLS or mounts another service's key; check that both MinIO scrape files agree. |
| `security.md`, `specs.md`, `testing.md`, `debugging.md`, `architecture.md`, `api.md`, `README.md`, `.github/ci-cd-rules.md`, `plan.md`, `CHANGELOG.md` | Describe the TLS stack, its accounts, tests, runbook, usage and design decisions, the milestone status and this inventory. |

**Tentative RCA — memory** (High confidence). With the JVM settings of the default stack, all three ZooKeeper nodes were OOM-killed at 192 MiB soon after the start, and a broker at 512 MiB under load. TLS adds Netty and native buffers, and G1 alone used 44 MiB for ZooKeeper's small heap. Smaller heaps, the serial collector for ZooKeeper and two malloc arenas solved it within the limits. The smoke test alone had passed before a broker was killed; only the Phase 15 load showed that.

**Tentative RCA — connector** (High confidence). The first source connector failed with `certificate_required`. The client of the Avro converter ignores the key store of the JVM, so it now gets its own setting on the Connect workers.

**Verification on Colima:**
- `smoke-tls.sh` passed on a new stack in about 2 minutes: all eight tables 4.0 s after the insert, and all 87 checks. The brokers logged denials for the forbidden accesses of the test and for nothing else, so no service lacks an ACL.
- The Phase 15 load passed all its thresholds on the TLS stack with the final settings: baseline freshness p95 2.8 s, API p95 15 ms, all 36,853 live rows identical, no restart or OOM kill, 4,835 MiB at most. The certificate rules of Connect and the catalog were tightened after this run; the smoke test, `schema-evolve` and Kafka UI were repeated. An earlier run on the same settings is not counted, because the laptop went to sleep during it.
- `schema-evolve` and Kafka UI (clusters, schemas, connectors and consumer groups) worked on the TLS stack. The five failure experiments were not run on it.
- The default stack passed the Phase 14 smoke test: all eight tables after 3.8 s.
- The first hosted run failed in Phase 4: the Docker Compose version of the runner ignores `!reset` inside a shared block, so ZooKeeper's unencrypted port would have stayed open there. `tls_config.bats` caught it. The overlay now sets the port to 0.

**Tentative RCA — Maven cache** (High confidence). A hosted run of this milestone failed in Phase 5 with HTTP 429 although the complete cache of PR #25 had been restored. The wrapper's Maven 3.10.3 fills the cache and records each artifact under a hashed repository key. The jobs ran the Maven 3.9 of the runner, which does not accept that key and downloaded everything again. PR #25 had been checked with the wrapper only. Maven 3.9.16 reproduces the rejection locally. Every job in `ci.yml` now runs `./mvnw`, and `workflow_guard.py` rejects any other Maven. In the log of Phase 5, rejected cache entries fell from 1,470 (first run after PR #25) to 0.
- Maven: 242 unit tests, 19 integration tests, Spotless, Checkstyle, SpotBugs with FindSecBugs and the coverage gate pass.
- Four deliberate mistakes in the overlay each failed `tls_config.bats`.
- All 173 Bats tests pass (the Prometheus rule test ran in the pinned image, because `promtool` is not installed on the host), as do shellcheck, actionlint, gitleaks on the changes, the PII, forbidden-file and workflow guards and the Compose budget of both stacks (7,936 and 8,128 MiB).

**Verification on GitHub runners** ([run 49868887902](https://github.com/utkarshmankad/cdc-lab/actions/runs/49868887902)): `nightly-tls-smoke` passed all 87 checks, with all eight tables 7.9 s after the insert and 4,382 MiB in use.

**PR:** [PR #26](https://github.com/utkarshmankad/cdc-lab/pull/26).

## 2026-12-18 — M17 release verification and `v1.0.0` preparation

Run the README quickstart from a clean clone, fix what it showed, prove the seven acceptance criteria and write the release notes. The tag itself is the owner's action after the merge.

| File | Change and reason |
|---|---|
| `docker-compose.yml`, `scripts/ci/tests/lakehouse_config.bats` | Give `minio-bootstrap` 160 MiB instead of 128 MiB (see the RCA below), and fail the build if the limit falls below 160 MiB again. |
| `modules/traffic-generator/src/test/java/com/cdclab/traffic/SourceDatabase.java`, `modules/control-plane-api/src/test/java/com/cdclab/controlplane/ControlPlaneContractIT.java` | Wait until PostgreSQL has restarted after its init scripts, instead of only until its port opens (see the RCA below). |
| `README.md` | Correct the quickstart from the clean run: `./mvnw` and Java 21 instead of a system Maven, the real repository URL, a clone below the home folder that Colima shares, `up -d --wait`, a data-flow check for Step 5 in two blocks, no MinIO Console (MinIO publishes no host port) and no host DuckDB, the order of the smoke and TLS sections, why the smoke test answers 409 after a manual registration, and when a nightly failure opens an issue. Add the new documents to the index. |
| `api.md` | §3.2: the list shows the stored status; the detail request reads Kafka Connect and updates it. |
| `specs.md`, `architecture.md`, `debugging.md`, `docs/m04-iceberg-lakehouse.md` | Update the memory figures for the new bootstrap limit; add `minio-bootstrap` to the sizing table and the decision to the architecture change log. |
| `docs/acceptance-v1.0.0.md` | New. The seven acceptance criteria with the runs, tests and measurements that prove them, and the steps before the tag. |
| `docs/release-notes-v1.0.0.md` | New. What `v1.0.0` contains, its requirements, upgrade notes and known limits. |
| `plan.md`, `CHANGELOG.md` | Mark M17 done and make the tag an owner step after the merge (the PR gate requires every box of a done milestone to be ticked, and the tag cannot exist before the merge); this inventory. |

**Tentative RCA — `minio-bootstrap`** (High confidence). On a new Colima VM, `docker compose up -d` stopped with `service "minio-bootstrap" didn't complete successfully: exit 137`; `docker inspect` showed `OOMKilled=true`, and the log ended with `Killed mc admin policy attach`. Every service after it stayed in `created`. With a 1 GiB limit and a cold page cache the container peaked at 111–112 MiB: 73 MiB of process memory plus 35 MiB of page cache for the `mc` binary, which is charged to the container. With a warm cache the peak was 76 MiB, which explains why the failure was intermittent (two undiagnosed exits on 2026-12-15). `GOMAXPROCS=2` made no difference, and `GOGC=25` with `GOMEMLIMIT=48MiB` saved 8 MiB, so the memory is live data rather than garbage. At 160 MiB the stack started cleanly from empty volumes twice.

**Tentative RCA — flaky `SchemaEvolveIT`** (High confidence). The first PR run failed in Phase 7 with `PSQL FATAL: the database system is starting up` in `SchemaEvolveIT.waitsForWritersWithoutBlockingThem`, while the manual run on the same commit passed. The PostgreSQL image runs the init scripts on a temporary server and then starts the final one; the test helper waited only for the port, so a connection could arrive while the final server was still starting. The helpers now wait for the second "ready to accept connections" message, as `StorageTier` in the sink tests already did. `ControlPlaneContractIT` had the same wait and was changed too.

**Verification on Colima** (new VM, 6 CPUs, 12 GiB):
- The README quickstart from a clean clone of `main`: Step 2 built in 79 s; Step 3 failed as described above; with the new limit, steps 3–5 passed, Kafka UI answered, and `connector-outage.sh` passed on the same stack (alerts after 82, 232 and 367 s, all resolved 318 s after the resume, 23,694 offsets in Bronze, Silver equal to the source, at most 4,949 MiB). Grafana showed all three alerts firing and resolving in **Active Firing & Pending Alerts**.
- A clean clone of this branch: steps 2–5 ran as written, the code blocks taken from the README file itself; 22 healthy services, `minio-bootstrap` exited 0, 3,659 MiB in use. This run showed that the first Silver row after a registration can take longer than 30 s, so Step 5 waits a minute and splits the insert from the count.
- Maven: 242 unit tests and, with `-Pintegration`, all 19 integration tests pass, including `SchemaEvolveIT` and `ControlPlaneContractIT` with the new wait; Spotless, Checkstyle and SpotBugs with FindSecBugs find nothing. The old wait failed only intermittently, so a passing run does not by itself prove the fix; the cause is shown by the error message and the image's restart.
- All 174 Bats tests pass, the Prometheus rule test in the pinned image; the Compose budget (7,968 and 8,160 MiB), the PII and forbidden-file guards and gitleaks on the staged changes pass. The new limit test fails at 128 MiB.

**Verification on GitHub runners** ([run 50246360508](https://github.com/utkarshmankad/cdc-lab/actions/runs/50246360508), started manually with three experiment rounds on `b800bd7`): all 16 phases passed. Phase 14 verified all eight tables 7.70 s after the insert; Phase 15 measured a baseline p95 freshness of 4.465 s and an API p95 of 31 ms, with all 36,853 rows equal; the five experiments passed three times in a row; the TLS smoke test passed all 87 checks.

**PR:** [PR #27](https://github.com/utkarshmankad/cdc-lab/pull/27).
