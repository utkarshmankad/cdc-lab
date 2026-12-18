# Implementation Plan: `cdc-lab`

The milestone backlog for `cdc-lab`, from an empty repository to a tagged `v1.0.0` that meets every acceptance criterion in [specs.md §6](specs.md).

## How this plan is used

- **One milestone = one branch = one PR** ([AGENTS.md §2](AGENTS.md), [branching.md](branching.md)). The branch is `feat/mNN-<slug>` and the PR title is `feat(mNN): <summary>`.
- **Sub-milestones** (`Mnn.1`, `Mnn.2`, …) are the slices inside that one PR. Each is normally one commit. Every sub-milestone must be finished; none may be left as a stub or `TODO`.
- **Pick order:** take the lowest-numbered `PENDING` milestone whose dependencies are all `DONE`.
- **Status values:** `PENDING` → `IN_PROGRESS` → `DONE (PR #<n>)`. A `feat/mNN-*` PR may edit only its own `### Mnn` section ([branching.md §4.1](branching.md)).
- **Checklists:** every sub-milestone and every **Done when** item is a checkbox. Tick each one (`- [x]`) in the milestone PR as it is delivered and verified. Phase 2 rejects a milestone PR that sets `Status: DONE` while any box in its section is still `- [ ]`, or that lacks its `PR #<n>`.
- **Progress at a glance:** run `grep -E '^### M[0-9]{2}|Status:' plan.md` for every milestone's status, or `grep -c -- '- \[ \]' plan.md` for the number of open items. Nothing outside a milestone's own section records progress, so no PR ever has to edit another milestone's lines.
- **CI activation:** the CI phases switch on as their subject appears in the repository ([.github/ci-cd-rules.md §3.2](.github/ci-cd-rules.md)). Each milestone below lists the phases it switches on. After that, every later PR must keep those phases green.
- **Changing the plan:** a change to scope, order or dependencies goes in its own `docs/plan-<slug>` PR, never inside a milestone PR.

## Overview

| Stage | Milestones | Outcome |
|---|---|---|
| 1. Foundation | M00, M01 | Repository, 16-phase CI, Maven build and shared observability library |
| 2. Streaming platform | M02, M03 | HA ZooKeeper/Kafka/Connect, Schema Registry, Postgres source, Debezium producing Avro |
| 3. Lakehouse sink | M04, M05, M06 | MinIO + Iceberg REST, `cdc-sink` Bronze and LSN-guarded Silver |
| 4. Control plane | M07, M08, M09 | OAuth2-secured Control-Plane API with idempotency, pagination, lifecycle, schemas, DLQ, webhook |
| 5. Observability | M10 | Prometheus, exporters, 3 alert rules, Alertmanager webhook, Grafana dashboards |
| 6. End-to-end verification | M11, M12 | Smoke test (Phase 14), traffic generator and flash-sale performance test (Phase 15) |
| 7. Failure experiments | M13, M14, M15 | All 5 controlled experiments automated and run nightly |
| 8. Hardening and release | M16, M17 | Local `tls` profile, documentation pass, `v1.0.0` |

```text
M00 → M01 → M02 → M03 ─┬─→ M04 → M05 → M06 ─┐
                       └─→ M07 → M08 → M09 ─┴─→ M10 → M11 → M12 → M13 → M14 → M15 → M16 → M17
```

M04 and M07 depend only on M03, so they may proceed in parallel. M10 needs both M06 and M09.

### CI phase activation

| Phase(s) | Switched on by | Capability marker |
|---|---|---|
| 1–4, 10, 11, 16 | M00 | none (Maven, Compose and infra steps inside Phases 3/4/10/11 activate when their files appear) |
| 5, 6, 7, 9, 13 | M01 | `pom.xml` |
| 12 | M03 | first `infra/*/Dockerfile` (Kafka Connect + Debezium image) |
| 8 | M07 | `contracts/openapi.yaml` |
| 14 | M11 | `docker-compose.yml` + `scripts/ci/smoke.sh` |
| 15 | M12 | `docker-compose.yml` + `scripts/experiments/perf-flash-sale.sh` |
| Nightly experiments | M13–M15 | each `scripts/experiments/<name>.sh`, as each lands |

---

## Stage 1 — Foundation

### M00 — Repository and CI bootstrap
- **Status:** DONE (PR #1)
- **Depends on:** —
- **Branch:** `feat/m00-ci-bootstrap`
- **Sub-milestones:**
  - [x] M00.1 — `.gitignore`, `.env.example` (synthetic values only), `.gitleaks.toml` with documented allowlist entries.
  - [x] M00.2 — `.github/workflows/ci.yml`:
    - 16 jobs named exactly as in [ci-cd-rules §4.3](.github/ci-cd-rules.md), plus the schedule-only `nightly-experiments` job.
    - Actions pinned by SHA; tools pinned by checksum.
    - Workflow-level `contents: read`.
  - [x] M00.3 — Phase 1 `detect-state.sh`: change classes, capability markers, and the one-way marker check.
  - [x] M00.4 — Phase 2 `pr-hygiene.sh`: Conventional Commit title, branch name, `## Verification` section, and the `plan.md` section and `DONE` / `PR #` rules.
  - [x] M00.5 — Phase 3 guards:
    - Secrets: gitleaks.
    - `pii-guard.sh`, `forbidden-files.sh`.
    - actionlint and `workflow-guard.sh`.
    - `compose-budget.sh`.
    - `redact-logs.sh`, used for artifact log redaction.
  - [x] M00.6 — Phase 16 `ci-gate.sh`. On PRs it runs the base branch's copy of the gate.
  - [x] M00.7 — `bats` suites for every script above, run in Phase 4.
  - [x] M00.8 — This `plan.md`.
- **Verification:**
  - [x] `bats scripts/ci/tests/`: 59/59 pass.
  - [x] shellcheck (all `*.sh` and `*.bats`): clean.
  - [x] actionlint: clean.
  - [x] `workflow-guard.sh`: pass.
  - [x] `pii-guard.sh`, `forbidden-files.sh`: pass.
  - [x] gitleaks (working tree and full history): no leaks.
  - [x] Simulated Phase 1 for this PR: Phases 1–4, 10, 11 and 16 run. All others are not-applicable with marker reasons, which the gate accepts.
- **Owner-only steps:**
  - [x] Create the public GitHub repository and push.
  - [x] Choose and add `LICENSE`.
  - [x] After the first green run, create the `main` rulesets: `Phase 16 / CI gate` from GitHub Actions, Code Owner review, squash-only merges, linear history ([.github/ci-cd-rules.md §5.5](.github/ci-cd-rules.md)).

### M01 — Maven multi-module skeleton and `common-observability`
- **Status:** DONE
- **Depends on:** M00
- **Branch:** `feat/m01-maven-common-observability`
- **Sub-milestones:**
  - [x] M01.1 — Parent `pom.xml` and Maven wrapper:
    - Java 21 with `-Werror`.
    - Dependency BOMs, with versions pinned to the latest supported releases at M01, including an OSS-supported Spring Boot 4.x GA release. Record exact versions and compatibility evidence (architecture.md §8). Align JSON serialization and JUnit Jupiter with the selected BOM.
    - Spotless (google-java-format) and Checkstyle.
    - SpotBugs threshold `Medium` with every FindSecBugs `SECURITY` pattern.
    - JaCoCo `<minimum>0.80</minimum>` for line and branch.
    - Profiles `integration` (Failsafe + `jacoco-it.exec`), `contracts` and `coverage-gate` (`jacoco:merge` + `jacoco:check`), matching the `ci.yml` header contract.
  - [x] M01.2 — `modules/common-observability` (core):
    - `ErrorResponse` record `{errorCode, message, logs, logsDump}`.
    - `CorrelationId`.
    - `LogSanitizer`, which redacts Bearer tokens, JWTs, passwords, secrets, tokens and JDBC credentials.
    - Bounded (≤ 50) `RequestLogBuffer`.
  - [x] M01.3 — Logback ring-buffer MDC appender, plus Micrometer common tags.
  - [x] M01.4 — Unit tests: `LogSanitizerTest`, `RequestLogBufferTest`, `ErrorResponseSerializationTest` ([testing.md §2](testing.md)).
  - [x] M01.5 — Integration test `RingBufferAppenderIT`: real Logback context, correlation isolation across threads, sanitized dump. It produces the first `jacoco-it.exec`, which Phase 7 requires.
  - [x] M01.6 — `.github/dependabot.yml` for Maven and GitHub Actions. Every update arrives as a normal PR through the gate.
- **PR:** [PR #6](https://github.com/utkarshmankad/cdc-lab/pull/6).
- **Verified baseline:** Java 21; Maven 3.10.3; Boot BOM 4.2.0 (Jackson 3.1.8, JUnit Jupiter 6.1.3, Logback 1.6.6, Micrometer 1.18.0); Iceberg BOM 1.12.0. Follow-on runtime baseline: Debezium 3.7.1.Final, Confluent Platform 7.9.11, DuckDB 2.0.1 with signed Iceberg extension f979b5b28a; compatibility evidence and remaining runtime verification in architecture.md §8.
- **Verification:** Clean Java 21 wrapper build: 28 unit tests and 1 real Logback integration test pass. Merged coverage: 100% line (121/121), 100% branch (42/42). Spotless, Checkstyle, SpotBugs Low/FindSecBugs, dependency scan with approved exact Logback EPL-2.0 selection, 63 CI-script tests, actionlint, workflow/secret/PII/forbidden-file/whitespace guards pass. Remote Phase 16 must pass before owner review and merge.
- **Switches on CI:** Phases 5, 6, 7, 9, 13. Maven Spotless and Checkstyle steps in Phase 4. `java-kotlin` in Phase 10. Maven SCA in Phase 11.
- **Done when:**
  - [x] `mvn -B verify -Pintegration` and `mvn -Pcoverage-gate jacoco:merge jacoco:check` pass locally.
  - [x] Coverage is ≥ 80% line and branch.
  - [x] SpotBugs is clean.

---

## Stage 2 — Streaming platform

### M02 — HA Kafka layer in Docker Compose
- **Status:** DONE (PR #7)
- **Depends on:** M01
- **Branch:** `feat/m02-kafka-ha`
- **Sub-milestones:**
  - [x] M02.1 — `docker-compose.yml` with network `cdc-net`:
    - `zookeeper-1..3`, latest supported Confluent Platform 7.x.
    - `kafka-1..3`: RF 3, `min.insync.replicas` 2, unclean leader election off. Offsets and transaction topics RF 3 / ISR 2.
    - `schema-registry`.
    - Every image pinned by digest. `mem_limit` and JVM flags exactly as in [architecture.md §7](architecture.md).
  - [x] M02.2 — Healthchecks for every service, so `docker compose up -d --wait` is deterministic.
  - [x] M02.3 — `scripts/ci/lib/stack_health.py` plus `stack-health.sh` (reusable by M11's smoke test):
    - quorum has 3 members;
    - 3 brokers registered;
    - topic `__consumer_offsets` has ISR 3;
    - Schema Registry `/subjects` returns 200.
    - With `bats` tests against recorded fixtures.
  - [x] M02.4 — `.env.example` additions, synthetic values only.
- **PR:** [PR #7](https://github.com/utkarshmankad/cdc-lab/pull/7).
- **Verified baseline:** Confluent Platform 7.9.11 (cp-zookeeper, cp-kafka, cp-schema-registry), digest-pinned; configured total 2,432 MiB. Owner decision (2026-12-12): Phase 3 requires Connect ×3 once `infra/kafka-connect/Dockerfile` exists or any `connect-N` service is declared; that Dockerfile is a one-way Phase 1 marker ([docs/m02-kafka-ha.md](docs/m02-kafka-ha.md)).
- **Verification:** On Colima, `docker compose up -d --wait` brings all 7 services healthy in about 16 s with no OOM. `stack-health.sh` passes. Killing each of `kafka-1`, `kafka-2` and `kafka-3` in turn keeps the `acks=all` round trip lossless (200/200 each time), and the stack is healthy again after restart. The quorum check fails as expected when one ZooKeeper node is down. 81/81 CI-script Bats tests, shellcheck, actionlint, the compose budget, `compose config`, the PII/forbidden-file/workflow guards and gitleaks pass. Maven (JDK 21) verify, SpotBugs and the coverage gate pass; Java is unchanged. Remote Phase 16 must pass before owner review.
- **Switches on CI:**
  - Phase 3 `compose-budget.sh` for real: budget, 3×3 topology, Kafka safety settings, JVM flags.
  - Phase 4 `docker compose config`.
- **Done when:**
  - [x] `docker compose up -d --wait` is healthy on Colima.
  - [x] `stack-health.sh` passes.
  - [x] Killing any one broker keeps a produce/consume round trip working with `acks=all`. Recorded in the PR's Verification section.

### M03 — Source Postgres, Kafka Connect ×3 and Debezium
- **Status:** DONE (PR #8)
- **Depends on:** M02
- **Branch:** `feat/m03-source-connect-debezium`
- **Sub-milestones:**
  - [x] M03.1 — `postgres-source` (PostgreSQL 16):
    - `wal_level=logical`, `max_slot_wal_keep_size=-1`.
    - `infra/postgres-source/` init SQL:
      - retail tables `products`, `orders`, `order_items`, `price_changes`;
      - `debezium_signal`, `cdc_heartbeat`, `wal_ballast` (outside the publication);
      - publication;
      - least-privilege roles per [security.md](security.md).
  - [x] M03.2 — `infra/kafka-connect/Dockerfile`:
    - Confluent Connect base pinned by digest.
    - Debezium PostgreSQL plugin and Avro converter, checksum-verified.
    - Non-root user.
  - [x] M03.3 — `connect-1..3`: distributed mode, internal topics RF 3 / ISR 2, `EnvVarConfigProvider`, password supplied as `${env:CDC_SOURCE_DB_PASSWORD}`.
  - [x] M03.4 — `infra/kafka-connect/retail-pg-source.json`, a reference connector config matching [architecture.md](architecture.md):
    - `topic.prefix=cdc`;
    - signal collection;
    - heartbeat;
    - `tombstones.on.delete=false`;
    - `publication.autocreate.mode=disabled`.
  - [x] M03.5 — `stack-health.sh` extended with three checks:
    - 3 Connect workers in the group;
    - plugin present;
    - source database reachable with logical replication.
- **PR:** [PR #8](https://github.com/utkarshmankad/cdc-lab/pull/8).
- **Verified baseline:** `postgres:16-alpine` 16.16 and `cp-kafka-connect` 7.9.11, both digest-pinned. Debezium PostgreSQL 3.7.1.Final, SHA-256-verified. The Avro converter 7.9.11 jar is SHA-256-pinned. The configured total is 4,352 MiB. Failover tuning: `scheduled.rebalance.max.delay.ms=10000` and `offset.flush.interval.ms=10000`. The image is hardened to 0 fixable HIGH/CRITICAL findings with no ignores ([docs/m03-source-connect.md](docs/m03-source-connect.md)).
- **Verification:** On Colima, all 11 services are healthy in about 30 s and `stack-health.sh` passes all 7 checks. The connector is registered by hand. One insert per retail table, plus the heartbeat, arrives as Avro on `cdc.public.*` with key and value subjects. After `docker kill connect-1`, the task runs on a surviving worker 13–22 s later (three runs) from its stored offset, and post-failover changes arrive with no loss or duplicates. Each recorded fault fails only its own checks. Locally the image runs as non-root and trivy finds 0 fixable HIGH/CRITICAL. 100/100 CI-script Bats tests, shellcheck, actionlint, the guards, gitleaks, the compose budget and `compose config` pass. Maven verify, SpotBugs and the coverage gate pass; Java is unchanged. Remote Phase 16 must pass before owner review.
- **Switches on CI:** Phase 12. The Connect image is built, checked as non-root and digest-pinned, then trivy-scanned.
- **Done when:**
  - [x] With the connector registered by hand, inserts into all 4 retail tables and the heartbeat appear as Avro on `cdc.public.*` with registered subjects, and `docker kill connect-1` reassigns the task to a surviving worker.

---

## Stage 3 — Lakehouse sink

### M04 — MinIO, Iceberg REST catalog and lakehouse tables
- **Status:** DONE (PR #9)
- **Depends on:** M03
- **Branch:** `feat/m04-iceberg-lakehouse`
- **Sub-milestones:**
  - [x] M04.1 — `minio` (pinned by digest) with bucket bootstrap. `postgres-control-plane` (PostgreSQL 16), with a separate database for the Iceberg JDBC catalog using role `iceberg_rest_catalog`.
  - [x] M04.2 — `iceberg-rest` catalog backed by that JDBC catalog and MinIO S3 FileIO.
  - [x] M04.3 — `modules/cdc-sink` (module only). `LakehouseBootstrap` idempotently creates:
    - the `retail_bronze.*` and `retail_silver.*` Iceberg v2 tables, including `cdc_heartbeat`, per [database.md §3](database.md);
    - partition specs;
    - field IDs.
  - [x] M04.4 — Unit tests for the schema and partition definitions. A Testcontainers `LakehouseBootstrapIT` (MinIO + iceberg-rest) checks the bootstrap is idempotent when run twice.
- **PR:** [PR #9](https://github.com/utkarshmankad/cdc-lab/pull/9).
- **Verified baseline:** Iceberg 1.12.0 (REST server image and sink), `postgres:16-alpine` 16.16, and Chainguard `minio` and `minio-client`, all pinned by digest. The configured total is 5,248 MiB. Owner decisions (2026-12-12): the catalog Postgres role is `iceberg_catalog_user`, as security.md §4 says, and this section's `iceberg_rest_catalog` wording was a typo; Chainguard MinIO replaces the archived upstream images; the REST image is our own Iceberg 1.12.0 build; one time-boxed trivy suppression for the Guava that Iceberg bundles; two scoped license exceptions ([docs/m04-iceberg-lakehouse.md](docs/m04-iceberg-lakehouse.md)).
- **Verification:**
  - **Compose:** from empty volumes, all 15 services are up in about 30 s and `stack-health.sh` passes. The bootstrap creates 10 tables, then verifies all 10 on a second run. DuckDB 2.0.1 `iceberg_scan`, run as `iceberg_readonly`, reads all 10 empty tables.
  - **Tests:** `LakehouseBootstrapIT` (Testcontainers) and 25 unit tests pass. `cdc-sink` coverage is 97% lines and 93% branches. SpotBugs finds 0.
  - **Images:** both are non-root, and trivy reports 0 findings with the approved suppression.
  - **CI scripts:** 106/106 Bats tests pass. The Phase 11 scan and license policy pass locally.
  - **Not yet done:** remote Phase 16 must pass before owner review.
- **Switches on CI:** none new. Phase 11 also resolves `infra/*/pom.xml` before scanning.
- **Done when:**
  - [x] The bootstrap creates every table on the Compose stack, and a DuckDB `iceberg_scan` reads the empty tables.

### M05 — `cdc-sink` Bronze path, DLQ and offset discipline
- **Status:** DONE (PR #11)
- **Depends on:** M04
- **Branch:** `feat/m05-sink-bronze-dlq`
- **Sub-milestones:**
  - [x] M05.1 — Kafka Avro consumer:
    - manual `commitSync` only after the Iceberg commit;
    - micro-batch loop;
    - graceful shutdown.
  - [x] M05.2 — Bronze append of the raw envelope:
    - `before_json`, `after_json`, `source_op`, `source_lsn`, `source_ts_ms`, `is_snapshot`;
    - Kafka coordinates and `ingest_ts`.
  - [x] M05.3 — Tombstones are skipped and counted (`cdc_sink_tombstones_skipped_total`) and never sent to the DLQ. `DlqRouter` sends poison pills to `cdc.dlq` with sanitized error metadata and a correlation ID, then advances the offset.
  - [x] M05.4 — Micrometer metrics and Prometheus endpoint. `modules/cdc-sink/Dockerfile`: digest-pinned base, non-root, JVM flags.
  - [x] M05.5 — Unit tests: `DlqRouterTest`, `TombstoneHandlingTest`. IT (Kafka + Schema Registry + MinIO + iceberg-rest): Bronze append, a poison pill isolated while later records still succeed, and a tombstone producing no DLQ record.
  - [x] M05.6 — Add `cdc-sink` to `docker-compose.yml` (512 MiB).
- **PR:** [PR #11](https://github.com/utkarshmankad/cdc-lab/pull/11).
- **Verification:**
  - **Tests:** 97 unit tests and `SinkBronzeIT` (Kafka, Schema Registry, MinIO, iceberg-rest) pass. `cdc-sink` coverage is 95% lines and 91% branches. SpotBugs finds 0.
  - **Live:** a Debezium stream landed in Bronze, checked with DuckDB 2.0.1. One poison pill reached `cdc.dlq` and a tombstone did not. A catalog outage drained without loss. After an offset replay, row counts doubled and distinct `event_id` counts did not change.
  - **Image:** non-root; trivy reports 0 fixable HIGH/CRITICAL findings.
  - **Record:** [docs/m05-sink-bronze-dlq.md](docs/m05-sink-bronze-dlq.md). Remote Phase 16 must pass before owner review.
- **Switches on CI:** none new.
- **Done when:**
  - [x] A live Debezium stream lands in Bronze; an offset replay only appends duplicates to Bronze; coverage ≥ 80%.

### M06 — `cdc-sink` Silver path with LSN guard
- **Status:** DONE (PR #13)
- **Depends on:** M05
- **Branch:** `feat/m06-sink-silver-lsn-guard`
- **Sub-milestones:**
  - [x] M06.1 — `BatchCoalescer`: keeps the last event per primary key within a micro-batch, in order.
  - [x] M06.2 — `SilverLsnGuard` (D16, as amended by the owner in this milestone):
    - apply only when `incoming.source_lsn > existing.source_lsn`; between a live event and a snapshot read, compare `source_commit_lsn`;
    - `op='r'` never overwrites live `c`/`u`/`d`;
    - soft delete sets `is_deleted`, `deleted_at` and `source_lsn`.
  - [x] M06.3 — Iceberg v2 merge-on-read upsert/delete writer for `products`, `orders`, `order_items`, `price_changes`. No cross-table foreign keys.
  - [x] M06.4 — `cdc_heartbeat` Silver plus `HeartbeatStalenessGauge`, updated only after the Silver commit. Upsert/skip/soft-delete counters and Iceberg commit-latency metrics.
  - [x] M06.5 — Unit tests: `SilverLsnGuardTest`, `BatchCoalescerTest`, `HeartbeatStalenessGaugeTest`. IT:
    - duplicate replay leaves Silver unchanged;
    - a stale `op='r'` never overwrites a newer write;
    - `order_items` arriving before `orders` succeeds;
    - a DuckDB query checks exact row counts and values.
- **PR:** [PR #13](https://github.com/utkarshmankad/cdc-lab/pull/13).
- **Verification:**
  - **Tests:** 156 unit tests, `SinkSilverIT`, `SinkBronzeIT` and `LakehouseBootstrapIT` pass. Unit tests alone cover 92% of lines and branches. SpotBugs finds 0.
  - **Live:** after 90 s of load with three concurrent incremental snapshots, Silver equalled Postgres, checked with DuckDB 2.0.1. No DLQ record and no duplicate key. A full offset replay added no Silver snapshot.
  - **Owner decision:** D16 is amended; live events and snapshot reads are ordered by commit LSN.
  - **Record:** [docs/m06-sink-silver.md](docs/m06-sink-silver.md). Remote Phase 16 must pass before owner review.
- **Switches on CI:** none new.
- **Done when:**
  - [x] Source edits in Postgres are reflected in Silver with correct soft deletes; a replay is a no-op; coverage ≥ 80%.

---

## Stage 4 — Control plane

### M07 — Control-Plane API foundation
- **Status:** DONE
- **Depends on:** M03
- **Branch:** `feat/m07-control-plane-foundation`
- **Sub-milestones:**
  - [x] M07.1 — `modules/control-plane-api` (Spring Boot 4, Java 21), with Flyway against `postgres-control-plane` and the baseline schema from [database.md](database.md).
  - [x] M07.2 — `oauth2-server` (mock-oauth2-server, fixed issuer). Resource-server chain: RS256 + JWKS, scopes `cdc:read`, `cdc:write`, `cdc:admin`. Public paths per [specs.md §5.2](specs.md).
  - [x] M07.3 — Shared error handling using the `common-observability` envelope, so every 4xx and 5xx returns `{errorCode, message, logs, logsDump}`. Error catalogue from [api.md §4](api.md).
  - [x] M07.4 — `IdempotencyService`:
    - keyed by `(client_id, key)`, SHA-256 request hash;
    - a replay returns the stored response;
    - a different payload or an in-flight request returns 409; a missing key returns 400;
    - records kept 24 h.
  - [x] M07.5 — `CursorCodec`: opaque, tamper-evident cursor, rejected with 400 when altered. Shared pagination model.
  - [x] M07.6 — First resource, read-only `GET /api/v1/sources` (empty page). `contracts/openapi.yaml` committed. `scripts/ci/openapi-parity.sh` diffs the generated spec against the contract, and the contract's `errorCode` set against api.md.
  - [x] M07.7 — Tests:
    - Unit: `IdempotencyServiceTest`, `CursorCodecTest`, `ScopeAuthorizationTest`.
    - IT (Postgres 16 + mock-oauth2-server): 401/403 handling, error envelope, idempotency replay and 409.
  - [x] M07.8 — Dockerfile, Compose services `control-plane-api` (384 MiB) and `oauth2-server` (192 MiB).
- **Switches on CI:** Phase 8 (`contracts/openapi.yaml`).
- **Done when:**
  - [x] A token from `oauth2-server` with `Host: oauth2-server:8085` authenticates against the API on the Compose stack, and Phase 8 parity passes.
- **PR:** [PR #10](https://github.com/utkarshmankad/cdc-lab/pull/10)
- **Verification:** Maven integration and contracts passed, including Flyway, PostgreSQL 16, live JWKS, authorization, idempotency and pagination. Merged API coverage reached 92.0% lines and 86.4% branches. Compose token smoke, OpenAPI parity with all 22 error codes, image and dependency scans, 106 Bats checks and nine policy tests passed.

### M08 — Source lifecycle endpoints
- **Status:** DONE
- **Depends on:** M07
- **Branch:** `feat/m08-source-lifecycle`
- **Sub-milestones:**
  - [x] M08.1 — `ConnectorConfigBuilder`, which derives the [api.md](api.md) connector config with the password only as a `${env:…}` placeholder. `SourceValidation`: SSRF host/port allowlist.
  - [x] M08.2 — Kafka Connect client with failover across `connect-1..3`.
  - [x] M08.3 — `POST /sources` (returns 201 `UNASSIGNED`), `GET /sources/{id}`, `pause`, `resume`. State-transition rules with `INVALID_STATE_TRANSITION`.
  - [x] M08.4 — `DELETE /sources/{id}` (`cdc:admin`): removes the connector, drops the replication slot through `cp_slot_admin`, and leaves the name re-registrable via partial unique indexes.
  - [x] M08.5 — Audit trail rows for every mutation.
  - [x] M08.6 — Tests:
    - Unit: `ConnectorConfigBuilderTest`, `SourceValidationTest`.
    - IT (WireMock for 3 Connect URLs): register, list across more than one page, pause, resume, delete, re-register.
    - Contract updated.
- **Done when:**
  - [x] A source registered through the API streams end to end on the Compose stack; the M03 hand-registration path is retired.
- **PR:** [PR #12](https://github.com/utkarshmankad/cdc-lab/pull/12)
- **Verification:** Full integration build, static analysis, contracts and all 22 error codes passed. Merged API coverage was 507/554 lines and 194/233 branches. All 110 Bats tests, repository guards, dependency policy and API image scan passed. Compose registration, live Avro and Bronze readback, pause, resume, deletion, slot release and reuse with a fresh Bronze insert passed.

### M09 — Snapshots, schemas, DLQ and alert webhook
- **Status:** DONE
- **Depends on:** M08
- **Branch:** `feat/m09-snapshots-schemas-dlq-webhook`
- **Sub-milestones:**
  - [x] M09.1 — `POST /sources/{id}/snapshots`: inserts a row into `debezium_signal`; the snapshot request is tracked.
  - [x] M09.2 — Schemas:
    - `GET` and `PUT` subject compatibility mode (`NONE` requires `cdc:admin`).
    - `POST /schemas/{subject}/compatibility-check`: returns 422 `SCHEMA_INCOMPATIBLE`; uses the `/versions` endpoint for `*_TRANSITIVE` modes.
  - [x] M09.3 — DLQ indexer (consumer group `control-plane-dlq-indexer`) writes sanitized metadata to `dlq_events`. `GET /api/v1/dlq` is cursor-paginated.
  - [x] M09.4 — `POST /api/v1/alerts/webhook`:
    - its own `SecurityFilterChain`;
    - constant-time `WebhookSecret` comparison;
    - dedup hash stored in `alert_events`.
  - [x] M09.5 — Read endpoints for audit and experiment runs, if listed in [api.md](api.md).
  - [x] M09.6 — Tests:
    - Unit: `AlertWebhookVerifierTest`.
    - Avro compatibility suite across all 7 modes ([testing.md §4.2](testing.md)), run in the `contracts` profile.
    - DLQ indexer IT.
    - Contract complete.
- **Done when:**
  - [x] Every endpoint in [api.md](api.md) is implemented, the contract parity check passes, and the API module's coverage is ≥ 80%.
- **PR:** [PR #14](https://github.com/utkarshmankad/cdc-lab/pull/14)
- **Verification:** Full Maven integration and coverage gates passed with 918/995 API lines and 320/375 branches covered. Nine contract tests exercised all seven registry modes. OpenAPI parity matched all 23 error codes. Dependency policy, API image scan, repository guards and 110 Bats tests passed. Incremental ingestion requires the M06 sink from PR #13.

---

## Stage 5 — Observability

### M10 — Prometheus, alerts, Alertmanager and Grafana
- **Status:** DONE (PR #15)
- **Depends on:** M06, M09
- **Branch:** `feat/m10-observability`
- **Sub-milestones:**
  - [x] M10.1 — Prometheus (15 s scrape and evaluation intervals) with targets:
    - JMX exporter javaagent on ZooKeeper, Kafka and Connect;
    - Micrometer on `cdc-sink` and `control-plane-api`;
    - `postgres-exporter` and `kafka-exporter`.
  - [x] M10.2 — `infra/prometheus/*.rules.yml` with `CdcConnectorDown`, `CdcFreshnessP95Breach` (p95 or heartbeat staleness > 300 s) and `CdcWalRetentionHigh`, per [design.md](design.md). Includes `promtool test rules` unit tests.
  - [x] M10.3 — Alertmanager routes to the API webhook with `http_config.authorization` (`WebhookSecret`, read from `.env`).
  - [x] M10.4 — Grafana: provisioned datasource plus the 3 dashboards from [design.md](design.md), with unique UIDs.
  - [x] M10.5 — Compose memory budget check: the 22 core containers total 7,168 MiB, plus 128 MiB for the one-shot `minio-bootstrap`, and 128 MiB for the `load` profile once M12 lands.
  - [x] M10.6 — Read-only Kafka UI on demand behind the Compose profile `ui` (+512 MiB), requested by the owner during this milestone.
- **PR:** [PR #15](https://github.com/utkarshmankad/cdc-lab/pull/15).
- **Verification:**
  - **Tests:** 204 unit and 16 integration tests, the contract suite and 122 Bats tests pass, including the `promtool` rule tests. Every module is above 80% line and branch coverage. SpotBugs finds 0.
  - **Live:** from empty volumes 22 containers are healthy and all 19 targets are `UP`. One outage fired and resolved all three alerts, and the API stored each once per state.
  - **Spec alignment:** ZooKeeper uses the JMX exporter, because the Confluent image lacks ZooKeeper's Prometheus provider.
  - **Record:** [docs/m10-observability.md](docs/m10-observability.md). Remote Phase 16 must pass before owner review.
- **Switches on CI:** Phase 4 promtool, amtool and Grafana JSON checks.
- **Done when:**
  - [x] All targets are `UP`.
  - [x] Pausing the connector by hand fires and then resolves `CdcConnectorDown`.
  - [x] The webhook stores the alert once.

---

## Stage 6 — End-to-end verification

### M11 — Smoke test (Phase 14)
- **Status:** DONE
- **Depends on:** M10
- **Branch:** `feat/m11-smoke-test`
- **Sub-milestones:**
  - [x] M11.1 — `scripts/ci/smoke.sh`, implementing [testing.md §6](testing.md) steps 1–6, built on `stack-health.sh`.
  - [x] M11.2 — DuckDB verification helper (pinned CLI, checksum-verified) for the Bronze/Silver assertions.
  - [x] M11.3 — `docker stats` memory assertion: total ≤ 8,192 MiB, no OOM kills.
  - [x] M11.4 — `bats` tests for the helper logic. The script also runs locally on Colima.
- **Switches on CI:** Phase 14, plus the scheduled nightly run of the full stack.
- **Done when:**
  - [x] Phase 14 passes in CI on GitHub-hosted runners within its 25-minute timeout.
- **PR:** [PR #19](https://github.com/utkarshmankad/cdc-lab/pull/19)
- **Verification:** Fresh Colima run matched all eight tables in 9.46 s with 19 targets up, 22 healthy services and zero OOM kills. Local Maven, coverage, contract, repository and 129 Bats checks passed. GitHub Phase 14 and Phase 16 must pass before review.

### M12 — Traffic generator and flash-sale performance test (Phase 15)
- **Status:** DONE
- **Depends on:** M11
- **Branch:** `feat/m12-traffic-generator-perf`
- **Sub-milestones:**
  - [x] M12.1 — `modules/traffic-generator`: `RetailWorkloadModel` (deterministic, synthetic non-PII data) and rate control. Compose profile `load` (128 MiB).
  - [x] M12.2 — Flash-sale profile ([testing.md §7.1](testing.md)): baseline at 60 events/s, a 300 events/s burst with 500 new products, then cooldown.
  - [x] M12.3 — `scripts/experiments/perf-flash-sale.sh` asserts every [testing.md §7.2](testing.md) threshold:
    - p95 freshness < 10 s;
    - lag drains below 50 records within 60 s;
    - DuckDB parity with the source;
    - API p95 < 250 ms;
    - 0 DLQ records;
    - 0 OOM kills, memory ≤ 8,192 MiB.
  - [x] M12.4 — `RetailWorkloadModelTest`; coverage ≥ 80%.
- **Switches on CI:** Phase 15.
- **Done when:**
  - [x] Phase 15 passes in CI.
- **PR:** [PR #20](https://github.com/utkarshmankad/cdc-lab/pull/20)
- **Verification:** Colima Phase 15 passed with 45,500 changes, 2.837 s baseline p95, 48 records after 3.37 s of cooldown, 13.956 ms API p95, complete Silver parity, zero DLQ records or OOM kills and 4,937.11 MiB peak sampled memory. Generator coverage was 92.2% lines and 100% branches. Hosted Phase 15 and Phase 16 must pass before review.

---

## Stage 7 — Failure experiments

### M13 — Experiments 1 and 5: connector outage and sink outage
- **Status:** DONE (PR #22)
- **Depends on:** M12
- **Branch:** `feat/m13-experiments-outages`
- **Sub-milestones:**
  - [x] M13.1 — `scripts/experiments/lib/` shared helpers for alert polling (Alertmanager API), lag, freshness, DuckDB parity and result recording (experiment-runs API).
  - [x] M13.2 — `wal-ballast.sh`: churns `wal_ballast` until retained WAL > 1.1 GiB.
  - [x] M13.3 — `connector-outage.sh` ([testing.md §8.1](testing.md)): pause for at least 3 minutes, assert all 3 alerts fire, resume, then check zero data loss and that all alerts resolve.
  - [x] M13.4 — `sink-outage.sh` ([testing.md §8.5](testing.md)): stop `cdc-sink` for 60 s, lag builds, restart, assert zero offset loss and idempotent catch-up.
  - [x] M13.5 — Runbooks in [debugging.md](debugging.md) cross-checked against the observed alerts.
- **Done when:**
  - [x] Both scripts pass three runs in a row locally and in the nightly workflow.
- **PR:** [PR #22](https://github.com/utkarshmankad/cdc-lab/pull/22)
- **Verification:** Each script passed three runs in a row on a fresh Colima VM and three in a row in the nightly job on GitHub runners ([run 49477108587](https://github.com/utkarshmankad/cdc-lab/actions/runs/49477108587), started manually with owner approval). All three alerts fired within 366 s of the pause and resolved within 334 s of the resume. No Kafka offset was missing from Bronze, Silver equalled the source, and the DLQ stayed empty. Runbooks A, C, D and H were corrected.

### M14 — Experiments 2 and 4: worker crash and incremental snapshot
- **Status:** DONE (PR #23)
- **Depends on:** M13
- **Branch:** `feat/m14-experiments-crash-snapshot`
- **Sub-milestones:**
  - [x] M14.1 — `worker-crash.sh`: `docker kill connect-1` under load; the task rebalances within 30 s; no duplicate corruption.
  - [x] M14.2 — Extend `worker-crash.sh` with single-node faults for ZooKeeper and Kafka (acceptance criterion 6).
  - [x] M14.3 — `incremental-snapshot.sh`: trigger the snapshot through the API while overlapping primary keys are updated. Assert that every overlapping key in Silver equals the latest live write (D16; `skipped` may be 0).
- **Done when:**
  - [x] Both scripts pass three runs in a row locally and in the nightly workflow.
- **PR:** [PR #23](https://github.com/utkarshmankad/cdc-lab/pull/23)
- **Verification:** Each script passed three runs in a row on Colima and three in a row in the nightly job on GitHub runners ([run 49695295377](https://github.com/utkarshmankad/cdc-lab/actions/runs/49695295377), started manually). The task moved to another worker within 11–24 s; the loss of the ZooKeeper leader or the Kafka controller was tolerated as well. Silver equalled the source after every run, no Kafka offset was missing from Bronze, and no mandatory alert fired during the crashes. The snapshot script fails against a sink with the LSN guard from before M06. The experiments exposed Connect workers that did not fit their memory limit; their heap is now 256 MiB (owner-approved).

### M15 — Experiment 3: schema evolution across compatibility modes
- **Status:** DONE (PR #24)
- **Depends on:** M14
- **Branch:** `feat/m15-experiment-schema-evolution`
- **Sub-milestones:**
  - [x] M15.1 — `traffic-generator schema-evolve` CLI (role `schema_evolver`):
    - Iceberg `UpdateSchema` expansion;
    - compatibility pre-check through the API;
    - then source `ALTER TABLE`.
  - [x] M15.2 — `schema-evolution.sh`:
    - `products.category` is added and appears in Parquet;
    - a candidate schema is checked against all 7 modes;
    - incompatible candidates are rejected with 422 and never applied to the source.
  - [x] M15.3 — Unit and integration tests for the CLI; coverage ≥ 80%.
- **Done when:**
  - [x] All 5 experiments pass in one nightly run (acceptance criterion 6).
- **PR:** [PR #24](https://github.com/utkarshmankad/cdc-lab/pull/24)
- **Verification:** All 5 experiments passed three rounds in a row in the nightly job on GitHub runners ([run 49743190825](https://github.com/utkarshmankad/cdc-lab/actions/runs/49743190825), started manually), and `schema-evolution.sh` passed three in a row on Colima as well. The new column reached Silver within 6.0 s under load. All 28 combinations of candidate schema and compatibility mode gave the expected verdict: 18 accepted, 10 rejected with 422. Silver equalled the source after every run, no Kafka offset was missing from Bronze, and no mandatory alert fired during the evolution. 235 unit and 19 integration tests and the coverage gate pass.

---

## Stage 8 — Hardening and release

### M16 — Local `tls` profile
- **Status:** DONE (PR #26)
- **Depends on:** M15
- **Branch:** `feat/m16-tls-profile`
- **Sub-milestones:**
  - [x] M16.1 — `scripts/dev/gen-local-pki.sh`: CA and leaf certificates generated at runtime into a gitignored directory; never committed.
  - [x] M16.2 — Compose overlay `docker-compose.tls.yml` (planned as a profile, see [architecture.md §8](architecture.md)):
    - TLS 1.3 on Kafka, ZooKeeper, Schema Registry, Postgres and MinIO;
    - SASL/SCRAM-SHA-512 on Kafka;
    - memory total re-checked against the 8,192 MiB ceiling.
  - [x] M16.3 — Smoke test variant run against the `tls` profile, run nightly.
- **Done when:**
  - [x] The [security.md](security.md) Production Hardening Baseline items that can be shown locally pass the TLS smoke test.
- **PR:** [PR #26](https://github.com/utkarshmankad/cdc-lab/pull/26)
- **Verification:** `smoke-tls.sh` passed on Colima and in the job `nightly-tls-smoke` on a GitHub runner ([run 49868887902](https://github.com/utkarshmankad/cdc-lab/actions/runs/49868887902), started manually), with all 87 checks: the full Phase 14 smoke test on the encrypted stack, TLS 1.3 on every endpoint, and refusal of plain connections, TLS 1.2, wrong or missing certificates, a wrong password and forbidden Kafka access. MinIO cannot refuse TLS 1.2. The Phase 15 load passed every threshold on the TLS stack on Colima. All services in all profiles add up to 8,128 of 8,192 MiB. 242 unit and 19 integration tests and the coverage gate pass.

### M17 — Documentation pass and `v1.0.0`
- **Status:** DONE (PR #27). The tag (M17.4) follows as the owner's action after the merge.
- **Depends on:** M16
- **Branch:** `feat/m17-release-v1`
- **Sub-milestones:**
  - [x] M17.1 — README quickstart run from a clean clone on Colima; every command verified.
  - [x] M17.2 — [specs.md §6](specs.md) acceptance criteria checklist, with links to the CI runs and experiment results that prove each one: [docs/acceptance-v1.0.0.md](docs/acceptance-v1.0.0.md).
  - [x] M17.3 — `CHANGELOG.md` and release notes: [docs/release-notes-v1.0.0.md](docs/release-notes-v1.0.0.md).
  - M17.4 — Tag `v1.0.0`: owner action on the merge commit, after this PR is merged and therefore outside it; blocked while any `ci-nightly-failure` issue is open ([branching.md §5](branching.md)). The steps are in [docs/acceptance-v1.0.0.md](docs/acceptance-v1.0.0.md#before-the-tag). (It was a checkbox until PR #27; the PR gate requires every box of a DONE milestone to be ticked, and the tag cannot exist before the merge.)
- **Done when:**
  - [x] All 7 acceptance criteria are proven; `v1.0.0` is then tagged by the owner (M17.4).
- **PR:** [PR #27](https://github.com/utkarshmankad/cdc-lab/pull/27)
- **Verification:** The README quickstart ran from a clean clone on a new Colima VM: it stopped at Step 3 until `minio-bootstrap`, OOM-killed at 128 MiB on a cold page cache, got 160 MiB; then steps 1–5 passed as written, and the connector-outage experiment passed on the same stack with all three alerts visible in Grafana. The evidence run ([run 50246360508](https://github.com/utkarshmankad/cdc-lab/actions/runs/50246360508), started manually) passed all 16 phases, the TLS smoke test and the five experiments three times in a row. A flaky start-up wait in two integration-test helpers was fixed. All 7 acceptance criteria are proven in [docs/acceptance-v1.0.0.md](docs/acceptance-v1.0.0.md).
