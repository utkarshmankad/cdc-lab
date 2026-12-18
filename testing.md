# Testing Plan & Verification Strategy: `cdc-lab`

## 1. Overview & CI/CD Alignment
This document defines the multi-layered testing strategy for `cdc-lab`, mapped directly to the **16-phase CI/CD gate** and the 5 controlled failure experiments defined in [specs.md](specs.md).

### Mapping to the 16-Phase CI/CD Gate
| CI Phase | Verification Type | Scope & Enforcement |
|---|---|---|
| **Phases 1–3** | State, PR hygiene, Repo guards | Verify clean diff, conventional commits, zero secrets/PII in code or fixtures |
| **Phase 4–5** | Format, Style, Config Lint, Build & Compile | Spotless + Checkstyle + `shellcheck`/`bats` + `promtool`/`amtool`/`docker compose config` + Java 21 compilation across all Maven modules |
| **Phase 6** | **Unit Tests** | Fast, isolated JUnit Jupiter (version aligned with the pinned Spring Boot 4 BOM) / Mockito / AssertJ tests (no Docker) |
| **Phase 7** | **Integration Tests** | Testcontainers (`postgres:16`, Kafka, Schema Registry, MinIO/Iceberg) per module |
| **Phase 8** | **Contract & Schema Check** | Generated OpenAPI vs committed `contracts/openapi.yaml` (and error-catalogue parity with [api.md](api.md)) + Avro compatibility matrix checks |
| **Phases 9–12** | Static analysis, CodeQL, CVEs, Image scan | SpotBugs + FindSecBugs, CodeQL, dependency scan, container build & scan |
| **Phase 13** | **Coverage Gate** | JaCoCo **≥ 80%** minimum line & branch coverage |
| **Phase 14** | **Smoke Test** | Docker Compose stack startup + end-to-end CDC & observability sanity check; nightly also on the TLS stack (§6.1) |
| **Phase 15** | **Performance Test** | Baseline + **5x Flash-Sale Burst** (new products, rapid price changes, order spikes) |
| **Phase 16** | **CI Gate** | Final pass/fail aggregator; blocks merge on any failed required gate |

---

## 2. Unit Testing (`Phase 6`)

Executed via `mvn test`. Must run offline without Docker or external containers.

| Module | Required Unit Test Suites |
|---|---|
| `common-observability` | `LogSanitizerTest` (Bearer tokens, JWTs, passwords, JDBC URLs redacted), `RequestLogBufferTest` (50-entry bound, correlation ID isolation), `ErrorResponseSerializationTest` (`{errorCode, message, logs, logsDump}` contract). |
| `cdc-sink` | `SilverLsnGuardTest` (monotonic `source_lsn` acceptance/skip, duplicate replay idempotency, incremental snapshot `op='r'` NEVER overwriting newer live `c`/`u`/`d`, a transaction open during a snapshot still applied, soft-delete `is_deleted=true` LSN retention), `BatchCoalescerTest` (same-PK ordering within micro-batch), `DlqRouterTest` (corrupt Avro payload isolation + offset advance), `TombstoneHandlingTest` (null-value records skipped and counted, never sent to `cdc.dlq`, offsets still advance), `HeartbeatStalenessGaugeTest` (`cdc_sink_heartbeat_last_source_ts_seconds` updated only after Silver commit). |
| `control-plane-api` | `IdempotencyServiceTest` (SHA-256 request hash match/replay, payload mismatch `409`, in-flight `409`, missing key `400`, same key from two different `client_id`s treated as independent requests), `CursorCodecTest` (encode/decode/tamper rejection `400`), `ScopeAuthorizationTest` (`cdc-reader`, `cdc-operator`, `cdc-admin` RBAC rules), `SourceValidationTest` (SSRF host/port allowlist), `ConnectorConfigBuilderTest` (`topic.prefix=cdc`, `public.debezium_signal` in `table.include.list`, `signal.data.collection`, `tombstones.on.delete=false`, `publication.autocreate.mode=disabled`, DB password only as `${env:...}` placeholder), `AlertWebhookVerifierTest` (valid/missing/wrong `WebhookSecret`, `Bearer` JWT rejected on this path, `groupKey` dedup). |
| `traffic-generator` | `RetailWorkloadModelTest` (deterministic SKU/order/price-change distribution, 5x flash-sale burst multiplier, synthetic non-PII validation), `CandidateSchemaTest` (one optional column in both row images, everything else unchanged), `CompatibilityGateTest` (authorized, idempotent request; every answer but a positive verdict stops the evolution), `SchemaEvolveTest` (Silver expanded once, a column of another type refused). |

---

## 3. Integration Testing (`Phase 7`)

Executed via `mvn verify -Pintegration` using **Testcontainers** so CI PR builds stay fast and isolated without requiring the full 22-container Compose stack:

1. **Control-Plane API Integration (`control-plane-api`):**
   - Containers: `postgres:16-alpine` (Flyway migrations), `mock-oauth2-server` (real RS256 JWKS validation), WireMock (simulating Kafka Connect worker failover across 3 URLs & Schema Registry).
   - Verifies: `POST /sources` -> `GET /sources` (cursor pagination across >1 page) -> `pause` -> `resume` -> `snapshots` (`debezium_signal` insert) -> `DELETE /sources` (`cdc:admin` only; connector removed, replication slot dropped, `name` re-registrable afterwards); `401`/`403` RBAC enforcement (including `403` for `cdc:write` setting compatibility `NONE`); DLQ indexer consumes a `cdc.dlq` record and `GET /api/v1/dlq` pages it; `Idempotency-Key` replay & `409` conflicts; uniform `{errorCode, message, logs, logsDump}` on all `4xx`/`5xx`.
2. **CDC Sink & Apache Iceberg Integration (`cdc-sink`):**
   - Containers: `kafka` + `schema-registry` + `minio` + `iceberg-rest` (with Postgres JDBC catalog).
   - Verifies: Avro event consumption -> `retail_bronze.*` append -> `retail_silver.*` Iceberg v2 merge-on-read; duplicate message replay leaves Silver unchanged; a tombstone after a delete is skipped without a DLQ record; stale `op='r'` snapshot record never overwrites newer live `u`/`d`; cross-topic arrival (`order_items` before `orders`) succeeds with zero FK error; poison pill routes to `cdc.dlq` while valid subsequent records succeed; DuckDB verification query confirms exact Silver row counts & column values.
3. **Traffic Generator (`traffic-generator`):**
   - Containers: `postgres:16-alpine` with the project's roles and tables, and `iceberg-rest` on an in-memory catalog. The API, the token endpoint and Schema Registry are stubs; the contract suite (§4) and the experiment (§8) cover the real ones.
   - Verifies: the paced workload as `traffic_gen_user`; `schema-evolve` leaves the source unchanged after a `422`, alters it after a positive check, is repeatable, waits for open transactions, and works only as `schema_evolver`.

---

## 4. Contract & Schema Verification (`Phase 8`)

1. **OpenAPI Contract Check:** Generates the OpenAPI 3 specification from `control-plane-api` and semantically diffs it against the committed `contracts/openapi.yaml` (all endpoints, pagination schemas, `Idempotency-Key` header requirements, `{errorCode, message, logs, logsDump}` error schemas). The `errorCode` set in `contracts/openapi.yaml` must equal the catalogue in [api.md §4](api.md).
2. **Avro Schema Compatibility Suite:** Automated test suite run through `POST /api/v1/schemas/{subject}/compatibility-check` (which proxies Schema Registry's `POST /compatibility/subjects/{subject}/versions/latest` or `/versions` for `*_TRANSITIVE`) verifying:
   - `BACKWARD` (default): adding optional column with default passes (`200`, `compatible: true`); adding a required column without default fails (`422 SCHEMA_INCOMPATIBLE`).
   - `FORWARD`: adding a field passes because the previous reader ignores it. Removing a field required by that reader without a default fails.
   - `FULL`: only mutually backward+forward changes pass.
   - `NONE`: all valid Avro schemas accepted (setting `NONE` requires `cdc:admin`).
   - `BACKWARD_TRANSITIVE`, `FORWARD_TRANSITIVE`, `FULL_TRANSITIVE`: compatibility checked against *all* prior versions (v1, v2, v3), catching regressions hidden between v1 and v3.

---

## 5. Coverage Gate (`Phase 13`)
- Enforced by JaCoCo Maven plugin (`jacoco:check`).
- Minimum **80%** line coverage and **80%** branch coverage per Maven module (`common-observability`, `cdc-sink`, `control-plane-api`, `traffic-generator`), as required by [AGENTS.md §2.3](AGENTS.md). No module is exempt.
- Excluding tests via `@Disabled` or relaxing assertions is prohibited by [AGENTS.md](AGENTS.md).

---

## 6. Smoke Test (`Phase 14`)
Executed against the Docker Compose stack (full 22-container HA topology both locally on Colima and in CI; reduced-replica smoke profiles are prohibited, see [.github/ci-cd-rules.md §4.2](.github/ci-cd-rules.md)):
1. Wait for healthy status across `zookeeper-1..3`, `kafka-1..3`, `connect-1..3`, `schema-registry`, `postgres-source`, `postgres-control-plane`, `minio`, `iceberg-rest`, `oauth2-server`, `control-plane-api`, `cdc-sink`, `prometheus`, `alertmanager`, `grafana`.
2. Obtain OAuth2 JWTs (`cdc-operator` and `cdc-reader`) from `http://localhost:8085/default/token` with header `Host: oauth2-server:8085`, so the token `iss` equals the issuer the API validates (see [security.md §2.1](security.md)).
3. Register `retail-pg-source` via `POST /api/v1/sources` with `Idempotency-Key`.
4. Insert 1 product, 1 order, 1 order item, and 1 price change into `postgres-source`.
5. Assert within 30s that `cdc-sink` committed rows to `retail_bronze.*` and `retail_silver.*` (verified via DuckDB query on MinIO/Iceberg).
6. Assert Prometheus targets are `UP` and Grafana health + datasource proxy respond `200 OK`.

### 6.1 TLS Smoke Test (nightly)
`scripts/ci/smoke-tls.sh` proves the TLS stack of [security.md §1.1](security.md). It runs every night and on manual runs in the job `nightly-tls-smoke`. It is not a phase and does not gate pull requests; Phase 4 checks the configuration of the overlay on every change (`tls_config.bats`).
1. Create new certificates and run the complete Phase 14 smoke test on the TLS stack.
2. Every encrypted endpoint must offer TLS 1.3 with a certificate that verifies, including the host name, and must refuse TLS 1.2. MinIO cannot refuse TLS 1.2, which the test records.
3. ZooKeeper, Kafka, Schema Registry, Connect, the Iceberg catalog, MinIO and PostgreSQL must refuse unencrypted access.
4. ZooKeeper and the brokers' internal listener must refuse a client without certificate and one with the certificate of an application. Schema Registry and Connect must refuse a client without certificate, and Connect also that of `cdc-sink`. The Iceberg catalog must accept changes from a writer's certificate only.
5. Kafka must refuse a wrong password, a write of `cdc-sink` to a change topic, and a read of `control-plane-api` from one.
6. Every session of a service on both PostgreSQL servers must use TLS 1.3.

Every refusal is checked next to an access that works, so a service that is down cannot pass.

---

## 7. Performance & 5x Flash-Sale Burst Test (`Phase 15`)

Simulates steady-state retail activity followed by a **5x traffic Flash-Sale Burst** with new product launches, rapid continuous price changes, and concurrent order placement.

### 7.1 Execution Profile (5 Minutes Total)
| Phase | Duration | Target Rate | Workload Mix |
|---|---:|---:|---|
| **1. Steady-State Baseline** | 120s | **60 events/sec** | Normal catalog updates (`10%`), orders & order_items (`75%`), routine price updates (`15%`) |
| **2. Flash-Sale 5x Burst** | 120s | **300 events/sec (5x)** | Batch insert of **500 fresh products** at burst start + continuous rapid `price_changes` + `products.price_cents` markdowns (`40%`) + high-concurrency `orders` & `order_items` (`60%`) |
| **3. Cooldown & Drain** | 60s | **30 events/sec** | Verify backlog drain, LSN consistency, and memory stabilization |

**M12 counting rule (approved 2026-12-15).** Each modified retail row counts once. An order with its item and a markdown with its history each count twice. The burst adds 500 launch inserts to the 36,000 paced row changes. The five-minute workload totals 7,200 + 36,000 + 500 + 1,800 = **45,500 changes**. The 128 seed products, deletion probes and connector heartbeats are outside that total.

### 7.2 Mandatory Pass/Fail Thresholds
| Metric / Check | Pass Threshold |
|---|---|
| **Steady-State `p95` End-to-End Freshness** | `< 10 seconds` (well below 300s alert threshold) |
| **Post-Burst Lag Drain Time** | Kafka consumer lag drains to `< 50` records within `60s` of cooldown |
| **Data Consistency (DuckDB vs `postgres-source`)** | 100% row count (Silver rows with `is_deleted = false` vs live source rows) & latest `price_cents` parity in `retail_silver.products`, `orders`, `order_items`, `price_changes`; every source-deleted PK present in Silver with `is_deleted = true` |
| **Control-Plane API `p95` Latency** | `< 250 ms` under concurrent status polling |
| **Unexpected DLQ Errors** | `0` records in `cdc.dlq` |
| **Container Stability & Memory Ceiling** | `0` OOMKills (`OOMKilled=false`); total `docker stats` memory `≤ 8,192 MiB` |

---

## 8. Controlled Failure Experiments Verification Matrix
Automated scripts in `scripts/experiments/` verify all 5 failure experiments from [specs.md](specs.md). Alert assertions assume Prometheus `scrape_interval: 15s` and `evaluation_interval: 15s` (configured in `infra/prometheus/prometheus.yml`), so an alert with `for: 1m` fires ≈ 75–105 s after its condition becomes true.
1. **Connector Outage:** Pause connector for **≥ 3 minutes** under load → assert `CdcConnectorDown` fires (`firing` within 120 s) + WAL retained bytes increase; while paused, run the WAL ballast load (`scripts/experiments/wal-ballast.sh`: churns `public.wal_ballast`, which is outside the publication, until retained WAL > 1.1 GiB) → assert `CdcWalRetentionHigh` fires; heartbeat staleness > 300 s → assert `CdcFreshnessP95Breach` fires → resume → assert zero data loss, slot drains, and all three alerts resolve.
2. **Worker Crash:** `docker kill connect-1` under load → assert `connect-2`/`connect-3` rebalance task within 30s and streaming resumes with zero duplicate corruption.
3. **Schema Evolution:** Run `traffic-generator schema-evolve` (Iceberg `UpdateSchema`) + `ALTER TABLE products ADD COLUMN category VARCHAR(64)` -> assert new rows populate `category` in Parquet; verify a candidate incompatible schema is rejected by `POST /api/v1/schemas/{subject}/compatibility-check` with `422 SCHEMA_INCOMPATIBLE` under `BACKWARD` and `FULL_TRANSITIVE`. Incompatible DDL is **never** applied to `postgres-source` during the experiment: Schema Registry would reject Debezium's registration (`409`) and the connector task would move to `FAILED` (Runbook E).
4. **Incremental Snapshot During Live Streaming:** Trigger `POST /api/v1/sources/{id}/snapshots` while `traffic-generator` rapidly updates overlapping PKs -> assert every overlapping PK in Silver equals the source's final value (DuckDB vs source), no Silver row's `source_commit_lsn` ever decreases, and record `skipped_snapshot_behind_live` (may legitimately be `0`, since Debezium already drops chunk rows modified inside a snapshot window). The skip path itself is proven deterministically by `SilverLsnGuardTest`. Rule: Decision D16 as amended in M06 ([architecture.md §4.2](architecture.md)).
5. **Sink Outage:** Stop `cdc-sink` for 60s under load -> assert Kafka lag accumulates -> restart `cdc-sink` -> assert zero offset loss, full lag drain, and LSN-guarded idempotent catch-up.

**How the outage experiments measure this (M13).**
- **Alerts:** polled from the Alertmanager API. The delay is the start time of the alert minus the time of the pause, both from the clock of the stack. The alert history of the Control-Plane API must also hold a `firing` and a `resolved` event for each of the three alerts.
- **Zero offset loss:** committed offsets never move backwards, and Bronze holds every Kafka offset produced since the start of the experiment. Redelivered copies are allowed and reported.
- **Zero data loss and no duplicates:** after the load has stopped, Silver equals `postgres-source` by key and by the changing columns of all four retail tables, every key occurs once, and three rows deleted during the outage are soft-deleted.
- **Lag:** must grow by at least 1,800 records in the 60 s sink outage, return to its level from before the outage while the load continues, and fall below 50 after the load has stopped.
- **Load:** 60 changes/s. If the source stalls for more than a second (possible on a slow disk while the ballast is written), the generator aborts and the script starts it again, at most three times; `load_restarts` in the recorded summary reports it.
- **Always:** the DLQ stays empty, no container restarts or is OOM-killed, and total memory stays within 8,192 MiB.

**How the crash and snapshot experiments measure this (M14).** Load, zero data loss, no duplicates and the points under "Always" are checked as above.
- **Worker crash:** `connect-1` is killed. If the task ran on another worker, that worker is killed afterwards, because only the loss of the task owner proves a takeover. The time runs from the kill until the API reports the task as `RUNNING` on a surviving worker. It includes the API's own failover to another worker.
- **Single-node faults** (acceptance criterion 6): the script then kills the ZooKeeper leader and, after its return, the broker that is the active controller. Those are the hardest cases of losing one node. Within 30 s the two remaining ZooKeeper nodes must form a quorum, and the two remaining brokers must lead every partition with two replicas in sync.
- **During each fault:** 300 changes produced after the takeover must reach the lakehouse, and the cluster must still be available 45 s after the kill. The node then returns, the cluster must be complete again, and the lag must fall to its level from before the fault.
- **No mandatory alert** may fire during the worker crash experiment: the cluster tolerates each of these faults.
- **Replays:** a task that moves repeats the changes since its last committed offset. `replayed_events` counts them in Bronze. Silver must not change because of them. `skipped_duplicate_lsn` is lower than `replayed_events` when a replayed change is followed by a newer one of the same row in one micro-batch; the sink does not count such a change.
- **Incremental snapshot:** the table is `products`, with 10,000 rows added before the request (about ten chunks of the snapshot). While the snapshot runs, 100 of these rows change ten at a time every 100 ms, 20 are deleted, and the load changes its own products.
- **Transaction across the snapshot:** one transaction updates a row and deletes another before the request, and commits after the snapshot has read both. Its changes have a lower `source_lsn` than the reads but come later in commit order, which is the case Decision D16 was amended for. The script proves this order from Bronze.
- **End of the snapshot:** the API has no completion event ([api.md §3.6](api.md)). The snapshot counts as complete when Bronze holds a read of every added row that nothing else changed.
- **`source_commit_lsn` never decreases:** all rows of Silver `products` are read again and again during the snapshot, and once at the end. No row may disappear or move back between two samples. Silver states between two samples are not seen.
- **Overlap:** at least 20 rows must have both a snapshot read and a live change in Bronze. The stream must not be blocked: at least 5 new orders per second arrive during the snapshot.

**How the schema evolution experiment measures this (M15).** Load, zero data loss, no duplicates and the points under "Always" are checked as above.
- **Start:** a column left by an earlier run is cleared and dropped from the source, so the source, Debezium and the stream evolve in every run. Silver keeps the column, so only the first run on a fresh stack expands it.
- **New column:** `schema-evolve` runs under load. Within 30 s, Silver must hold the value of 20 new rows and of 20 updated older rows, and nothing for 20 older rows that were not updated. Iceberg returns `NULL` for a column that a data file does not have, so every other value comes from Parquet.
- **The right schema was checked:** the schema Debezium registers must equal the latest one plus the optional column. The number of versions grows by one, and only if the column was not registered before.
- **All 7 modes:** four candidates are checked in each mode, with the load running. `NONE` is set as `cdc-admin`. The original mode is restored at the end, even after a failure.

| Candidate, compared with the latest version | Rejected in |
|---|---|
| Optional column added | no mode |
| Required column added | `BACKWARD`, `FULL` and their `_TRANSITIVE` variants |
| Required column `sku` removed | `FORWARD`, `FULL` and their `_TRANSITIVE` variants |
| Default of `category` removed | `BACKWARD_TRANSITIVE`, `FULL_TRANSITIVE`: only the version without the column conflicts |

- **Rejection** means `422 SCHEMA_INCOMPATIBLE`. Any other error fails the experiment. `FORWARD_TRANSITIVE` against `FORWARD` needs another version history and is covered by Phase 8.
- **Never applied:** after the checks, the columns of the source and the registered versions must be the same as before.
- **No downtime:** the load continues for 60 s after the checks. At least 5 orders per second must be committed by the sink from the start of the load, no mandatory alert may fire, and no container may restart.

### Phase 8 rollout approved on 2026-12-12

M07 activates generated OpenAPI parity and full error-catalogue equality. M08 extends parity to lifecycle operations. M09 introduces the schema compatibility endpoint and requires the complete seven-mode Avro suite through that endpoint in the contracts profile. Every implemented contract remains subject to Phase 8.
