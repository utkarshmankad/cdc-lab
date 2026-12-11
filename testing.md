# Testing Plan & Verification Strategy: `cdc-lab`

## 1. Overview & CI/CD Alignment
This document defines the multi-layered testing strategy for `cdc-lab`, mapped directly to the **16-phase CI/CD gate** and the 5 controlled failure experiments defined in [specs.md](file:///Users/utkarshmankad/Codes/cdc-lab/specs.md).

### Mapping to the 16-Phase CI/CD Gate
| CI Phase | Verification Type | Scope & Enforcement |
|---|---|---|
| **Phases 1–3** | State, PR hygiene, Repo guards | Verify clean diff, conventional commits, zero secrets/PII in code or fixtures |
| **Phase 4–5** | Format, Style, Build & Compile | Spotless + Checkstyle + Java 21 compilation across all Maven modules |
| **Phase 6** | **Unit Tests** | Fast, isolated JUnit 5 / Mockito / AssertJ tests (no Docker) |
| **Phase 7** | **Integration Tests** | Testcontainers (`postgres:16`, Kafka, Schema Registry, MinIO/Iceberg) per module |
| **Phase 8** | **Contract & Schema Check** | OpenAPI spec parity against [api.md](file:///Users/utkarshmankad/Codes/cdc-lab/api.md) + Avro compatibility matrix checks |
| **Phases 9–12** | Static analysis, CodeQL, CVEs, Image scan | SpotBugs + FindSecBugs, CodeQL, dependency scan, container build & scan |
| **Phase 13** | **Coverage Gate** | JaCoCo **≥ 80%** minimum line & branch coverage |
| **Phase 14** | **Smoke Test** | Docker Compose stack startup + end-to-end CDC & observability sanity check |
| **Phase 15** | **Performance Test** | Baseline + **5x Flash-Sale Burst** (new products, rapid price changes, order spikes) |
| **Phase 16** | **CI Gate** | Final pass/fail aggregator; blocks merge on any failed required gate |

---

## 2. Unit Testing (`Phase 6`)

Executed via `mvn test`. Must run offline without Docker or external containers.

| Module | Required Unit Test Suites |
|---|---|
| `common-observability` | `LogSanitizerTest` (Bearer tokens, JWTs, passwords, JDBC URLs redacted), `RequestLogBufferTest` (50-entry bound, correlation ID isolation), `ErrorResponseSerializationTest` (`{errorCode, message, logs, logsDump}` contract). |
| `cdc-sink` | `SilverLsnGuardTest` (monotonic `source_lsn` acceptance/skip, duplicate replay idempotency, incremental snapshot `op='r'` NEVER overwriting live `c`/`u`/`d`, soft-delete `is_deleted=true` LSN retention), `BatchCoalescerTest` (same-PK ordering within micro-batch), `DlqRouterTest` (corrupt Avro payload isolation + offset advance). |
| `control-plane-api` | `IdempotencyServiceTest` (SHA-256 request hash match/replay, payload mismatch `409`, in-flight `409`, missing key `400`), `CursorCodecTest` (encode/decode/tamper rejection `400`), `ScopeAuthorizationTest` (`cdc-reader`, `cdc-operator`, `cdc-admin` RBAC rules), `SourceValidationTest` (SSRF host/port allowlist). |
| `traffic-generator` | `RetailWorkloadModelTest` (deterministic SKU/order/price-change distribution, 5x flash-sale burst multiplier, synthetic non-PII validation). |

---

## 3. Integration Testing (`Phase 7`)

Executed via `mvn verify -Pintegration` using **Testcontainers** so CI PR builds stay fast and isolated without requiring the full 22-container Compose stack:

1. **Control-Plane API Integration (`control-plane-api`):**
   - Containers: `postgres:16-alpine` (Flyway migrations), `mock-oauth2-server` (real RS256 JWKS validation), WireMock (simulating Kafka Connect worker failover across 3 URLs & Schema Registry).
   - Verifies: `POST /sources` -> `GET /sources` (cursor pagination across >1 page) -> `pause` -> `resume` -> `snapshots` (`debezium_signal` insert) -> `DELETE /sources` (`cdc:admin` only); `401`/`403` RBAC enforcement; `Idempotency-Key` replay & `409` conflicts; uniform `{errorCode, message, logs, logsDump}` on all `4xx`/`5xx`.
2. **CDC Sink & Apache Iceberg Integration (`cdc-sink`):**
   - Containers: `kafka` + `schema-registry` + `minio` + `iceberg-rest` (with Postgres JDBC catalog).
   - Verifies: Avro event consumption -> `retail_bronze.*` append -> `retail_silver.*` Iceberg v2 merge-on-read; duplicate message replay leaves Silver unchanged; stale `op='r'` snapshot record never overwrites newer live `u`/`d`; cross-topic arrival (`order_items` before `orders`) succeeds with zero FK error; poison pill routes to `cdc.dlq` while valid subsequent records succeed; DuckDB verification query confirms exact Silver row counts & column values.

---

## 4. Contract & Schema Verification (`Phase 8`)

1. **OpenAPI Contract Check:** Generates/validates OpenAPI 3 specification from `control-plane-api` and asserts all endpoints, pagination schemas, `Idempotency-Key` header requirements, and `{errorCode, message, logs, logsDump}` error schemas match [api.md](file:///Users/utkarshmankad/Codes/cdc-lab/api.md).
2. **Avro Schema Compatibility Suite:** Automated Schema Registry test suite verifying:
   - `BACKWARD` (default): adding optional column with default passes; deleting required column fails (`422`).
   - `FORWARD`: deleting optional column passes; adding required column without default fails.
   - `FULL`: only mutually backward+forward changes pass.
   - `NONE`: all valid Avro schemas accepted (`cdc-admin` only).
   - `BACKWARD_TRANSITIVE`, `FORWARD_TRANSITIVE`, `FULL_TRANSITIVE`: compatibility checked against *all* prior versions (v1, v2, v3), catching regressions hidden between v1 and v3.

---

## 5. Coverage Gate (`Phase 13`)
- Enforced by JaCoCo Maven plugin (`jacoco:check`).
- Minimum **80%** line coverage and **80%** branch coverage per application module (`common-observability`, `cdc-sink`, `control-plane-api`).
- Excluding tests via `@Disabled` or relaxing assertions is prohibited by [AGENTS.md](file:///Users/utkarshmankad/Codes/cdc-lab/AGENTS.md).

---

## 6. Smoke Test (`Phase 14`)
Executed against the Docker Compose stack (full 22-container HA topology locally on Colima; Compose smoke profile or full stack in CI depending on runner memory):
1. Wait for healthy status across `zookeeper-1..3`, `kafka-1..3`, `connect-1..3`, `schema-registry`, `postgres-source`, `postgres-control-plane`, `minio`, `iceberg-rest`, `oauth2-server`, `control-plane-api`, `cdc-sink`, `prometheus`, `alertmanager`, `grafana`.
2. Obtain OAuth2 JWTs (`cdc-operator` and `cdc-reader`).
3. Register `retail-pg-source` via `POST /api/v1/sources` with `Idempotency-Key`.
4. Insert 1 product, 1 order, 1 order item, and 1 price change into `postgres-source`.
5. Assert within 30s that `cdc-sink` committed rows to `retail_bronze.*` and `retail_silver.*` (verified via DuckDB query on MinIO/Iceberg).
6. Assert Prometheus targets are `UP` and Grafana health + datasource proxy respond `200 OK`.

---

## 7. Performance & 5x Flash-Sale Burst Test (`Phase 15`)

Simulates steady-state retail activity followed by a **5x traffic Flash-Sale Burst** with new product launches, rapid continuous price changes, and concurrent order placement.

### 7.1 Execution Profile (5 Minutes Total)
| Phase | Duration | Target Rate | Workload Mix |
|---|---:|---:|---|
| **1. Steady-State Baseline** | 120s | **60 events/sec** | Normal catalog updates (`10%`), orders & order_items (`75%`), routine price updates (`15%`) |
| **2. Flash-Sale 5x Burst** | 120s | **300 events/sec (5x)** | Batch insert of **500 fresh products** at burst start + continuous rapid `price_changes` + `products.price_cents` markdowns (`40%`) + high-concurrency `orders` & `order_items` (`60%`) |
| **3. Cooldown & Drain** | 60s | **30 events/sec** | Verify backlog drain, LSN consistency, and memory stabilization |

### 7.2 Mandatory Pass/Fail Thresholds
| Metric / Check | Pass Threshold |
|---|---|
| **Steady-State `p95` End-to-End Freshness** | `< 10 seconds` (well below 300s alert threshold) |
| **Post-Burst Lag Drain Time** | Kafka consumer lag drains to `< 50` records within `60s` of cooldown |
| **Data Consistency (DuckDB vs `postgres-source`)** | 100% row count & latest `price_cents` parity in `retail_silver.products`, `orders`, `order_items`, `price_changes` |
| **Control-Plane API `p95` Latency** | `< 250 ms` under concurrent status polling |
| **Unexpected DLQ Errors** | `0` records in `cdc.dlq` |
| **Container Stability & Memory Ceiling** | `0` OOMKills (`OOMKilled=false`); total `docker stats` memory `≤ 8,192 MiB` |

---

## 8. Controlled Failure Experiments Verification Matrix
Automated scripts in `scripts/experiments/` verify all 5 failure experiments from [specs.md](file:///Users/utkarshmankad/Codes/cdc-lab/specs.md):
1. **Connector Outage:** Pause connector for 70s under load → assert `CdcConnectorDown` alert fires + WAL retained bytes increase → resume → assert zero data loss and alert resolves.
2. **Worker Crash:** `docker kill connect-1` under load → assert `connect-2`/`connect-3` rebalance task within 30s and streaming resumes with zero duplicate corruption.
3. **Schema Evolution:** Run Iceberg `UpdateSchema` + `ALTER TABLE products ADD COLUMN category VARCHAR(64)` -> assert new rows populate `category` in Parquet; verify incompatible change fails with `422` under `BACKWARD`/`FULL_TRANSITIVE`.
4. **Incremental Snapshot During Live Streaming:** Trigger `POST /api/v1/sources/{id}/snapshots` while `traffic-generator` rapidly updates overlapping PKs -> assert `skipped_snapshot_behind_live > 0` and Silver retains newer live values.
5. **Sink Outage:** Stop `cdc-sink` for 60s under load -> assert Kafka lag accumulates -> restart `cdc-sink` -> assert zero offset loss, full lag drain, and LSN-guarded idempotent catch-up.
