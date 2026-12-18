# Project Specification: `cdc-lab`

## 1. Overview & Purpose
`cdc-lab` is a local, high-availability Change Data Capture (CDC) experimentation platform. It streams row-level changes from a PostgreSQL 16 retail source database through Debezium (`pgoutput`) on a fault-tolerant 3-worker Kafka Connect cluster, a 3-node ZooKeeper + 3-broker Apache Kafka cluster, and Confluent Schema Registry (Avro), into a Java 21 sink service that writes idempotently into an **Apache Iceberg** columnar data lakehouse backed by MinIO (S3) and an Iceberg REST Catalog.

On top of the pipeline, a Spring Boot 4 Control-Plane API (with its own dedicated PostgreSQL 16 database) provides self-service connector lifecycle management (register, pause, resume, incremental re-snapshot) secured by OAuth2 client-credentials (JWT). Prometheus, Alertmanager, and Grafana provide end-to-end observability and alerting. The entire stack runs in Docker Compose on a 24 GB Mac (Colima) within a strict **≤ 8 GiB (8,192 MiB)** total container memory budget.

---

## 2. Target Lakehouse Choice: Why Apache Iceberg
Among Snowflake, Apache Iceberg, and Amazon Athena:
- **Snowflake** and **Amazon Athena** are cloud-only managed services with no local container runtime, making them unsuitable for an offline/local Docker Compose lab.
- **Apache Iceberg (Table Format v2 + Parquet)** is open-source, runs 100% locally over **MinIO (S3)** and an **Iceberg REST Catalog**, and provides:
  - Native **Java 21 SDK** (`iceberg-core`, `iceberg-parquet`, `iceberg-aws`) integration directly inside `cdc-sink`.
  - **Columnar Parquet storage** with ACID snapshot isolation and time-travel queries (inspectable locally via embedded/CLI DuckDB).
  - **Medallion (`bronze` + `silver`) deduplication** and **row-level v2 deletes/upserts** guarded by `source_lsn`.
  - **Field-ID-based schema evolution** aligned with Avro and Schema Registry compatibility modes.

---

## 3. Scope & Core Components

1. **Source Retail Database (`postgres-source`, PostgreSQL 16)**
   - Logical replication enabled (`wal_level = logical`, `pgoutput` plugin, dedicated replication slot + publication).
   - Retail domain tables: `products`, `orders`, `order_items`, `price_changes`.
   - Operational CDC tables:
     - `debezium_signal`: Debezium signaling table for triggering incremental snapshots during live streaming.
     - `cdc_heartbeat`: Periodic heartbeat table updated by Debezium so end-to-end freshness remains measurable during idle retail traffic.
     - `wal_ballast`: Experiment-only table deliberately **excluded** from the publication; churned by `scripts/experiments/wal-ballast.sh` to generate retained WAL quickly so `CdcWalRetentionHigh` can be triggered within an experiment window.

2. **High-Availability Streaming & Schema Layer**
   - **ZooKeeper Quorum (3 nodes: `zookeeper-1..3`):** Odd-numbered ensemble tolerating 1 node failure while maintaining quorum.
   - **Apache Kafka Cluster (3 brokers: `kafka-1..3`):**
     - `default.replication.factor = 3`, `min.insync.replicas = 2`.
     - `offsets.topic.replication.factor = 3`, `transaction.state.log.replication.factor = 3`, `transaction.state.log.min.isr = 2`.
     - `unclean.leader.election.enable = false`, producer `acks = all`.
     - Tolerates 1 broker failure with zero acknowledged data loss.
   - **Kafka Connect Cluster (3 distributed workers: `connect-1..3`):**
     - Internal topics (`connect-configs`, `connect-offsets`, `connect-status`) configured with `replication.factor = 3` and `min.insync.replicas = 2`.
     - Cooperative incremental rebalancing (`connect.protocol = sessioned`) so losing 1 worker triggers automatic task failover to the surviving 2 workers.
     - Runs the Debezium PostgreSQL source connector (`pgoutput`, Avro converters).
   - **Confluent Schema Registry:** Manages Avro schemas and enforces compatibility modes:
     - `BACKWARD` (default): new schema reads old data (delete fields or add optional fields with defaults; upgrade consumers first).
     - `FORWARD`: old schema reads new data (upgrade producers first).
     - `FULL`: both `BACKWARD` and `FORWARD` compatible.
     - `NONE`: compatibility checks disabled.
     - `BACKWARD_TRANSITIVE`, `FORWARD_TRANSITIVE`, `FULL_TRANSITIVE`: compatibility verified against all historical schema versions, not just the latest.

3. **Java 21 Sink Service (`cdc-sink`) & Apache Iceberg Lakehouse (`minio` + `iceberg-rest`)**
   - Consumes Avro events across the 4 retail topics and heartbeat topic, committing Kafka offsets only after durable Iceberg snapshot commit.
   - **Medallion Lakehouse Layout (Parquet on MinIO S3):**
     - **Bronze Layer (`retail_bronze.*`):** Append-only raw CDC event tables (`before_json`, `after_json`, `source_op`, `source_lsn`, `source_ts_ms`, `is_snapshot`, Kafka coordinates, `ingest_ts`; full schema in [database.md §3.1](database.md)). Upstream at-least-once duplicate deliveries are permitted in Bronze.
     - **Silver Layer (`retail_silver.products`, `orders`, `order_items`, `price_changes`, plus the operational `retail_silver.cdc_heartbeat`, which drives heartbeat-staleness freshness):** Deduplicated columnar Iceberg v2 tables updated idempotently by Primary Key with **LSN guard** so replays and duplicates leave Silver state unchanged.
   - **Incremental Snapshot Precedence:**
     - Silver deduplication/LSN guard ensures incremental snapshot reads (`op = 'r'`) NEVER overwrite newer live streaming writes (`c`, `u`, `d`) that come later in commit order, whatever their `source_lsn` (Decision D16, [architecture.md §4.2](architecture.md)).
   - **Delete Semantics:**
     - Mutable Silver tables (`products`, `orders`, `order_items`) record soft deletes (`is_deleted = true`, `deleted_at`, `source_lsn`) so the target preserves the delete LSN and prevents stale snapshot/replay resurrection.
     - `price_changes` maintains append-only/audit semantics (soft-delete guarded if a source delete occurs).
   - **Cross-Topic Ordering:**
     - Silver lakehouse tables omit strict cross-table foreign-key enforcement between `orders`, `products`, `order_items`, and `price_changes`, relying on eventual consistency and the LSN guard.
   - **Poison Pills & Dead Letter Queue (DLQ):**
     - Unrecoverable deserialization, schema mismatch, or non-transient failures route the raw record, topic/partition/offset, error metadata, and correlation ID to `cdc.dlq`, emit DLQ metrics, and advance the consumer offset so healthy partitions continue uninterrupted.
     - Kafka tombstones (null-value records) are not poison pills: the connector is configured with `tombstones.on.delete=false`, and `cdc-sink` still skips and counts any tombstone it receives (`cdc_sink_tombstones_skipped_total`).
     - `control-plane-api` runs a DLQ indexer (consumer group `control-plane-dlq-indexer`) that stores sanitized DLQ metadata (no payload) in `control_plane.dlq_events` for `GET /api/v1/dlq`.
   - **Schema Evolution Strategy:**
     - Target Iceberg schema expansions (`UpdateSchema` via Iceberg Catalog using field-ID expand-and-contract) are applied by the `traffic-generator schema-evolve` CLI prior to source `ALTER TABLE` changes; Schema Registry blocks incompatible evolutions according to the active subject compatibility mode. Candidate schemas are pre-checked with `POST /api/v1/schemas/{subject}/compatibility-check` so incompatible DDL is never applied to a live source (it would fail the connector task).

4. **Dedicated Control-Plane Database (`postgres-control-plane`, PostgreSQL 16)**
   - Standalone PostgreSQL 16 instance dedicated exclusively to `control-plane-api` (and optionally backing the Iceberg REST Catalog metadata via separate database/schema).
   - Managed via **Flyway** migrations (registered sources, idempotency keys, snapshot requests, audit trail, experiment runs).

5. **Spring Boot 4 Control-Plane API (`control-plane-api`, Java 21)**
   - **Authentication:** OAuth2 Resource Server validating RS256 JWTs (client-credentials grant) via JWKS from a lightweight local OIDC/JWT container (`mock-oauth2-server`).
   - **Source Lifecycle Operations:** Register source connectors, list/inspect sources, pause, resume, trigger incremental re-snapshot (via `debezium_signal`), inspect connector/worker health, view DLQ/audit/experiment summaries.
   - **Idempotency:** All mutating endpoints (`POST`, `PUT`, `PATCH`, `DELETE`) require an `Idempotency-Key` header (Request ID). Same key + same payload replays the original response; same key + different payload returns `409 Conflict`; concurrent in-flight requests return `409 Conflict`.
   - **Pagination:** All collection/list `GET` endpoints implement opaque cursor-based pagination (`cursor`, `limit`, `nextCursor`, `hasMore`).
   - **Consistent Error Shape:** Every `4xx` and `5xx` error response returns a uniform JSON body containing:
     - `errorCode` (stable machine-readable code)
     - `message` (concise human-readable message)
     - `logs` (bounded array of structured, correlation-ID-scoped breadcrumb entries)
     - `logsDump` (always-present, sanitized/redacted diagnostic string stripping Bearer tokens, credentials, secrets, and PII)

6. **Observability & Alerting Stack**
   - **Prometheus + Alertmanager + Grafana + Exporters (`postgres-exporter`, `kafka-exporter`, Micrometer/JMX):**
   - **Required Metrics:**
     - Connector & task health status (`RUNNING`, `PAUSED`, `FAILED`, `UNASSIGNED`) and active worker count
     - Source PostgreSQL replication slot retained WAL (`bytes`)
     - Kafka consumer group lag per topic/partition (`records`)
     - End-to-end CDC freshness (`p50`, `p95`, `p99` latency in seconds across retail + `cdc_heartbeat` events)
     - Heartbeat staleness: source timestamp of the last `cdc_heartbeat` event committed to Silver (`cdc_sink_heartbeat_last_source_ts_seconds`), so freshness remains measurable when **no** events flow (connector or sink outage)
     - Iceberg commit latency, snapshot count, Silver upsert/skip/soft-delete counts, and DLQ counters
   - **Required Alert Rules:**
     1. **Connector Down:** Connector or any required task is not `RUNNING` for > 1 minute.
     2. **Freshness SLO Breach:** `p95` end-to-end freshness > **5 minutes (300s)** **or** heartbeat staleness > 300s (the latter fires when events stop flowing entirely, where a rate-based histogram has no observations; heartbeats every 15s prevent false alarms during idle retail traffic).
     3. **WAL Retention Critical:** Source replication slot retained WAL > **1 GB (1,073,741,824 bytes)**.
   - **Early-Warning Alert Rules** (owner-approved after incident #16): `CdcSinkRestarting` (2 or more sink restarts in 15 minutes) and `CdcConsumerLagGrowing` (lag above 10,000 records and rising for 1 minute).

---

## 4. Controlled Failure Experiments & Workload Harness
The repository includes a configurable retail traffic generator and reproducible experiment scripts/endpoints to execute and verify five controlled experiments with measurable before/during/after outcomes:

| # | Experiment | Fault Injected | Expected Behaviour & Verification |
|---|---|---|---|
| 1 | **Connector Outage** | Pause connector (≥ 3 min) or sever source DB / task link under live load, plus WAL ballast load while paused | Connector-down, freshness (heartbeat staleness), and WAL-retention (> 1 GiB via ballast) alerts fire; upon recovery, pipeline drains backlog with zero data loss, all three alerts resolve, and Iceberg Silver LSN guard prevents duplicate corruption. |
| 2 | **Worker Crash** | Kill (`SIGKILL` / `docker kill`) 1 of 3 Kafka Connect workers | Remaining 2 workers rebalance tasks automatically; Kafka 3-broker cluster continues uninterrupted; lag & freshness recover cleanly. |
| 3 | **Schema Evolution** | Apply Iceberg `UpdateSchema` expansion + source `ALTER TABLE`, and verify `BACKWARD`, `FORWARD`, `FULL`, `NONE`, and `*_TRANSITIVE` modes | Compatible evolutions stream seamlessly into new Parquet columns without downtime; incompatible candidate schemas are rejected by the compatibility-check endpoint (`422`) per active mode, and are never applied to the live source. |
| 4 | **Incremental Snapshot During Live Streaming** | Trigger incremental snapshot via Control-Plane API (`debezium_signal`) while traffic generator writes concurrently | Snapshot reads (`op = 'r'`) backfill historical rows without blocking streaming and NEVER overwrite newer live streaming writes (`c`/`u`/`d`) in Silver Iceberg tables. |
| 5 | **Sink Outage** | Stop `cdc-sink` or `minio`/`iceberg-rest` temporarily under load | Kafka 3-broker cluster retains events; consumer lag builds & freshness alert triggers if > 5m; on restart, sink resumes from last committed offset, drains lag, and writes idempotently. |

---

## 5. Non-Functional Requirements

### 5.1 Local Resource & Memory Budget (≤ 8 GiB / 8,192 MiB)
All services run in Docker Compose on macOS (24 GB host, Colima VM) with hard container memory limits (`mem_limit`) and tuned JVM heaps totaling **7,808 MiB (~7.63 GiB)** with both on-demand services—keeping **384 MiB** of headroom below the 8,192 MiB ceiling:

| Service | Replicas | Container Limit (`mem_limit`) | Total (`MiB`) |
|---|---:|---:|---:|
| `zookeeper` (`zookeeper-1..3`, HA quorum) | 3 | 192 MiB | 576 |
| `kafka` (`kafka-1..3`, RF=3, minISR=2) | 3 | 512 MiB | 1,536 |
| `kafka-connect` (`connect-1..3`, distributed HA) | 3 | 512 MiB | 1,536 |
| `schema-registry` | 1 | 320 MiB | 320 |
| `postgres-source` (PostgreSQL 16) | 1 | 384 MiB | 384 |
| `postgres-control-plane` (PostgreSQL 16) | 1 | 256 MiB | 256 |
| `minio` (S3 lakehouse object store) | 1 | 256 MiB | 256 |
| `iceberg-rest` (Iceberg REST Catalog) | 1 | 256 MiB | 256 |
| `cdc-sink` (Java 21 + Iceberg SDK) | 1 | 512 MiB | 512 |
| `control-plane-api` (Spring Boot 4, Java 21) | 1 | 384 MiB | 384 |
| `oauth2-server` (`mock-oauth2-server`) | 1 | 192 MiB | 192 |
| `prometheus` | 1 | 384 MiB | 384 |
| `alertmanager` | 1 | 128 MiB | 128 |
| `grafana` | 1 | 256 MiB | 256 |
| `postgres-exporter` & `kafka-exporter` | 2 | 96 MiB | 192 |
| `traffic-generator` (Compose profile `load`, on-demand) | 1 | 128 MiB | 128 |
| `kafka-ui` (Compose profile `ui`, on-demand) | 1 | 512 MiB | 512 |
| **Total Ceiling** | **22 core + 2 on-demand** | — | **7,808 MiB (~7.63 GiB)**; 7,168 MiB core |

*Ad-hoc lakehouse SQL verification uses embedded/CLI DuckDB without adding a persistent query-engine container.*

> **Decision D1 — container count:** `docker compose up -d` starts the **22 core containers** (7,168 MiB of `mem_limit`). `traffic-generator` is on-demand behind the Compose profile `load` (`docker compose --profile load up -d traffic-generator`, +128 MiB), used by the performance test and failure experiments. `kafka-ui` is on-demand behind the profile `ui` (`docker compose --profile ui up -d kafka-ui`, +512 MiB; owner request, 2026-12-12, M10). The 7,808 MiB total is the worst case with both profiles active; the one-shot `minio-bootstrap` adds 160 MiB while it runs (7,968 MiB in all), and Phase 3 `compose-budget.sh` sums every service in every profile against the 8,192 MiB ceiling.

### 5.2 Security & Public Repository Hygiene
- No credentials, private keys, tokens, or PII committed to Git (`.env.example` only; local secrets gitignored).
- All `logs` and `logsDump` error payloads are strictly sanitized/redacted.
- Control-plane endpoints require valid OAuth2 JWT bearer tokens with scope/audience validation, except `/actuator/health`, `/actuator/prometheus`, `/v3/api-docs/**`, `/swagger-ui/**` (incl. `/swagger-ui.html`), and the shared-secret-verified Alertmanager webhook `/api/v1/alerts/webhook` (see [api.md §1](api.md)).
- **Production Hardening Baseline:** While local development runs inside an isolated Docker Compose bridge (`cdc-net`) with an optional TLS overlay ([security.md §1.1](security.md)), any production deployment of this solution MUST support the full Production Hardening Baseline defined in [security.md](security.md) (TLS 1.3 / mTLS and SASL/SCRAM-SHA-512 across ZooKeeper, Kafka, Kafka Connect, Schema Registry, PostgreSQL, and MinIO, external OIDC IdP, and KMS-managed secrets).

### 5.3 CI/CD Quality & Security Gates (16 Phases)
Every pull request and `main` branch build must pass a **16-phase CI/CD pipeline**, implemented as GitHub Actions jobs named `Phase <N> / <name>` in `.github/workflows/ci.yml` per [.github/ci-cd-rules.md §4.3](.github/ci-cd-rules.md):
1. Detect project state
2. PR hygiene
3. Repo guards (PII, secrets, workflows)
4. Format and style
5. Build and compile
6. Unit tests
7. Integration tests
8. Contract / OpenAPI and Avro schema check
9. Static analysis (SpotBugs + FindSecBugs) — threshold `Medium`, with every FindSecBugs security pattern enforced at any rank
10. CodeQL (SAST)
11. Dependency vulnerabilities
12. Container build and image scan
13. Coverage gate (80% min)
14. Smoke test
15. Performance test
16. CI gate

---

## 6. Acceptance Criteria
1. `docker compose up -d` starts all 22 core containers cleanly on Colima with sum of `mem_limit` ≤ 8,192 MiB and `docker stats` staying within budget.
2. Insert/update/delete operations on `products`, `orders`, `order_items`, and `price_changes` stream via Debezium → 3-broker Kafka (Avro) → `cdc-sink` → Apache Iceberg (`retail_bronze` & `retail_silver` on MinIO) with steady-state `p95` end-to-end freshness **< 10 s** (Performance test, [testing.md §7.2](testing.md)); a single change on a freshly started stack is visible in Bronze and Silver within **30 s** (Smoke test, [testing.md §6](testing.md)). The **5-minute (300 s)** `p95` is the alerting SLO, not the expected latency.
3. Duplicate Kafka deliveries and offset replays leave `retail_silver` tables unchanged; incremental snapshot reads never overwrite newer live streaming writes; poison pills route to `cdc.dlq` without halting partitions.
4. Control-Plane API enforces OAuth2 JWT auth, `Idempotency-Key` semantics, cursor pagination, and uniform `{errorCode, message, logs, logsDump}` errors on all `4xx`/`5xx` responses.
5. All 3 Prometheus/Alertmanager alert rules trigger under induced faults and resolve upon recovery, visualized in Grafana dashboards.
6. All 5 controlled failure experiments execute reproducibly and pass assertions (including 1-of-3 ZooKeeper/Kafka/Connect node fault tolerance).
7. All 16 CI/CD phases pass cleanly before merge.
