# Project Specification: `cdc-lab`

## 1. Overview & Purpose
`cdc-lab` is a local, high-availability Change Data Capture (CDC) experimentation platform. It streams row-level changes from a PostgreSQL 16 retail source database through Debezium (`pgoutput`) on a fault-tolerant 3-worker Kafka Connect cluster, a 3-node ZooKeeper + 3-broker Apache Kafka cluster, and Confluent Schema Registry (Avro), into a Java 21 sink service that writes idempotently into an **Apache Iceberg** columnar data lakehouse backed by MinIO (S3) and an Iceberg REST Catalog.

On top of the pipeline, a Spring Boot 3 Control-Plane API (with its own dedicated PostgreSQL 16 database) provides self-service connector lifecycle management (register, pause, resume, incremental re-snapshot) secured by OAuth2 client-credentials (JWT). Prometheus, Alertmanager, and Grafana provide end-to-end observability and alerting. The entire stack runs in Docker Compose on a 24 GB Mac (Colima) within a strict **≤ 8 GiB (8,192 MiB)** total container memory budget.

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
     - **Bronze Layer (`retail_bronze.*`):** Append-only raw CDC event tables (`payload`, `source_op`, `source_lsn`, `source_ts_ms`, `is_snapshot`, `ingest_ts`). Upstream at-least-once duplicate deliveries are permitted in Bronze.
     - **Silver Layer (`retail_silver.products`, `orders`, `order_items`, `price_changes`):** Deduplicated columnar Iceberg v2 tables updated idempotently by Primary Key with **LSN guard** so replays and duplicates leave Silver state unchanged.
   - **Incremental Snapshot Precedence:**
     - Silver deduplication/LSN guard ensures incremental snapshot reads (`op = 'r'`) NEVER overwrite newer live streaming writes (`c`, `u`, `d`) already committed at a higher `source_lsn` / newer event order.
   - **Delete Semantics:**
     - Mutable Silver tables (`products`, `orders`, `order_items`) record soft deletes (`is_deleted = true`, `deleted_at`, `source_lsn`) so the target preserves the delete LSN and prevents stale snapshot/replay resurrection.
     - `price_changes` maintains append-only/audit semantics (soft-delete guarded if a source delete occurs).
   - **Cross-Topic Ordering:**
     - Silver lakehouse tables omit strict cross-table foreign-key enforcement between `orders`, `products`, `order_items`, and `price_changes`, relying on eventual consistency and the LSN guard.
   - **Poison Pills & Dead Letter Queue (DLQ):**
     - Unrecoverable deserialization, schema mismatch, or non-transient failures route the raw record, topic/partition/offset, error metadata, and correlation ID to `cdc.dlq`, emit DLQ metrics, and advance the consumer offset so healthy partitions continue uninterrupted.
   - **Schema Evolution Strategy:**
     - Target Iceberg schema expansions (`UpdateSchema` via Iceberg Catalog using field-ID expand-and-contract) are applied prior to source `ALTER TABLE` changes; Schema Registry blocks incompatible evolutions according to the active subject compatibility mode.

4. **Dedicated Control-Plane Database (`postgres-control-plane`, PostgreSQL 16)**
   - Standalone PostgreSQL 16 instance dedicated exclusively to `control-plane-api` (and optionally backing the Iceberg REST Catalog metadata via separate database/schema).
   - Managed via **Flyway** migrations (registered sources, idempotency keys, snapshot requests, audit trail, experiment runs).

5. **Spring Boot 3 Control-Plane API (`control-plane-api`, Java 21)**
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
     - Iceberg commit latency, snapshot count, Silver upsert/skip/soft-delete counts, and DLQ counters
   - **Required Alert Rules:**
     1. **Connector Down:** Connector or any required task is not `RUNNING` for > 1 minute.
     2. **Freshness SLO Breach:** `p95` end-to-end freshness > **5 minutes (300s)** (measured continuously via `cdc_heartbeat` + retail traffic so idle periods do not trigger false alarms).
     3. **WAL Retention Critical:** Source replication slot retained WAL > **1 GB (1,073,741,824 bytes)**.

---

## 4. Controlled Failure Experiments & Workload Harness
The repository includes a configurable retail traffic generator and reproducible experiment scripts/endpoints to execute and verify five controlled experiments with measurable before/during/after outcomes:

| # | Experiment | Fault Injected | Expected Behaviour & Verification |
|---|---|---|---|
| 1 | **Connector Outage** | Pause connector or sever source DB / task link under live load | Connector-down alert fires; WAL retention grows; upon recovery, pipeline drains backlog with zero data loss and Iceberg Silver LSN guard prevents duplicate corruption. |
| 2 | **Worker Crash** | Kill (`SIGKILL` / `docker kill`) 1 of 3 Kafka Connect workers | Remaining 2 workers rebalance tasks automatically; Kafka 3-broker cluster continues uninterrupted; lag & freshness recover cleanly. |
| 3 | **Schema Evolution** | Apply Iceberg `UpdateSchema` expansion + source `ALTER TABLE`, and verify `BACKWARD`, `FORWARD`, `FULL`, `NONE`, and `*_TRANSITIVE` modes | Compatible evolutions stream seamlessly into new Parquet columns without downtime; incompatible mutations are rejected by Schema Registry per active mode. |
| 4 | **Incremental Snapshot During Live Streaming** | Trigger incremental snapshot via Control-Plane API (`debezium_signal`) while traffic generator writes concurrently | Snapshot reads (`op = 'r'`) backfill historical rows without blocking streaming and NEVER overwrite newer live streaming writes (`c`/`u`/`d`) in Silver Iceberg tables. |
| 5 | **Sink Outage** | Stop `cdc-sink` or `minio`/`iceberg-rest` temporarily under load | Kafka 3-broker cluster retains events; consumer lag builds & freshness alert triggers if > 5m; on restart, sink resumes from last committed offset, drains lag, and writes idempotently. |

---

## 5. Non-Functional Requirements

### 5.1 Local Resource & Memory Budget (≤ 8 GiB / 8,192 MiB)
All services run in Docker Compose on macOS (24 GB host, Colima VM) with hard container memory limits (`mem_limit`) and tuned JVM heaps totaling **7,296 MiB (~7.13 GiB)**—keeping **896 MiB** of headroom below the 8,192 MiB ceiling:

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
| `control-plane-api` (Spring Boot 3, Java 21) | 1 | 384 MiB | 384 |
| `oauth2-server` (`mock-oauth2-server`) | 1 | 192 MiB | 192 |
| `prometheus` | 1 | 384 MiB | 384 |
| `alertmanager` | 1 | 128 MiB | 128 |
| `grafana` | 1 | 256 MiB | 256 |
| `postgres-exporter` & `kafka-exporter` | 2 | 96 MiB | 192 |
| `traffic-generator` (profile/on-demand) | 1 | 128 MiB | 128 |
| **Total Ceiling** | **22** | — | **7,296 MiB (~7.13 GiB)** |

*Ad-hoc lakehouse SQL verification uses embedded/CLI DuckDB without adding a persistent query-engine container.*

### 5.2 Security & Public Repository Hygiene
- No credentials, private keys, tokens, or PII committed to Git (`.env.example` only; local secrets gitignored).
- All `logs` and `logsDump` error payloads are strictly sanitized/redacted.
- Control-plane endpoints require valid OAuth2 JWT bearer tokens with scope/audience validation (except `/actuator/health` and OpenAPI docs if configured).
- **Production Hardening Baseline:** While local development runs inside an isolated Docker Compose bridge (`cdc-net`) with an optional `tls` profile, any production deployment of this solution MUST support the full Production Hardening Baseline defined in [security.md](file:///Users/utkarshmankad/Codes/cdc-lab/security.md) (TLS 1.3 / mTLS and SASL/SCRAM-SHA-512 across ZooKeeper, Kafka, Kafka Connect, Schema Registry, PostgreSQL, and MinIO, external OIDC IdP, and KMS-managed secrets).

### 5.3 CI/CD Quality & Security Gates (16 Phases)
Every pull request and `main` branch build must pass a **16-phase CI/CD pipeline**:
1. Detect project state
2. PR hygiene
3. Repo guards (PII, secrets, workflows)
4. Format and style
5. Build and compile
6. Unit tests
7. Integration tests
8. Contract / OpenAPI and Avro schema check
9. Static analysis (SpotBugs + FindSecBugs)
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
2. Insert/update/delete operations on `products`, `orders`, `order_items`, and `price_changes` stream via Debezium → 3-broker Kafka (Avro) → `cdc-sink` → Apache Iceberg (`retail_bronze` & `retail_silver` on MinIO) within normal SLO (< 5s locally).
3. Duplicate Kafka deliveries and offset replays leave `retail_silver` tables unchanged; incremental snapshot reads never overwrite newer live streaming writes; poison pills route to `cdc.dlq` without halting partitions.
4. Control-Plane API enforces OAuth2 JWT auth, `Idempotency-Key` semantics, cursor pagination, and uniform `{errorCode, message, logs, logsDump}` errors on all `4xx`/`5xx` responses.
5. All 3 Prometheus/Alertmanager alert rules trigger under induced faults and resolve upon recovery, visualized in Grafana dashboards.
6. All 5 controlled failure experiments execute reproducibly and pass assertions (including 1-of-3 ZooKeeper/Kafka/Connect node fault tolerance).
7. All 16 CI/CD phases pass cleanly before merge.
