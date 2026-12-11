# System Architecture: `cdc-lab`

## 1. Architectural Overview
`cdc-lab` is organized into five cohesive planes running inside a single Docker Compose bridge network (`cdc-net`) on a 24 GB macOS host (Colima VM) within a **7,296 MiB** container memory ceiling (≤ 8,192 MiB budget).

```mermaid
flowchart LR
    subgraph SourcePlane["Source Plane"]
        TG["traffic-generator"] -->|"SQL writes"| PGSRC[("postgres-source\nPostgreSQL 16\nwal_level=logical")]
    end

    subgraph StreamingHA["HA Streaming & Schema Plane"]
        ZK["zookeeper-1..3\n(3-node Quorum)"] <-->|"Metadata / Election"| KAF["kafka-1..3\n(3 Brokers, RF=3, minISR=2)"]
        PGSRC -->|"pgoutput slot"| KC["connect-1..3\n(3 Workers, Debezium PG)"]
        KC -->|"Avro records"| KAF
        KC <-->|"Schema lookup/register"| SR["schema-registry\n(Confluent Avro)"]
    end

    subgraph SinkLakehouse["Lakehouse Sink & Storage Plane"]
        KAF -->|"Poll + Manual Commit"| SINK["cdc-sink\n(Java 21 + Iceberg SDK)"]
        SINK -->|"Poison pills"| DLQ["Kafka Topic: cdc.dlq"]
        SINK -->|"Catalog commits"| REST["iceberg-rest\n(Iceberg REST Catalog)"]
        SINK -->|"Parquet + Delete files"| MINIO[("minio\nS3 Object Storage")]
        REST <-->|"Catalog metadata"| PGCP
    end

    subgraph ControlPlane["Control & Auth Plane"]
        CLIENT["User / Test Harness"] -->|"Client Credentials"| OAUTH["oauth2-server\n(RS256 JWT + JWKS)"]
        CLIENT -->|"Bearer JWT + Idempotency-Key"| API["control-plane-api\n(Spring Boot 3 / Java 21)"]
        API -->|"Validate JWKS"| OAUTH
        API -->|"State / Idempotency / Audit"| PGCP[("postgres-control-plane\nPostgreSQL 16 + Flyway")]
        API -->|"REST failover"| KC
        API -->|"Insert debezium_signal"| PGSRC
        API <-->|"Compatibility / Subjects"| SR
    end

    subgraph ObservabilityPlane["Observability Plane"]
        EXP["postgres-exporter & kafka-exporter"] --> PROM["prometheus"]
        KC & KAF & SINK & API & MINIO -->|"Metrics / JMX"| PROM
        PROM --> ALERT["alertmanager"]
        ALERT -->|"Webhook"| API
        PROM --> GRAF["grafana\n(3 Provisioned Dashboards)"]
    end
```

---

## 2. Technology Stack & Decisions

| Layer | Technology Choice | Version / Standard | Architectural Rationale |
|---|---|---|---|
| **Build & Monorepo** | Apache Maven (Multi-module) | Maven 3.9+, Java 21 LTS | Shared BOM/dependency alignment across `cdc-sink`, `control-plane-api`, `traffic-generator`, and `common-observability`; first-class Spotless, Checkstyle, SpotBugs+FindSecBugs, JaCoCo, and OpenAPI/Avro plugins for all 16 CI phases. |
| **Backend Language** | Java 21 LTS (Virtual Threads enabled where I/O-bound) | Eclipse Temurin 21 | Required by [specs.md](file:///Users/utkarshmankad/Codes/cdc-lab/specs.md); provides modern records, sealed types, pattern matching, and compact G1GC memory footprints. |
| **Control-Plane Framework** | Spring Boot 3.4.x | Spring Web, Security OAuth2 Resource Server, Data JPA, Actuator, Micrometer | Rapid production-grade REST API, native JWKS JWT validation, HikariCP, Flyway integration, and Prometheus `/actuator/prometheus`. |
| **Source & Control DB** | PostgreSQL 16 | `postgres:16-alpine` | Native `pgoutput` logical replication on `postgres-source`; isolated `postgres-control-plane` DB for Control-Plane state + Iceberg REST JDBC catalog metadata. |
| **CDC Engine** | Debezium PostgreSQL Connector | Debezium 2.7+ on Kafka Connect 7.7+ | Standard `pgoutput` streaming, signaling table (`debezium_signal`) for live incremental snapshots, and periodic `cdc_heartbeat` generation. |
| **Streaming & Schema** | Apache ZooKeeper (3x), Apache Kafka (3x), Confluent Schema Registry | Confluent CP 7.7.x | Satisfies HA requirements (3x ZK, 3x Kafka, 3x Connect) and full Schema Registry compatibility matrix (`BACKWARD`, `FORWARD`, `FULL`, `NONE`, `*_TRANSITIVE`). |
| **Target Lakehouse** | Apache Iceberg (v2) + Parquet + MinIO + Iceberg REST Catalog | Iceberg Java SDK 1.7.x, MinIO | Only open-source columnar lakehouse that runs 100% locally in Docker Compose with ACID snapshots, row-level v2 deletes/upserts, field-ID schema evolution, and Medallion (`bronze`/`silver`) tables. |
| **Lakehouse Query Tool** | DuckDB CLI (on-demand) | `duckdb` 1.1+ | Zero persistent container memory overhead; verifies Parquet/Iceberg Silver tables directly in integration & experiment assertions. |
| **Auth Issuer** | `mock-oauth2-server` | `ghcr.io/navikt/mock-oauth2-server` | Ultra-lightweight (~192 MiB container) issuing standard RS256 OAuth2 client-credentials JWTs with `/jwks` discovery. |
| **Observability** | Prometheus + Alertmanager + Grafana + Exporters | Prom/AM/Grafana latest LTS | Metrics scraping, 3 mandatory SLO/health alert rules, webhook delivery, and 3 provisioned dashboards per [design.md](file:///Users/utkarshmankad/Codes/cdc-lab/design.md). |

---

## 3. Repository & Maven Module Structure

```text
cdc-lab/
├── pom.xml                          # Parent POM: Java 21, shared plugins (Spotless, SpotBugs, JaCoCo)
├── docker-compose.yml               # Full 22-container HA topology (<= 8,192 MiB total mem_limit)
├── .env.example                     # Safe template environment variables
├── modules/
│   ├── common-observability/        # ErrorResponse, CorrelationId, LogSanitizer, ring-buffer MDC appender
│   ├── cdc-sink/                    # Java 21 Kafka Avro consumer + Bronze/Silver Iceberg writer + DLQ
│   ├── control-plane-api/           # Spring Boot 3 REST API, OAuth2 JWT, Idempotency, Cursor pagination, Flyway
│   └── traffic-generator/           # Configurable retail load generator & schema/experiment CLI harness
├── infra/
│   ├── postgres-source/             # Init SQL (logical replication, retail DDL, signal & heartbeat tables)
│   ├── kafka-connect/               # Debezium connector configs & worker tuning
│   ├── prometheus/                  # Scrape configs + 3 mandatory alert rules
│   ├── alertmanager/                # Alert routing to control-plane-api webhook
│   └── grafana/                     # Datasource & 3 provisioned JSON dashboards
├── scripts/
│   ├── experiments/                 # Reproducible scripts for all 5 failure experiments
│   └── ci/                          # Scripts supporting the 16-phase CI/CD gate
└── .github/workflows/               # 16-phase CI/CD workflow definitions
```

---

## 4. End-to-End Data Flow & Idempotency Architecture

### 4.1 CDC Capture & Partition Ordering
1. `postgres-source` commits changes to `products`, `orders`, `order_items`, `price_changes`, `debezium_signal`, and `cdc_heartbeat`.
2. Debezium (`connect-1..3`) reads the WAL via `pgoutput` replication slot `debezium_retail_slot`, wraps each change in an Avro envelope (`before`, `after`, `op`, `ts_ms`, `source.lsn`, `source.txId`, `source.snapshot`), registers/validates the schema in Schema Registry, and produces to `cdc.public.<table>` keyed by Primary Key (`acks=all`, `RF=3`, `min.insync.replicas=2`).
3. Key-based Kafka partitioning guarantees strict per-PK ordering within each table topic.

### 4.2 Java 21 Sink Service (`cdc-sink`) Write Path
`cdc-sink` processes records in bounded micro-batches (`max.poll.records=500`, flush interval `1000 ms`) with `enable.auto.commit=false`:

```mermaid
flowchart TD
    POLL["Poll Kafka Batch\n(4 retail topics + heartbeat)"] --> DESER{"Avro Deserialize\n& Validate"}
    DESER -->|"Poison Pill / Corrupt"| DLQ["Produce to cdc.dlq\n+ Increment DLQ Metric"]
    DESER -->|"Valid Event"| BRONZE["1. Append to Iceberg Bronze\n(retail_bronze.table)"]
    BRONZE --> GUARD["2. Deduplicate Batch & Check Silver LSN Guard\n(Compare incoming source_lsn & op vs Silver state)"]
    GUARD -->|"Stale LSN / Snapshot behind Live"| SKIP["Skip Mutation\n(Increment skipped metric)"]
    GUARD -->|"Newer source_lsn"| SILVER["3. Atomic Iceberg v2 RowDelta\n(Position Delete old row + Write new Parquet row)"]
    DLQ & SKIP & SILVER --> COMMIT["4. Kafka commitSync()"]
```

#### LSN Guard & Incremental Snapshot Precedence Rules
Every row in `retail_silver.<table>` tracks `source_lsn` (`BIGINT`), `source_op` (`STRING`: `c`/`u`/`d`/`r`), `source_ts_ms` (`BIGINT`), `is_deleted` (`BOOLEAN`), and `deleted_at` (`TIMESTAMP`).
1. **Within-Batch Coalescing:** Events for the same PK within a micro-batch are ordered by `(source_lsn ASC, wal_sequence ASC)`. Live streaming ops (`c`/`u`/`d`) always supersede snapshot reads (`r`) if LSNs are equal or if the live event arrived at a newer LSN.
2. **Cross-Batch Silver LSN Guard:** Before committing Silver `RowDelta`, `cdc-sink` checks the existing Silver `source_lsn` for each affected PK (cached per partition/table and verified against the current Iceberg snapshot):
   - If `existing.source_lsn >= incoming.source_lsn`: **skip** (`skipped_duplicate_lsn` if equal; `skipped_snapshot_behind_live` if `op == 'r'` and live row exists). Target Silver state remains unchanged.
   - If `incoming.source_lsn > existing.source_lsn` (or PK not yet in Silver):
     - For `c`/`u`/`r`: write new Parquet row (`is_deleted = false`) and emit a v2 Position Delete for the old file+row offset (if an existing row was present).
     - For `d`: write soft-delete Parquet row (`is_deleted = true`, `deleted_at = event_ts`, `source_lsn = incoming.source_lsn`) + Position Delete of old row, preserving the delete LSN against future replays.
3. **Cross-Topic Tolerance:** Silver Iceberg tables enforce no cross-table foreign keys, preventing transient parent/child arrival skew between `orders`, `products`, `order_items`, and `price_changes` from failing batches.
4. **Failure Atomicity:** If MinIO or `iceberg-rest` fails mid-commit, Iceberg discards the uncommitted snapshot and Kafka offsets are **not** committed—causing `cdc-sink` to replay cleanly upon recovery without data loss or duplication.

---

## 5. High-Availability & Failover Mechanics

- **ZooKeeper (3 nodes):** Configured with `ZOOKEEPER_SERVERS` quorum (`2888:3888`). Losing 1 node keeps quorum (`2/3`) intact.
- **Kafka (3 brokers):** `default.replication.factor=3`, `min.insync.replicas=2`, `unclean.leader.election.enable=false`. Losing 1 broker triggers leader re-election within seconds with zero data loss.
- **Kafka Connect (3 workers):** Distributed `group.id=cdc-connect-cluster`, `connect.protocol=sessioned`, replication factor `3` on config/offset/status internal topics.
  - **Worker Crash Experiment (#2):** Killing `connect-1` triggers incremental cooperative rebalancing; `connect-2` or `connect-3` takes over the Debezium task from the last committed Kafka Connect offset topic.
  - **Control-Plane Failover:** `control-plane-api` configures an ordered list of Connect worker base URLs (`http://connect-1:8083,http://connect-2:8083,http://connect-3:8083`) and automatically retries against healthy workers if one worker is unreachable.

---

## 6. Control-Plane API & Cross-Cutting Architecture

### 6.1 Request Pipeline (`control-plane-api`)
Every HTTP request passes through an ordered Spring Boot filter/interceptor chain:
1. **`CorrelationIdFilter`:** Extracts or generates `X-Correlation-Id` (UUID), binds it to SLF4J MDC and a bounded per-request in-memory `RequestLogBuffer` (max 50 structured entries).
2. **`JwtAuthenticationFilter` (Spring Security OAuth2):** Validates RS256 signature, issuer, expiry, and required scopes (`cdc:read`, `cdc:write`, `cdc:admin`) against `oauth2-server` JWKS.
3. **`IdempotencyFilter`:** Applied to all `POST`/`PUT`/`PATCH`/`DELETE` endpoints. Requires `Idempotency-Key` header (Request ID). Computes SHA-256 hash of `(method, path, canonicalBody)` and stores state (`IN_PROGRESS` / `COMPLETED`) in `postgres-control-plane` (`idempotency_records` table, 24h TTL):
   - New key → executes request, persists status + serialized body, returns response.
   - Same key + same hash (`COMPLETED`) → replays stored status & body immediately (with `X-Idempotency-Replayed: true`).
   - Same key + different hash or `IN_PROGRESS` → returns `409 Conflict` using the uniform error envelope.
4. **`GlobalExceptionHandler` (`@RestControllerAdvice`):** Catches all `4xx`/`5xx` exceptions and emits the uniform JSON envelope:
   - `errorCode`, `message`, `logs` (bounded breadcrumb entries from `RequestLogBuffer`), `logsDump` (always-present redacted diagnostic summary scrubbed via `LogSanitizer` to strip `Authorization` headers, JWTs, passwords, and PII patterns).

### 6.2 Schema Evolution Architecture (Expand-and-Contract)
1. **Compatible Evolution (`BACKWARD` / `FULL`):**
   - Step A: Apply additive Iceberg schema change (`table.updateSchema().addColumn(...)` via `control-plane-api` / migration job).
   - Step B: Execute `ALTER TABLE ... ADD COLUMN ...` on `postgres-source`.
   - Step C: Debezium registers new Avro schema version; Schema Registry validates compatibility; `cdc-sink` reads new field seamlessly without restarting.
2. **Incompatible Evolution Verification:** Attempting a breaking change (e.g., dropping a non-defaulted required field under `BACKWARD`, or removing a field under `FORWARD` / `*_TRANSITIVE`) is rejected by Schema Registry (`409` Incompatible Schema), proving compatibility enforcement across `BACKWARD`, `FORWARD`, `FULL`, `NONE`, and `*_TRANSITIVE` modes.

---

## 7. Memory & JVM Sizing Architecture (≤ 8,192 MiB)

To stay comfortably inside the **7,296 MiB** configured sum on a 24 GB Mac (Colima), every JVM service uses explicit heap caps, `-XX:+ExitOnOutOfMemoryError`, and G1GC tuning (`-XX:+UseG1GC` with bounded metaspace `-XX:MaxMetaspaceSize`):

| Service | Container `mem_limit` | JVM / Engine Memory Tuning |
|---|---:|---|
| `zookeeper-1..3` (each) | 192 MiB | `JVMFLAGS="-Xms96m -Xmx128m"` |
| `kafka-1..3` (each) | 512 MiB | `KAFKA_HEAP_OPTS="-Xms256m -Xmx320m"` |
| `connect-1..3` (each) | 512 MiB | `KAFKA_HEAP_OPTS="-Xms256m -Xmx320m"` |
| `schema-registry` | 320 MiB | `SCHEMA_REGISTRY_HEAP_OPTS="-Xms128m -Xmx192m"` |
| `cdc-sink` | 512 MiB | `JAVA_OPTS="-Xms224m -Xmx320m -XX:MaxMetaspaceSize=96m"` |
| `control-plane-api` | 384 MiB | `JAVA_OPTS="-Xms160m -Xmx224m -XX:MaxMetaspaceSize=96m"` |
| `postgres-source` | 384 MiB | `shared_buffers=96MB`, `work_mem=4MB`, `max_connections=60` |
| `postgres-control-plane` | 256 MiB | `shared_buffers=64MB`, `work_mem=4MB`, `max_connections=50` |
| `minio` | 256 MiB | Single-node local volume `/data` |
| `iceberg-rest` | 256 MiB | `JAVA_OPTS="-Xms96m -Xmx160m"` |
| `oauth2-server` | 192 MiB | `JAVA_OPTS="-Xms64m -Xmx128m"` |
| `prometheus` | 384 MiB | `--storage.tsdb.retention.time=24h --storage.tsdb.retention.size=1GB` |
| `alertmanager` | 128 MiB | Native Go binary |
| `grafana` | 256 MiB | Provisioned dashboards, SQLite state |
| `postgres-exporter`, `kafka-exporter` (each) | 96 MiB | Native Go binaries |
| `traffic-generator` | 128 MiB | `JAVA_OPTS="-Xms48m -Xmx80m"` |
| **Total Ceiling (22 containers)** | **7,296 MiB** | **896 MiB headroom under 8,192 MiB limit** |
