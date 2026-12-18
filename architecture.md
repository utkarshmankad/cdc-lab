# System Architecture: `cdc-lab`

## 1. Architectural Overview
`cdc-lab` is organized into five cohesive planes running inside a single Docker Compose bridge network (`cdc-net`) on a 24 GB macOS host (Colima VM) within a **7,808 MiB** container memory ceiling (≤ 8,192 MiB budget).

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
        CLIENT -->|"Bearer JWT + Idempotency-Key"| API["control-plane-api\n(Spring Boot 4 / Java 21)"]
        API -->|"Validate JWKS"| OAUTH
        API -->|"State / Idempotency / Audit"| PGCP[("postgres-control-plane\nPostgreSQL 16 + Flyway")]
        API -->|"REST failover"| KC
        API -->|"Insert debezium_signal"| PGSRC
        API <-->|"Compatibility / Subjects"| SR
        DLQ -->|"DLQ indexer (metadata only)"| API
    end

    subgraph ObservabilityPlane["Observability Plane"]
        EXP["postgres-exporter & kafka-exporter"] --> PROM["prometheus"]
        KC & KAF & SINK & API & MINIO -->|"Metrics / JMX"| PROM
        PROM --> ALERT["alertmanager"]
        ALERT -->|"Webhook"| API
        PROM --> GRAF["grafana\n(3 Provisioned Dashboards)"]
        KUI["kafka-ui\n(read-only, profile ui)"] -->|"Browse"| KAF & SR & KC
    end
```

---

## 2. Technology Stack & Decisions

| Layer | Technology Choice | Version / Standard | Architectural Rationale |
|---|---|---|---|
| **Build & Monorepo** | Apache Maven (Multi-module) | Maven 3.9+, Java 21 LTS | Shared BOM/dependency alignment across `cdc-sink`, `control-plane-api`, `traffic-generator`, and `common-observability`; first-class Spotless, Checkstyle, SpotBugs+FindSecBugs, JaCoCo, and OpenAPI/Avro plugins for all 16 CI phases. |
| **Backend Language** | Java 21 LTS (Virtual Threads enabled where I/O-bound) | Eclipse Temurin 21 | Required by [specs.md](specs.md); provides modern records, sealed types, pattern matching, and compact G1GC memory footprints. |
| **Control-Plane Framework** | Spring Boot 4.x, latest OSS-supported GA release at M01 (exact pin in parent POM / `docker-compose.yml`, recorded in `plan.md`) | Spring Web, Security OAuth2 Resource Server, Data JPA, Actuator, Micrometer | Rapid production-grade REST API, native JWKS JWT validation, HikariCP, Flyway integration, and Prometheus `/actuator/prometheus`. |
| **Source & Control DB** | PostgreSQL 16 | `postgres:16-alpine` | Native `pgoutput` logical replication on `postgres-source`; isolated `postgres-control-plane` DB for Control-Plane state + Iceberg REST JDBC catalog metadata. |
| **CDC Engine** | Debezium PostgreSQL Connector | Debezium, latest supported GA release at M01 (exact pin in parent POM / `docker-compose.yml`, recorded in `plan.md`), compatible with the pinned Kafka Connect | Standard `pgoutput` streaming, signaling table (`debezium_signal`) for live incremental snapshots, and periodic `cdc_heartbeat` generation. |
| **Streaming & Schema** | Apache ZooKeeper (3x), Apache Kafka (3x), Confluent Schema Registry | Confluent Platform **7.x**, newest patch at M01, pinned by digest (7.x is the last line supporting ZooKeeper; CP 8 / Kafka 4 removed it). Unfixable CVEs in this line are handled only via time-boxed `.trivyignore.yaml` entries (≤ 90 days, [.github/ci-cd-rules.md §5.4](.github/ci-cd-rules.md)) | Satisfies HA requirements (3x ZK, 3x Kafka, 3x Connect) and full Schema Registry compatibility matrix (`BACKWARD`, `FORWARD`, `FULL`, `NONE`, `*_TRANSITIVE`). |
| **Target Lakehouse** | Apache Iceberg (v2) + Parquet + MinIO + Iceberg REST Catalog | Iceberg Java SDK latest supported GA release at M01 (exact pin in parent POM / `docker-compose.yml`, recorded in `plan.md`); MinIO pinned by digest to the last published community image | Only open-source columnar lakehouse that runs 100% locally in Docker Compose with ACID snapshots, row-level v2 deletes/upserts, field-ID schema evolution, and Medallion (`bronze`/`silver`) tables. |
| **Lakehouse Query Tool** | DuckDB CLI (on-demand) | `duckdb` pinned to a version whose `iceberg` extension supports Iceberg REST catalog attach **and** v2 positional delete files (1.1 does not; verify the exact pin in M01) | Zero persistent container memory overhead; verifies Parquet/Iceberg Silver tables directly in integration & experiment assertions. |
| **Auth Issuer** | `mock-oauth2-server` | `ghcr.io/navikt/mock-oauth2-server` | Ultra-lightweight (~192 MiB container) issuing standard RS256 OAuth2 client-credentials JWTs with `/jwks` discovery. |
| **Observability** | Prometheus + Alertmanager + Grafana + Exporters | Prometheus **3.13.7** (LTS), Alertmanager **0.35.1**, Grafana **12.4.17**, postgres-exporter **0.21.1**, kafka-exporter **1.12.0**, all pinned by digest (M10) | Metrics scraping, 3 mandatory SLO/health alert rules, webhook delivery, and 3 provisioned dashboards per [design.md](design.md). |

---

## 3. Repository & Maven Module Structure

```text
cdc-lab/
├── pom.xml                          # Parent POM: Java 21, shared plugins (Spotless, SpotBugs, JaCoCo)
├── docker-compose.yml               # 22 core containers + traffic-generator (profile `load`) + kafka-ui (profile `ui`); <= 8,192 MiB total mem_limit
├── .env.example                     # Safe template environment variables
├── modules/
│   ├── common-observability/        # ErrorResponse, CorrelationId, LogSanitizer, ring-buffer MDC appender
│   ├── cdc-sink/                    # Java 21 Kafka Avro consumer + Bronze/Silver Iceberg writer + DLQ
│   ├── control-plane-api/           # Spring Boot 4 REST API, OAuth2 JWT, Idempotency, Cursor pagination, Flyway
│   └── traffic-generator/           # Configurable retail load generator & schema/experiment CLI harness
├── infra/
│   ├── postgres-source/             # Init SQL (logical replication, retail DDL, signal & heartbeat tables)
│   ├── kafka-connect/               # Debezium connector configs & worker tuning
│   ├── prometheus/                  # Scrape configs + 3 mandatory alert rules and their promtool tests
│   ├── jmx-exporter/                # MBean-to-metric rules for ZooKeeper, Kafka, Connect and Schema Registry
│   ├── postgres-exporter/           # Custom query for the WAL each replication slot retains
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
2. Debezium (`connect-1..3`) reads the WAL via `pgoutput` replication slot `debezium_retail_slot`, wraps each change in an Avro envelope (`before`, `after`, `op`, `ts_ms`, `source.lsn`, `source.sequence`, `source.txId`, `source.snapshot`), registers/validates the schema in Schema Registry, and produces to `cdc.public.<table>` keyed by Primary Key (`topic.prefix=cdc`, `acks=all`, `RF=3`, `min.insync.replicas=2`).
   - Heartbeat rows are captured as ordinary change events on `cdc.public.cdc_heartbeat`; this is the "heartbeat topic" the sink consumes. Debezium's internal `__debezium-heartbeat.cdc` topic is not consumed by `cdc-sink`.
   - The connector config generated by `control-plane-api` always sets `tombstones.on.delete=false`, `publication.autocreate.mode=disabled` (the publication is pre-created), `signal.enabled.channels=source`, `signal.data.collection=public.debezium_signal` (with `public.debezium_signal` in `table.include.list`; verify the exact `signal.data.collection` format against the pinned Debezium version), and references the DB password only through a Kafka Connect config provider placeholder (`${env:...}` / `${file:...}`), never a literal.
   - `cdc-sink` subscribes to an explicit topic list (never a `cdc\..*` pattern) so it never consumes `cdc.dlq`.
3. Key-based Kafka partitioning guarantees strict per-PK ordering within each table topic.

### 4.2 Java 21 Sink Service (`cdc-sink`) Write Path
`cdc-sink` processes records in bounded micro-batches (`max.poll.records=500`, flush interval `1000 ms`) with `enable.auto.commit=false`:

```mermaid
flowchart TD
    POLL["Poll Kafka Batch\n(4 retail topics + heartbeat)"] --> DESER{"Avro Deserialize\n& Validate"}
    DESER -->|"Tombstone (null value)"| TOMB["Skip + Increment\ncdc_sink_tombstones_skipped_total"]
    DESER -->|"Poison Pill / Corrupt"| DLQ["Produce to cdc.dlq\n+ Increment DLQ Metric"]
    DESER -->|"Valid Event"| BRONZE["1. Append to Iceberg Bronze\n(retail_bronze.table)"]
    BRONZE --> GUARD["2. Deduplicate Batch & Check Silver LSN Guard\n(Compare stream position & op vs Silver state)"]
    GUARD -->|"Stale LSN / Snapshot behind Live"| SKIP["Skip Mutation\n(Increment skipped metric)"]
    GUARD -->|"Comes after the stored event"| SILVER["3. Atomic Iceberg v2 RowDelta\n(Position Delete old row + Write new Parquet row)"]
    TOMB & DLQ & SKIP & SILVER --> COMMIT["4. Kafka commitSync()"]
```

#### LSN Guard & Incremental Snapshot Precedence Rules
Every row in `retail_silver.<table>` tracks `source_lsn` (`BIGINT`), `source_commit_lsn` (`BIGINT`), `source_op` (`STRING`: `c`/`u`/`d`/`r`), `source_ts_ms` (`BIGINT`), `is_deleted` (`BOOLEAN`), and `deleted_at` (`TIMESTAMP`).

`source_commit_lsn` is the first element of Debezium's `source.sequence`: the end of the last transaction that was streamed before the event. Where it is empty (the initial snapshot, and the first transaction after it), the event's own LSN stands in. Debezium streams transactions in commit order, so this value never decreases within a key.

**"Comes after"** is defined for two events of the same primary key:

| Incoming | Stored | The incoming event comes after when |
|---|---|---|
| live (`c`/`u`/`d`) | live | `incoming.source_lsn > existing.source_lsn` |
| snapshot read (`r`) | snapshot read | `incoming.source_lsn > existing.source_lsn` |
| live | snapshot read | `incoming.source_commit_lsn >= existing.source_commit_lsn` |
| snapshot read | live | `incoming.source_commit_lsn > existing.source_commit_lsn` |

1. **Within-Batch Coalescing:** Events for the same PK within a micro-batch are reduced to the last one under the same comparison, so a batch leaves the same row as its events would one by one.
2. **Cross-Batch Silver Guard:** Before committing a Silver `RowDelta`, `cdc-sink` compares each change with the stored row of its PK (cached per table and verified against the current Iceberg snapshot):
   - If the PK is not yet in Silver, or the incoming event comes after the stored one:
     - For `c`/`u`/`r`: write new Parquet row (`is_deleted = false`) and emit a v2 Position Delete for the old file+row offset (if an existing row was present).
     - For `d`: write soft-delete Parquet row (`is_deleted = true`, `deleted_at = event_ts`, `source_lsn = incoming.source_lsn`) + Position Delete of old row, preserving the delete's position against future replays.
   - Otherwise: **skip**. The outcome is `skipped_snapshot_behind_live` for a snapshot read on a live row, and `skipped_duplicate_lsn` for everything else. Silver remains unchanged.
3. **Cross-Topic Tolerance:** Silver Iceberg tables enforce no cross-table foreign keys, preventing transient parent/child arrival skew between `orders`, `products`, `order_items`, and `price_changes` from failing batches.

> **Decision D16 — snapshot reads (amended 2026-12-12, M06, owner-approved):** An incremental-snapshot read (`r`) is treated like any other event: it is applied when it comes after the stored event and skipped otherwise. Debezium stamps snapshot chunks with the current stream position. With version 3.7.1 that position is only in `source.sequence`, because `source.lsn` is empty.
>
> The original decision compared `source_lsn` alone, on the premise that a read with a higher LSN can never be older. That premise is false for a transaction that is open while the snapshot reads the row: its write has a lower LSN than the read, but it commits and is streamed afterwards. The pure LSN rule dropped such writes; this was reproduced on the live stack ([M06 record](docs/m06-sink-silver.md)). Live events and snapshot reads are therefore compared by commit order.

4. **Failure Atomicity:** If MinIO or `iceberg-rest` fails mid-commit, Iceberg discards the uncommitted snapshot and Kafka offsets are **not** committed—causing `cdc-sink` to replay cleanly upon recovery without data loss or duplication.

#### Table Maintenance
Every micro-batch adds data files, position-delete files, a snapshot and a metadata file to each table it changes. `cdc-sink` cleans up behind itself:

- **When:** after a batch whose offsets are committed, the sink looks at one table. It maintains the table once 100 files have been added since the last time (`CDC_SINK_COMPACTION_MIN_FILES`), at most every 30 s per table. After a run that took *t*, every table rests for 5 *t*, so maintenance gets at most about a sixth of the time. If several tables are due, the one that has grown most goes first, so none is starved.
- **Compaction:** files with deletes and small files (below 1 MiB) are merged into files of up to 16 MiB, per partition, in one `RewriteFiles` commit. Clean files between the two sizes are merged once 16 have piled up.
- **Expiry:** snapshots older than 5 minutes are dropped (`CDC_SINK_SNAPSHOT_MAX_AGE_MS`), together with the files only they need. At least 10 stay. A table that is no longer written keeps the files of its last minutes until the next run.
- **Failure:** a failed run is counted (`cdc_sink_maintenance_failures_total`) and tried again. It never affects a batch.

> **Decision D17 — the sink maintains its own tables (owner-approved, 2026-12-12, incident #16):** maintenance runs on the thread that writes the tables. A separate job would commit concurrently: every compaction would invalidate the row positions the sink remembers, and its next batch would fail validation and be retried. A second JVM would also not fit the memory budget. The price is a pause of up to a few seconds between two batches.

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
3. **`IdempotencyFilter`:** Applied to all `POST`/`PUT`/`PATCH`/`DELETE` endpoints except the Alertmanager webhook (see below). Requires `Idempotency-Key` header (Request ID). Keys are scoped per authenticated client: the record key is `(client_id from the JWT, Idempotency-Key)`, so one client can never replay or block another client's request. Computes SHA-256 hash of `(method, path, canonicalBody)` and stores state (`IN_PROGRESS` / `COMPLETED`) in `postgres-control-plane` (`idempotency_records` table, 24h TTL):
   - New key → executes request, persists status + serialized body, returns response.
   - Same key + same hash (`COMPLETED`) → replays stored status & body immediately (with `X-Idempotency-Replayed: true`).
   - Same key + different hash or `IN_PROGRESS` → returns `409 Conflict` using the uniform error envelope.
   - **Webhook exception:** `POST /api/v1/alerts/webhook` bypasses `JwtAuthenticationFilter` and `IdempotencyFilter`; it is served by a separate `SecurityFilterChain` without the OAuth2 resource server, and `AlertWebhookVerifier` instead checks the `Authorization: WebhookSecret <secret>` shared secret (constant-time) and deduplicates on a hash of `groupKey` + `status` + each alert's `fingerprint`/`startsAt` (AGENTS.md §3.3 exception).
4. **`GlobalExceptionHandler` (`@RestControllerAdvice`):** Catches all `4xx`/`5xx` exceptions and emits the uniform JSON envelope:
   - `errorCode`, `message`, `logs` (bounded breadcrumb entries from `RequestLogBuffer`), `logsDump` (always-present redacted diagnostic summary scrubbed via `LogSanitizer` to strip `Authorization` headers, JWTs, passwords, and PII patterns).

### 6.2 Schema Evolution Architecture (Expand-and-Contract)
1. **Compatible Evolution (`BACKWARD` / `FULL`):**
   - Step A: Apply additive Iceberg schema change (`table.updateSchema().addColumn(...)`) with the `traffic-generator schema-evolve` CLI, which talks to `iceberg-rest` (the REST catalog server writes the new metadata file using its own `iceberg_rest_catalog` MinIO account). `control-plane-api` has no Iceberg access.
   - Pre-check: The same CLI reads the registered schema from Schema Registry, adds the optional column, and submits the result to `POST /api/v1/schemas/{subject}/compatibility-check` as client `cdc-operator`. Anything but a positive verdict ends the run before the source is touched.
   - Step B: Execute `ALTER TABLE ... ADD COLUMN ...` on `postgres-source` as `schema_evolver`. The statement waits at most 300 ms for its lock and then tries again, because every writer queues behind it while it waits.
   - Step C: Debezium registers new Avro schema version; Schema Registry validates compatibility; `cdc-sink` reads new field seamlessly without restarting.
2. **Incompatible Evolution Verification:** A candidate breaking schema (e.g., dropping a non-defaulted required field under `BACKWARD`, or removing a field under `FORWARD` / `*_TRANSITIVE`) is submitted to `POST /api/v1/schemas/{subject}/compatibility-check`, which calls Schema Registry's compatibility API and returns `422 SCHEMA_INCOMPATIBLE`, proving enforcement across `BACKWARD`, `FORWARD`, `FULL`, `NONE`, and `*_TRANSITIVE` modes.
   - Breaking DDL is never applied to the live source in experiments: Schema Registry would reject Debezium's registration with its native `409`, and the connector task would move to `FAILED` (triggering `CdcConnectorDown`; see [debugging.md Runbook E](debugging.md)).

---

## 7. Memory & JVM Sizing Architecture (≤ 8,192 MiB)

To stay comfortably inside the **7,808 MiB** configured sum on a 24 GB Mac (Colima), **every** JVM container declares all four mandatory flags — `-Xms`, `-Xmx`, `-XX:MaxMetaspaceSize`, `-XX:+ExitOnOutOfMemoryError` — plus `-XX:+UseG1GC`, exactly as listed below (enforced by Phase 3 `compose-budget.sh`). Confluent images take heap flags via `*_HEAP_OPTS` and the remaining flags via `*_JVM_PERFORMANCE_OPTS` (`KAFKA_*` for ZooKeeper, Kafka, and Connect; `SCHEMA_REGISTRY_*` for Schema Registry); all other Java images use `JAVA_OPTS` (or the image's documented equivalent).

The Prometheus JMX exporter runs as an in-process `-javaagent` (no extra container) on the JVMs that lack a native Prometheus endpoint (`zookeeper-1..3`, `kafka-1..3`, `connect-1..3`, `schema-registry`). The jar ships in the Confluent images; the rules are in `infra/jmx-exporter/`. Its footprint is inside each container's `mem_limit` and covered by the heap/metaspace values below. ZooKeeper's own `PrometheusMetricsProvider` is not used, because the Confluent image does not contain it (M10).

| Service | Container `mem_limit` | JVM / Engine Memory Tuning |
|---|---:|---|
| `zookeeper-1..3` (each) | 192 MiB | `-Xms96m -Xmx128m -XX:MaxMetaspaceSize=32m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC` |
| `kafka-1..3` (each) | 512 MiB | `-Xms256m -Xmx320m -XX:MaxMetaspaceSize=64m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC` |
| `connect-1..3` (each) | 512 MiB | `-Xms256m -Xmx256m -XX:MaxMetaspaceSize=96m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC`, and `MALLOC_ARENA_MAX=2` in the environment (Debezium + Avro converter classes need the larger metaspace; the task owner needs about 230 MiB beside the heap) |
| `schema-registry` | 320 MiB | `-Xms128m -Xmx192m -XX:MaxMetaspaceSize=64m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC` |
| `cdc-sink` | 512 MiB | `-Xms192m -Xmx256m -XX:MaxMetaspaceSize=96m -XX:ReservedCodeCacheSize=48m -XX:MaxDirectMemorySize=32m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC -Diceberg.worker.num-threads=2` |
| `control-plane-api` | 384 MiB | `-Xms160m -Xmx224m -XX:MaxMetaspaceSize=96m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC` |
| `postgres-source` | 384 MiB | `shared_buffers=96MB`, `work_mem=4MB`, `max_connections=60` |
| `postgres-control-plane` | 256 MiB | `shared_buffers=64MB`, `work_mem=4MB`, `max_connections=50` |
| `minio` | 256 MiB | Single-node local volume `/data`; image pinned by digest (community distribution is no longer actively published; re-verify on each pin bump) |
| `iceberg-rest` | 256 MiB | `-Xms96m -Xmx160m -XX:MaxMetaspaceSize=64m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC` |
| `oauth2-server` | 192 MiB | `-Xms64m -Xmx112m -XX:MaxMetaspaceSize=48m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC` |
| `prometheus` | 384 MiB | `--storage.tsdb.retention.time=24h --storage.tsdb.retention.size=1GB` |
| `alertmanager` | 128 MiB | Native Go binary |
| `grafana` | 256 MiB | Provisioned dashboards, SQLite state |
| `postgres-exporter`, `kafka-exporter` (each) | 96 MiB | Native Go binaries |
| `traffic-generator` (profile `load`) | 128 MiB | `-Xms48m -Xmx80m -XX:MaxMetaspaceSize=32m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC` |
| `minio-bootstrap` (one-shot) | 160 MiB | `GOMEMLIMIT=96MiB`. `mc` needs about 112 MiB on a cold page cache, 35 MiB of it the binary itself (M17) |
| `kafka-ui` (profile `ui`) | 512 MiB | `-Xms96m -Xmx192m -XX:MaxMetaspaceSize=128m -XX:MaxDirectMemorySize=64m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC` |
| **Total Ceiling (22 core + `traffic-generator` and `kafka-ui` on-demand)** | **7,808 MiB** (7,168 MiB core) | **384 MiB headroom under 8,192 MiB limit** with the `load` and `ui` profiles active |

**TLS stack** (`docker-compose.tls.yml`, [security.md §1.1](security.md)): the limits stay the same. The one-shot `kafka-access` adds 192 MiB while it runs, so all services in all profiles add up to 8,160 MiB including the 160 MiB of `minio-bootstrap`. Only these settings differ:

| Service | JVM / Engine Memory Tuning on the TLS stack |
|---|---|
| `zookeeper-1..3` | `-Xms64m -Xmx96m -XX:MaxMetaspaceSize=32m -XX:MaxDirectMemorySize=24m -XX:+ExitOnOutOfMemoryError -XX:+UseSerialGC`, `MALLOC_ARENA_MAX=2` |
| `kafka-1..3` | `-Xms256m -Xmx256m`, the other flags as above, `MALLOC_ARENA_MAX=2` |
| `schema-registry` | As above, with `MALLOC_ARENA_MAX=2` |
| `kafka-access` (one-shot, 192 MiB) | `-Xms32m -Xmx64m -XX:MaxMetaspaceSize=64m -XX:+ExitOnOutOfMemoryError -XX:+UseSerialGC` |

---

## 8. Architecture Change Log

### 2026-12-11 — Supported Spring Boot 4 baseline (M01 / M07)
- **Decision:** The repository owner approved moving the Control-Plane framework and parent dependency BOM from Spring Boot 3.x to an OSS-supported Spring Boot 4.x release before M01 implementation. M01 records the exact verified GA pin in its parent POM and plan entry; 4.2.0 is the current candidate, not an implementation claim.
- **Rationale:** [Spring Boot 3.5.16](https://spring.io/blog/2026/06/25/spring-boot-3-5-16-available-now/) was the final OSS release of the 3.5 generation. A supported 4.x baseline resolves the previous requirement to select a supported 3.x release without assuming commercial support.
- **Compatibility:** [Spring Boot 4.2 system requirements](https://docs.spring.io/spring-boot/4.2/system-requirements.html) permit Java 21 and Maven 3.9+. Follow the [Boot 4 migration guide](https://github.com/spring-projects/spring-boot/wiki/Spring-Boot-4.0-Migration-Guide) for modular starters, Spring Framework 7, Servlet 6.1 and Jackson 3. Align JUnit Jupiter with the selected BOM. Verify the existing error-envelope serialization contract in M01 and API behavior in M07.
- **Impact:** M01 must verify BOM compatibility with the pinned CDC and Iceberg dependencies; M07 implements the API using Boot 4. The Java 21 runtime, HA topology, memory ceilings, REST behavior, authentication requirements, and quality gates remain required.
- **Scope:** Documentation prerequisite only; M01 and M07 remain PENDING. Implementation and runtime verification belong to those milestones.
- **PR:** [PR #4](https://github.com/utkarshmankad/cdc-lab/pull/4).

### 2026-12-12 — M01 build and shared observability baseline
- **Decision:** Implement the approved Boot 4 baseline with Spring Boot BOM **4.2.0**, Iceberg BOM **1.12.0**, Java **21**, and Maven wrapper **3.10.3** (wrapper generator 3.3.4, SHA-256-pinned distribution). The resolved BOM supplies Jackson **3.1.8**, JUnit Jupiter **6.1.3**, Logback **1.6.6**, and Micrometer **1.18.0**. Clean Java 21 compilation with `-Werror`, real Jackson serialization, and concurrent Logback integration tests validate this module's compatibility.
- **CDC compatibility baseline:** [Debezium 3.7.1.Final](https://debezium.io/releases/3.7/) is the latest stable connector release at selection, supports Java 17+ and Kafka Connect 3.1+, and lists PostgreSQL 16. [Confluent Platform 7.9.11](https://docs.confluent.io/platform/7.9/release-notes/index.html) is the latest 7.x patch, based on Kafka 3.9. These form the M02/M03 image baseline; each image digest, actual connector installation, and failover behavior must be verified in those milestones. The connector runs in its own worker process, separate from Boot's dependency classpath.
- **Lakehouse compatibility baseline:** The Iceberg 1.12.0 BOM resolves alongside Boot 4.2.0. [DuckDB 2.0.1](https://github.com/duckdb/duckdb/releases/tag/v2.0.1) was downloaded with its published SHA-256 verified; its signed core Iceberg extension **f979b5b28a** loaded successfully. The [2.0 catalog documentation](https://duckdb.org/docs/2.0/core_extensions/iceberg/catalogs) and [write documentation](https://duckdb.org/docs/2.0/core_extensions/iceberg/writing_to_iceberg) document REST catalog access and v2 positional deletes. This establishes the query-tool pin, not an end-to-end lakehouse test: M04/M06 must test the actual catalog/MinIO and delete-file path. The last published community MinIO image digest is verified when Compose introduces it in M04.
- **Request lifecycle:** `common-observability` is a library. A bounded, request-owned buffer holds the last 50 sanitized entries; a synchronous Logback appender captures only the active scope. Closing restores nested MDC and removes thread-local state. Explicit context propagation is required across threads. Immutable error records enforce one correlation ID and the four-field JSON envelope. Shared text redaction and bounded diagnostics protect both the ring buffer and console layout. No HTTP filter or future service is claimed implemented.
- **Quality gates:** Exact plugin pins live in the parent POM. SpotBugs Low tightens the required Medium baseline and includes all FindSecBugs SECURITY patterns without exclusions. Unit and real integration coverage are merged; each code module must meet 80% line and branch. M01 has 100% of both. No containers are added, so HA counts and the memory budget are unaffected.
- **Approved license decision:** The owner approved using Logback 1.6.6 under its [alternative EPL-2.0 license](https://logback.qos.ch/license.html). Trivy reports the optional LGPL-2.1-only license separately. Phase 11 now joins those findings to the resolved package inventory and permits only the two named Logback 1.6.6 artifacts at the two M01 manifest paths, until **2027-03-11**. Missing/ambiguous versions, other packages/licenses/paths, expiry, and all vulnerability findings still fail. Regression tests enforce those limits. `.github/ci-cd-rules.md` records this approved clarification; no global license exclusion is introduced.
- **Operational impact:** See [M01 usage and diagnostic record](docs/m01-observability.md). The owner reviews and merges the milestone PR after CI; later milestones consume this library and the recorded baselines.

**PR:** [PR #6](https://github.com/utkarshmankad/cdc-lab/pull/6).

### 2026-12-12 — M02 HA Kafka layer and staged Connect topology rule
- **Decision:** Implement the streaming layer with Confluent Platform **7.9.11**. It is the newest 7.x patch: no 7.9.12 tag exists on Docker Hub at selection. Each image is pinned by its multi-arch index digest:
  - `cp-zookeeper@sha256:b0ea0b15…31b5`
  - `cp-kafka@sha256:f7a89f29…0305`
  - `cp-schema-registry@sha256:559d7ad1…597e`

  The full digests are in `docker-compose.yml`. Memory limits and JVM flags are exactly those of §7. Kafka safety settings follow §5 and specs.md §3.2. No host ports are published, and the `cdc-net` network and container names are fixed.
- **Owner-approved gate clarification:** Phase 3 previously required three `connect-N` services in every Compose file. Connect is delivered by M03, so M02 could never pass. The owner chose a marker-keyed rule.
  - ZooKeeper ×3, Kafka ×3, the budget, the Kafka safety settings and the JVM bounds apply from M02.
  - Connect ×3 is required once `infra/kafka-connect/Dockerfile` exists, or once any `connect-N` service is declared. A partial tier always fails.
  - Phase 1 treats that Dockerfile as a one-way marker.

  The HA topology lock in AGENTS.md §3.1 is unchanged: no replica count is lowered, and the Connect requirement only starts when the Connect tier is introduced.
- **Health design:** readiness checks avoid a second JVM in memory-capped containers.
  - ZooKeeper must report `srvr` mode leader or follower.
  - Each broker must answer a raw `ApiVersions` request.
  - Schema Registry must return 200 for `/subjects`.

  `scripts/ci/stack-health.sh` runs its JVM tools in a short-lived container from the broker image on `cdc-net`.
- **Deferred:** the JMX exporter agent and the ZooKeeper Prometheus metrics provider are configured with Prometheus in M10.
- **Impact:** the configured total is 2,432 MiB, well within the 8,192 MiB ceiling. Losing one broker kept an `acks=all` produce/consume round trip lossless, and so did losing one ZooKeeper node and one broker together. Evidence: [M02 HA Kafka record](docs/m02-kafka-ha.md).

### 2026-12-12 — M03 source database, Kafka Connect ×3 and Debezium
- **Decision:** add `postgres-source` (`postgres:16-alpine` 16.16, digest-pinned) and `connect-1..3`. The workers run a project image built from `infra/kafka-connect/Dockerfile`:
  - base `confluentinc/cp-kafka-connect:7.9.11`, digest-pinned;
  - **Debezium PostgreSQL 3.7.1.Final**, the latest stable release, SHA-256-verified against Maven Central;
  - the base image's Confluent Avro converter 7.9.11, jar SHA-256-pinned.

  Memory limits and JVM flags follow §7. The configured total is 4,352 MiB across 11 services, and Phase 3 now enforces Connect ×3.
- **Connect configuration:**
  - §5 settings: `group.id=cdc-connect-cluster`, `connect.protocol=sessioned`, and internal topics with RF 3 and `min.insync.replicas=2` (KIP-605 per-topic settings).
  - Secrets: `EnvVarConfigProvider`, with an allowlist that admits only `CDC_SOURCE_DB_PASSWORD`.
  - Failover tuning: `scheduled.rebalance.max.delay.ms=10000` and `offset.flush.interval.ms=10000`. With the Kafka defaults (300 s and 60 s), a killed worker's task stayed unassigned for 5 minutes, and an early crash re-ran the initial snapshot. Both diagnoses are recorded in [docs/m03-source-connect.md](docs/m03-source-connect.md). Measured failover is now 13–22 s, within the 30 s of testing.md §8.
- **Heartbeat under least privilege:** security.md §4 grants `debezium_replicator` only `INSERT, UPDATE` on `cdc_heartbeat`. To honour it:
  - `heartbeat.action.query` is `UPDATE public.cdc_heartbeat SET ts = now(), seq = txid_current()`, which reads no column;
  - `snapshot.include.collection.list` leaves out `cdc_heartbeat`, because a snapshot would need `SELECT`. Heartbeat changes still stream from the WAL.

  No privilege beyond security.md was granted. The only additions are `USAGE` on `wal_ballast_id_seq` for `traffic_gen_user`, which its `INSERT` grant needs for `BIGSERIAL`, and revoking PUBLIC's `CONNECT` on `retail` and `postgres` as hardening.
- **Phase 12 image hardening (no gate relaxed):** the stock Confluent image had 69 HIGH/CRITICAL findings with a fix available. The build therefore:
  - applies UBI 8 OS updates;
  - removes Confluent components that a Connect worker never loads (Control Center, ACL, telemetry, monitoring interceptors, REST utils, Schema Registry server);
  - replaces Guava 32.0.1 in the Avro converter plugin with SHA-256-verified 33.8.0-jre and failureaccess 1.0.3;
  - uninstalls `pip`, whose vendored libraries were flagged.

  The result has 0 such findings, with no `.trivyignore.yaml` entries. The trade-off is that the OS layer depends on the build date; the base stays digest-pinned, and Phase 12 rescans every build.
- **Health design:** `stack-health.sh` gains three checks: Connect group membership through a stdlib Kafka-protocol probe (`kafka-consumer-groups` rejects `connect` groups), the Debezium plugin on each worker, and a logical-replication login on the source. Healthchecks still start no second JVM; the Connect workers use the Kafka 3.9 `GET /health` endpoint.
- **Impact:** a connector registered by hand streams the 4 retail tables and the heartbeat as Avro to `cdc.public.*`, with registered subjects. `docker kill connect-1` moves the task to a surviving worker in about 20 s with no loss. M07 replaces hand registration with the control-plane API. Evidence: [M03 record](docs/m03-source-connect.md).

**PR:** [PR #8](https://github.com/utkarshmankad/cdc-lab/pull/8).

### 2026-12-12 — M04 lakehouse storage tier and bootstrap (owner decisions)
- **Decisions approved by the owner in the M04 run:**
  1. The Postgres role of the Iceberg JDBC catalog is `iceberg_catalog_user`, as in security.md §4; `iceberg_rest_catalog` stays the MinIO account. The plan.md M04.1 wording was a typo.
  2. **MinIO image source.** Upstream MinIO OSS is archived and its images can no longer be pulled anonymously (dl.min.io 410 Gone, the Docker Hub repository removed, quay.io requires auth). cdc-lab therefore uses Chainguard's maintained, CVE-patched builds `cgr.dev/chainguard/minio` and `minio-client`, pinned by digest. This supersedes "pinned by digest to the last published community image" in §2 and §7. The free tier publishes only `:latest`, so pins may need bumping when old digests expire.
  3. **`iceberg-rest`** is a project image (`infra/iceberg-rest/Dockerfile`) running Apache Iceberg **1.12.0** `RESTCatalogServer` with `JdbcCatalog` on `postgres-control-plane/iceberg_catalog` and `S3FileIO`. It matches the sink's Iceberg BOM. The jars are resolved with strict Maven checksums onto a digest-pinned Temurin 21 JRE, and the server runs as non-root.
  4. One time-boxed trivy suppression, for CVE-2026-102554, scoped to `iceberg-bundled-guava-1.12.0.jar`. That jar is Guava 33.7.1 relocated by the newest Iceberg release; the CVE needs Java deserialization of untrusted streams, which cdc-lab never does. The entry expires 2027-03-12.
  5. License exceptions: the Logback EPL-2.0 selection is extended to `modules/cdc-sink/pom.xml`, and the Jakarta Servlet API 6.0.0 EPL-2.0 selection applies to `infra/iceberg-rest/pom.xml` only. Both are exact, version-scoped and expiring.
- **Security findings fixed:** the upstream REST server logs `jdbc.password` and `s3.secret-access-key` at INFO on start-up. The image pins that logger at WARN, and an integration test asserts that no secret appears in the logs. Clients receive no vended object-store credentials.
- **Layout:** `cdc-sink`'s `LakehouseTables` and `LakehouseBootstrap` create database.md §3 exactly: 10 format-v2 tables with explicit sequential field IDs, partition specs, identifier fields and merge-on-read Silver. The bootstrap is idempotent and verifies existing tables strictly, allowing additive columns and nothing else.
- **Impact:** the configured total is 5,248 MiB across 15 services. Phase 11 now also resolves `infra/*/pom.xml` before scanning. Evidence and Tentative RCAs: [M04 record](docs/m04-iceberg-lakehouse.md).

**PR:** [PR #9](https://github.com/utkarshmankad/cdc-lab/pull/9).

### 2026-12-12 — M07 control-plane database foundation (in progress)

The API uses the existing control_plane database on postgres-control-plane. A separate cp_flyway role creates the seven domain tables and indexes in database.md §4. Explicit grants give cp_app_user DML on those tables only, keeping Flyway history and catalog data outside its permissions. The two roles add no containers or memory reservations. The new initialization script runs after catalog setup. For an existing M04 volume, set both new passwords in .env, recreate the database container with its volume intact and run the new role script once before migrating.

The isolated PostgreSQL 16.16 check applied the baseline SQL directly and verified schema privileges, database isolation, client-scoped keys and 24-hour retention. Flyway application startup and the API acceptance checks remain pending. No PR has been opened.

### 2026-12-12 — M07 API runtime and contracts

Spring Boot 4 runs on Java 21 with a 384 MiB limit. The 192 MiB local OAuth server issues short-lived reader, operator and admin tokens. The API validates RS256 via JWKS, issuer, audience, lifetime, client, role and scope. Both host ports bind to loopback. Compose now reserves 5,824 MiB across 17 services.

Flyway applies the baseline with the migration role. The runtime role reads sources in descending creation-time and UUID order using authenticated cursors. The shared error handler uses the bounded, sanitized request buffer. PostgreSQL stores client-scoped idempotency claims for 24 hours with hourly cleanup. M08 will use these claims for lifecycle mutations.

The owner approved activating Phase 8 OpenAPI parity and full error-code equality in M07 and adding all seven endpoint-based Avro modes in M09. See the [verification and operating notes](docs/m07-control-plane.md).

### 2026-12-12 — M07 dependency review

The owner selected EPL-2.0 for Logback classic and core 1.6.6 in the API module and Jakarta Annotation API 3.0.0 in the API and parent POMs. Phase 11 requires a fresh review on 2027-03-11 or a version change. The API image scan reported zero fixable high or critical vulnerabilities in Alpine and the packaged application.

M07 implementation and verification are recorded in [PR #10](https://github.com/utkarshmankad/cdc-lab/pull/10).

### 2026-12-12 — M05 `cdc-sink` Bronze path, DLQ and offset discipline
- **Decision:** `cdc-sink` runs as one plain Java 21 process with a single-threaded poll, process and commit loop. It follows §4.2 up to the Bronze step; M06 adds Silver.
  - A micro-batch closes at 500 records or 1,000 ms after its first records. Each table gets one Parquet file and one Iceberg commit per batch.
  - `commitSync` runs only after the Iceberg commits and the DLQ acknowledgements. Any failure that is not a poison pill rewinds the batch and retries with backoff, so Bronze is at-least-once.
  - The consumer never creates topics: Debezium owns their partition count.
- **DLQ contract:** metadata travels in `cdc.dlq.*` headers (source coordinates, error class, sanitized reason, correlation ID, time) beside the original bytes, cut to 64 KiB. The M09 indexer reads only the headers. The sink creates `cdc.dlq` with RF 3 and `min.insync.replicas=2`.
- **Avro decoding:** the sink decodes the Confluent wire format itself and reads schemas over the Schema Registry REST API, so no Confluent library is linked.
- **Dependency overrides, no suppression:** Parquet 1.18.2 runs with Iceberg 1.12.0, which is built against 1.17.1, because 1.17.1 shades a Jackson with fixed HIGH findings. lz4-java 1.11.4, snappy-java 1.1.10.9 and commons-configuration2 2.15.1 are overridden for the same reason. `SinkBronzeIT` verifies the combination; review the overrides at each Iceberg upgrade.
- **Image:** `modules/cdc-sink/Dockerfile` copies the packaged jar and `target/lib`, so Phase 12 scans exactly what Phase 5 built. JVM flags and the 512 MiB limit are those of §7.
- **Impact:** the configured total is 6,336 MiB across 18 services, including the M07 API and token issuer. Evidence and Tentative RCAs: [M05 record](docs/m05-sink-bronze-dlq.md).

**PR:** [PR #11](https://github.com/utkarshmankad/cdc-lab/pull/11).

### 2026-12-12 — M08 source lifecycle

The API owns registration, status, pause, resume and intentional deregistration. A validated request selects published tables and a slot. The API derives all other connector settings from the packaged M03 template and fixes Avro conversion to the lab registry. Only the worker resolves the environment placeholder. The API tries the three configured Connect workers on transport failure. It never follows redirects or takes worker addresses from requests.

The owner approved exclusive active slot names because the lab has a single PostgreSQL source cluster and dropping a shared slot would discard another source's WAL. Migration V2 enforces this across concurrent registrations. The API rejects existing unmanaged slots with 409. Existing deployments must reconcile duplicates and hand-managed connectors before reuse. There is no automatic adoption or cleanup of those slots.

Lifecycle operations serialize changes with a control-plane row lock. Registration returns UNASSIGNED. Fetching the source observes Connect and updates the stored status. Pause and resume require RUNNING and PAUSED respectively and wait for the target state. A delete requires cdc:admin, removes the connector, waits for an inactive pgoutput slot on the configured retail database, releases it as cp_slot_admin and soft-deletes the row. Successful mutations and audit entries commit together. Failed domain operations roll back and record a separate failure event. External side effects cannot roll back with PostgreSQL. If a worker response is lost, inspect Connect, the slot and the audit trail before retrying. An absent slot needs no further release. A missing connector requires operator reconciliation because its offsets cannot be verified.

The existing API service receives the slot-admin credential. There is no new service or memory reservation. The 18 services configured at M05 total 6,336 MiB.

### 2026-12-12 — M08 source offsets on deregistration

The owner approved clearing the managed connector's source offsets only during intentional admin deletion. A live re-registration showed that an old source offset can reference WAL no longer retained after a slot drop. Before connector removal, verify the worker configuration against the registered lab source, stop it, wait for STOPPED with zero tasks, request the connector-specific offset reset and verify an empty offsets list. Abort on mismatch, timeout or remaining offsets. Only then remove the connector and release its slot. Re-registration starts a fresh initial snapshot and can emit previously seen rows. The sink consumer group's offsets remain unchanged.

Both M08 decisions and their verification are included in [PR #12](https://github.com/utkarshmankad/cdc-lab/pull/12).

### 2026-12-12 — M06 Silver path and amended LSN guard (owner decision)
- **Decision approved by the owner in the M06 run:** D16 is amended. A live event and a snapshot read of the same row are ordered by commit LSN; two events of the same kind stay ordered by `source_lsn`. Rules and rationale are in §4.2.
  - **Rejected:** letting snapshot reads only fill missing keys, because a re-snapshot could then not repair a row. Keeping the pure LSN rule, because it loses updates.
  - **Clarification:** Debezium does not expose an event's own commit LSN. The value it sends is the end of the previously streamed transaction, which gives the same order.
- **Layout:** all five Silver tables gain the required guard column `source_commit_lsn`. M04 tables have no such column, so the sink refuses to start on them. Recreate an existing local lakehouse with `docker compose down -v`.
- **Snapshot positions:** for `r` events without `source.lsn`, the sink takes the LSN from `source.sequence`. M05 sent every incremental snapshot read to the DLQ.
- **Writer:** each batch and table makes one validated `RowDelta` with position deletes. The guard reads an in-memory index of row positions, built from exactly the snapshot the commit is validated against, so a concurrent writer causes a retry and never a lost or duplicate row. The index holds 100,000 rows per table (`CDC_SINK_SILVER_INDEX_MAX_KEYS`); beyond that, unknown keys are looked up in the table.
- **Poison pills:** an event whose row does not fit its Silver table goes to the DLQ before either layer is written, as Runbook E describes.
- **Impact:** no new service, memory limit or JVM flag changes. `hadoop-mapreduce-client-core` moves to the runtime classpath because the sink now reads Parquet. Evidence and Tentative RCAs: [M06 record](docs/m06-sink-silver.md).

**PR:** [PR #13](https://github.com/utkarshmankad/cdc-lab/pull/13).

### 2026-12-12 — M09 control-plane operations

- The owner approved null-only snapshot filters. A write-scoped request locks the source row, checks RUNNING state and the registered retail table subset, records REQUESTED and writes an incremental execute-snapshot signal with cp_signal_writer. It never sends client SQL. There is no completion feed yet. History reports the persisted status and does not infer completion from signal insertion. Source and control-plane writes are separate PostgreSQL transactions. After an ambiguous failure, reconcile the signal ID before resubmitting.
- Experiments record intent and results only. The owner approved POST and PATCH alongside GET, with an EXPERIMENT_NOT_FOUND response for unknown IDs. Experiment scripts own the actual disruptions. The API accepts only the five defined experiment types and numeric metric summaries.
- Schema Registry checks use the subject mode or global fallback. Transitive checks target all versions. The owner approved corrected reader/writer test cases for BACKWARD and FORWARD. Only an admin can select NONE. The check route never registers candidates.
- A Kafka consumer in control-plane-dlq-indexer reads cdc.dlq metadata headers and stores the original topic, partition, offset and sanitized diagnostics. It commits only after the batch is indexed. Unique Kafka coordinates make replay safe. Missing required headers prevent the batch from advancing and require inspection of the producer.
- Alertmanager uses http://control-plane-api:8086/api/v1/alerts/webhook inside cdc-net. This extra Tomcat listener has no host port mapping. The separate chain accepts only the webhook POST with a constant-time secret check and rejects delivery on the host-facing API port. Sorted alert identities make retries independent of array order. The database stores a separate row per alert so grouped deliveries remain searchable.
- The existing API container retains its 384 MiB limit and JVM settings. No new Compose services are required. The V1 tables and cursor indexes already cover these operations.

[PR #14](https://github.com/utkarshmankad/cdc-lab/pull/14) tracks M09. Compose verification with the M06 sink from PR #13 confirmed incremental delivery for reads without a source LSN. The M05 sink routes those reads to the DLQ.

### 2026-12-12 — M10 Prometheus, alerts, Alertmanager and Grafana
- **Decision:** five containers complete the 22 core containers. Images are pinned by digest: Prometheus 3.13.7, the supported LTS line; Grafana 12.4.17, the last minor of version 12; and the current Alertmanager, postgres-exporter and kafka-exporter. Alertmanager has no LTS line.
- **ZooKeeper metrics (specification conflict resolved):** this document and design.md asked for ZooKeeper's built-in metrics provider, while plan.md M10.1 asked for the JMX exporter agent. The Confluent 7.9.11 image contains the agent but not the provider. The agent is used, and §7 and design.md §8 now say so.
- **Connector status:** `ConnectStatusPoller` reports a connector as running only if all of its tasks are. A connector whose task is unassigned, or that has no task, counts as down. specs.md §3.6 asks for this; the connector state alone would hide it.
- **Alert identity:** every term of a rule is aggregated to the same labels. One incident therefore stays one alert when, for example, the API restarts during an outage and the rule changes from "status below 1" to "status absent".
- **Secrets:** the webhook secret reaches Alertmanager as a Compose secret taken from `.env`. MinIO's metrics need a bearer token, so `minio-bootstrap` creates the account `prometheus_metrics`, which can read metrics and nothing else, and leaves its token in a volume that Prometheus mounts read-only.
- **Exposure:** Grafana (with login), Prometheus and Alertmanager (without) publish their ports on loopback only, as README Step 5 describes. The exporters publish none.
- **Memory:** limits are those of §7. The configured total is 7,296 MiB across 23 services: 7,168 MiB for the 22 core containers and 128 MiB for the one-shot `minio-bootstrap`. The on-demand `kafka-ui` brings it to 7,808 MiB, and `traffic-generator` (M12) will bring it to 7,936 MiB, below the 8,192 MiB ceiling. That leaves 256 MiB for anything a later milestone adds.
- **Kafka UI (owner request):** Kafbat UI 1.5.1, the maintained successor of `provectus/kafka-ui`, runs behind the profile `ui`, so the 22 core containers and the CI stack do not change.
  - **Compared with Kafdrop:** it also shows and decodes Schema Registry subjects and Kafka Connect, and offers a login and a read-only mode without a paid licence.
  - **Read-only:** pausing a connector or deleting a topic in the UI would bypass the API's authorization, idempotency and audit trail.
  - **Memory:** at 384 MiB, parallel message searches were OOM-killed. With 512 MiB and direct buffers capped at 64 MiB it levels off near 420 MiB.
- **Fix in the alert history:** Alertmanager sends the zero time `0001-01-01` as the end of a firing alert. The API now stores no end time for it.
- **Impact:** all 19 scrape targets are up; pausing the connector fires and resolves `CdcConnectorDown`. Evidence: [M10 record](docs/m10-observability.md).

**PR:** [PR #15](https://github.com/utkarshmankad/cdc-lab/pull/15).

### 2026-12-12 — Sink table maintenance and memory settings (incident #16, owner-approved)
- **Problem:** nothing merged the files of the micro-batches. After 10 minutes of load the sink needed minutes to start, ran out of memory and was killed in a loop ([Runbook H](debugging.md)).
- **Decision D17:** `cdc-sink` compacts its tables and expires snapshots itself, between batches (§4.2).
- **Reading tables:** `LiveRows` opens every delete file once. Iceberg's generic reader opens it again for each data file it may apply to: 157,764 reads for a table of 4,000 rows.
- **Row index:** a fingerprint of every key (about 16 bytes) tells new keys from known ones. Inserts no longer scan a table that has more rows than the index holds.
- **Metadata:** the catalog keeps 20 metadata files per table. The bootstrap sets this on existing tables.
- **Memory:** the limit stays 512 MiB. The heap shrinks from 320 to 256 MiB, and code cache and direct buffers are capped, so that all bounds together stay below the limit (§7).
- **Alerts:** `CdcSinkRestarting` and `CdcConsumerLagGrowing` join the three mandatory alerts.
- **Impact:** no new container, and no change of the table layout. Time travel is limited to about 5 minutes.

**PR:** [PR #18](https://github.com/utkarshmankad/cdc-lab/pull/18).

### 2026-12-14 — M11 full-stack smoke verification

Phase 14 runs the same `scripts/ci/smoke.sh` on Colima and GitHub Actions. CI loads the images scanned by Phase 12. The harness starts all 22 core services without rebuilding them and uses the existing stack health probes. It checks service health, restarts, OOM state and total Docker memory before registration and after the end-to-end checks.

A short-lived DuckDB 2.0.1 CLI uses the broker image as a Linux runtime on `cdc-net`. The harness verifies the release checksum before extraction, passes the read-only MinIO credential by environment and queries the REST catalog. This keeps storage ports internal and adds no persistent service. New UUIDs distinguish each run. Bronze may contain redeliveries and Silver must have exactly one live row per key.

[PR #19](https://github.com/utkarshmankad/cdc-lab/pull/19) records M11. The clean Colima test verified all eight tables within 9.46 seconds.

### 2026-12-15 — M12 load profile and verification design

The on-demand `traffic-generator` runs in a 128 MiB container with the JVM flags in §7. All profiles total 7,936 MiB including the one-shot bootstrap. The lab keeps the 22 core services unchanged. A local named pipe delays the load until source registration and monitoring are ready. No new port or persistent data store is required.

The Java workload uses one inventory connection and two concurrent order connections as `traffic_gen_user`. A single statement writes each order with its item or changes a product price with its history. A per-run UUID prefix isolates fixtures. A monotonic clock paces 100 ms batches and rejects sustained schedule drift. The verification harness reuses the read-only DuckDB probe and checks live keys, monetary values and three explicit soft deletes. The 500 launch products are a separate transaction. Their treatment in the burst budget awaits owner review under testing.md §7.1.

**2026-12-15 — M12 counting decision (owner-approved).** The launch adds 500 products to the paced stream so the burst can devote its full 300 changes/s to the 40% markdown and 60% purchase mix. The test measures 45,500 row changes over five minutes. Seed rows, cleanup probes and heartbeats are separate. The harness starts two status readers, samples container health throughout and reads the Kafka exporter directly during cooldown to avoid using a pre-burst sample.

[PR #20](https://github.com/utkarshmankad/cdc-lab/pull/20) implements M12 and its approved burst profile.

### 2026-12-15 — Graceful stop of `cdc-sink`

`cdc-sink` handles SIGTERM and SIGINT with a signal handler instead of a JVM shutdown hook. The handler ends the poll loop after the batch in progress; the JVM shuts down only when the loop has ended, and the remaining hook releases the resources.

- **Rationale:** the JVM runs all shutdown hooks at the same time. Iceberg 1.12.0 registers one for its shared worker pool, so the last batch of a planned stop was rejected halfway and replayed at the next start.
- **Alternative considered:** a worker pool owned by the sink. Iceberg also uses its shared pool in places that accept no other, so a part of the problem would remain.
- **Impact:** no duplicate Bronze rows after a planned stop. The exit status of a planned stop is 0 instead of 143. Offsets still move only after the lakehouse commit, and a killed sink still replays its last batch (at-least-once).

**PR:** [PR #21](https://github.com/utkarshmankad/cdc-lab/pull/21).

### 2026-12-15 — M13 outage experiments

`scripts/experiments/connector-outage.sh` and `sink-outage.sh` run against the normal stack from the host. Their shared helpers are in `scripts/experiments/lib/` and reuse the probes of Phases 14 and 15 in `scripts/ci/lib/`. No service, port, credential or memory limit is added.

- **Faults go through the public interfaces:** the connector is paused and resumed with the Control-Plane API, the sink is stopped with Compose. Every script undoes its fault when it fails or is terminated.
- **Load:** the `load` profile is unchanged. The scripts restart the 5-minute workload back to back with a 60 changes/s second phase, and recreate the idle generator at the end.
- **A paused connector keeps its slot active.** Observed on Debezium 3.7.1. `wal-ballast.sh` therefore cannot use `active` to detect the pause; it stops after 128 batches (about 2 GiB of WAL) if the retained WAL does not reach the target.
- **Records:** each run is stored through the experiment endpoints with its measurements, which also drives the Grafana annotations.
- **Manual nightly runs (owner-approved):** the `nightly-experiments` job also accepts `workflow_dispatch`, so experiments can be proven on hosted runners before a merge ([.github/ci-cd-rules.md §6](.github/ci-cd-rules.md)). No phase or gate changes.
- **Source stalls:** the generator aborts when a commit takes longer than a second, which Phase 15 relies on. The experiments start the load again after such an abort, at most three times, and report it as `load_restarts`.

**PR:** [PR #22](https://github.com/utkarshmankad/cdc-lab/pull/22).

### 2026-12-15 — M14 crash and snapshot experiments

`scripts/experiments/worker-crash.sh` and `incremental-snapshot.sh` use the helpers of M13. No service, port, credential, memory limit or application code changes. The JVM settings of the Connect workers do, see below.

- **Which node is killed:** the specifications ask for `docker kill connect-1`. After a takeover the task runs elsewhere, and killing `connect-1` would then prove nothing. The script therefore also kills the task owner if that is another worker. For ZooKeeper it kills the leader, and for Kafka the active controller.
- **Broker return:** a killed broker starts again only after 45 s. Its ZooKeeper session lives for 18 s, and a broker that starts earlier exits with an error ([M03 record](docs/m03-source-connect.md)). Compose has no restart policy for the streaming tier, so this does not happen by itself.
- **End of an incremental snapshot:** the API does not know it (M09). The experiment derives it from the reads in Bronze.
- **D16 is proven on the live stack:** a transaction stays open across the snapshot, so its changes have a lower LSN than the reads but a later place in commit order. As a check of the experiment itself, it was run once against a sink whose guard compared `source_lsn` alone, the rule from before M06. It failed, because the delete of that transaction was lost.
- **Decision (owner-approved, 2026-12-16) — memory of the Connect workers:** the heap shrinks from 304 to 256 MiB, and glibc may use two malloc arenas. The limit stays 512 MiB, so the memory budget does not change.
  - **Reason:** repeated incremental snapshots filled the worker that runs the task until the kernel killed it. Without the limit it used 649 MiB: 514 MiB that the JVM accounts for (heap 304, metaspace 67, GC 55, code 30 and others) and about 135 MiB of native allocations outside it.
  - **Result:** the task owner peaked at 489 MiB over four snapshots and a connector outage, and levelled off there. That leaves 23 MiB.
  - **Alternatives:** the arena limit alone did not prevent the kill. The smaller heap alone left 13 MiB. A larger container limit would use up the headroom that the `tls` profile (M16) needs.

**PR:** [PR #23](https://github.com/utkarshmankad/cdc-lab/pull/23).

### 2026-12-16 — M15 schema evolution

`traffic-generator schema-evolve` adds `products.category` in the order of §6.2, and `scripts/experiments/schema-evolution.sh` runs it under load. No service, port, memory limit or JVM setting changes.

- **A container of its own:** the CLI runs with `docker compose run` from the `traffic-generator` image ([README §5](README.md)). The load generator and a second JVM would not fit one 128 MiB container. The CLI peaks at about 90 MiB. While it runs, the limits of all running containers add up to 7,424 MiB.
- **No object-store access:** the CLI links `iceberg-core` only. The REST catalog server writes the table metadata with its own account.
- **Repeatable steps:** each step is skipped if it is already done, and a column of another type ends the run. A rejected check leaves an unused optional column in Silver, which is harmless.
- **Schema text from the registry:** the API returns only metadata of a subject, so the CLI reads the registered schema from Schema Registry. The API contract is unchanged.
- **Fixed evolution:** the CLI takes no column name. The specifications name one evolution, and a general DDL tool would need input validation and wider review.
- **Repeated experiment runs:** the script first clears and drops the column of an earlier run in the source, so that each run evolves the stream again. The values become `NULL` before the drop, because dropping a column emits no change events. The column stays in Silver, which is only ever expanded.
- **Credentials:** only the one-off container receives the `schema_evolver` password and the `cdc-operator` client secret, by `docker compose run -e`. The long-running load keeps its DML-only account ([security.md §4](security.md)). A separate Compose service would have used 128 MiB of the memory budget.

**PR:** [PR #24](https://github.com/utkarshmankad/cdc-lab/pull/24).

### 2026-12-16 — M16 local TLS stack

`docker-compose.tls.yml` encrypts and authenticates the links that the Production Hardening Baseline names ([security.md §1.1](security.md)). The default stack keeps its open listeners, limits and JVM settings.

- **An overlay instead of a Compose profile:** plan.md and specs.md spoke of a `tls` profile. A profile can only switch services on, not change the settings of running ones, and a second, encrypted set of services would exceed the memory ceiling. The overlay changes the same services in place. Phase 3 checks its budget and HA settings as well.
- **Brokers use certificates, clients use SCRAM:** ZooKeeper-based brokers read SCRAM accounts from ZooKeeper, so the first broker could not log in with one that does not exist yet. With mutual TLS between the brokers, the one-shot `kafka-access` can create every account and ACL through the normal tools once the cluster is up.
- **Three CAs:** ZooKeeper and Connect REST accept every certificate their trust store covers and cannot tell callers apart, while several applications need a certificate for Schema Registry. Separate CAs keep the applications out of ZooKeeper, and all but the Control-Plane API and Kafka UI out of Connect.
- **Iceberg REST over TLS:** the upstream `RESTCatalogServer` speaks only HTTP. A small launcher in `infra/iceberg-rest/src/` serves the same catalog through Jetty with TLS 1.3 and accepts changes only with the certificate of a writer. Reads need none, because DuckDB has no setting for a client certificate. The default stack still runs the upstream class.
- **Converter settings moved:** the API no longer repeats the Avro converters in the connector configuration. The Connect workers have the same settings, and on the TLS stack they also hold the key store, which must not appear in a connector configuration.
- **Service addresses from the environment:** `traffic-generator` reads them like the other services. Their defaults are the old constants.
- **Memory:** the first version failed. All three ZooKeeper nodes were killed at 192 MiB within two minutes, because TLS needs Netty and G1 alone used 44 MiB for this small heap. A broker was killed at 512 MiB during the Phase 15 load; with the old settings and no limit, a broker held 521 MiB that could not be reclaimed. With the settings of §7, the same load peaked at 161 of 192 and 475 of 512 MiB, of which 155 and 435 MiB could not be reclaimed.
- **Cost of encryption on Colima:** the Phase 15 load passes every threshold on the TLS stack (baseline freshness p95 2.8 s, API p95 15 ms, lag below 50 after 1.6 s of cooldown).
- **Limits:** MinIO cannot refuse TLS 1.2. The API, the test issuer, the metrics endpoints and the web interfaces stay HTTP.

**PR:** [PR #26](https://github.com/utkarshmankad/cdc-lab/pull/26).

### 2026-12-18 — M17 release verification

- **`minio-bootstrap` limit raised to 160 MiB:** the README quickstart, run from a clean clone on a new Colima VM, stopped at Step 3: `minio-bootstrap` was OOM-killed (exit 137, `OOMKilled=true`) during `mc admin policy attach`, so Kafka and every later service stayed in `created`. The same exit had been seen twice on 2026-12-15 and was not diagnosed then. Measured on a cold page cache with a 1 GiB limit, the container peaks at 111–112 MiB: 73 MiB of process memory plus 35 MiB of page cache for the `mc` binary, which is charged to the container. A warm cache hides the second part (peak 76 MiB), which is why the failure was intermittent. `GOMAXPROCS=2` changed nothing, and `GOGC=25` with `GOMEMLIMIT=48MiB` saved only 8 MiB, so the memory is live data rather than garbage. With 160 MiB the stack started cleanly. All services in all profiles now add up to 7,968 MiB, or 8,160 MiB with the TLS overlay; the 22 core services keep their 7,168 MiB.
