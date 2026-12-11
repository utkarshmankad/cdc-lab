# Debugging Rules, Outage Runbooks & Tentative RCA Guide: `cdc-lab`

## 1. Golden Rules & Guardrails ("Diagnose Before Mutating")

When any failure, alert, test failure, or outage occurs in `cdc-lab`, engineers and AI agents MUST obey these rules:

1. **Diagnose Before Mutating:** NEVER restart containers, purge topics, or edit configs until you have captured the current diagnostic state (Step 2 below) and formulated a **Tentative RCA**.
2. **Prohibited First-Line Destructive Actions:**
   - **NEVER** drop the PostgreSQL replication slot (`pg_drop_replication_slot('debezium_retail_slot')`) as an initial fix—this permanently loses unconsumed WAL changes. (The only sanctioned slot drop is intentional source deregistration via `DELETE /api/v1/sources/{id}`, [api.md §3.8](api.md), never as incident remediation.)
   - **NEVER** manually advance/skip Kafka consumer offsets (`kafka-consumer-groups --reset-offsets`) to silence lag without first inspecting unconsumed records and confirming data-loss policy.
   - **NEVER** delete files directly inside MinIO (`s3://cdc-lakehouse/warehouse/...`) bypassing the Iceberg REST Catalog—this corrupts Iceberg metadata pointers.
   - **NEVER** raise `docker-compose.yml` container `mem_limit` totals above **8,192 MiB**.
3. **Always Redact Before Sharing:** Never paste raw JWTs, passwords, or `.env` values into issues, PRs, or logs; rely on `logsDump` / redacted outputs.

---

## 2. Standard 6-Step Diagnostic Capture Checklist

Execute these checks in order during any incident or experiment failure:

1. **Control-Plane API & `logsDump`:**
   - Query `GET /api/v1/sources/{sourceId}`, `GET /api/v1/alerts`, and `GET /api/v1/audits`.
   - On any `4xx`/`5xx`, inspect `errorCode`, `logs` (filtered by `correlationId`), and sanitized `logsDump`.
2. **Kafka Connect Cluster (`connect-1..3`):**
   - Check worker health and task placement across all 3 workers (`curl http://localhost:8083/connectors/retail-pg-source/status`, and check ports for `connect-2`, `connect-3`).
   - Capture tail logs from the worker currently owning Task 0.
3. **Source PostgreSQL Replication Slot (`postgres-source`):**
   - Check active flag and WAL retention bytes:
     ```sql
     SELECT slot_name, active, restart_lsn, confirmed_flush_lsn,
            pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS retained_bytes
     FROM pg_replication_slots;
     ```
4. **Kafka Cluster & Consumer Lag (`kafka-1..3`, `cdc-sink`):**
   - Check under-replicated/offline partitions and `cdc-sink` consumer group lag.
   - Inspect recent poison-pill entries via `GET /api/v1/dlq` (or `cdc.dlq` topic headers).
5. **Apache Iceberg & MinIO (`iceberg-rest`, `minio`, DuckDB):**
   - Verify Iceberg REST catalog responsiveness and latest Silver snapshot timestamps/summaries.
   - Run read-only DuckDB verification queries against `retail_silver.*`.
6. **Observability & Resource Ceiling (`prometheus`, `docker stats`):**
   - Check active firing alerts (`CdcConnectorDown`, `CdcFreshnessP95Breach`, `CdcWalRetentionHigh`).
   - Inspect container memory & OOM status: `docker stats --no-stream` and `docker inspect --format '{{.Name}} OOMKilled={{.State.OOMKilled}} ExitCode={{.State.ExitCode}}' $(docker ps -aq)`.

---

## 3. Mandatory Tentative RCA Template

Before applying remediation, record a **Tentative RCA** based on the findings gathered in Section 2:

```markdown
### Tentative RCA Summary
- **Incident / Experiment:** <e.g., CdcWalRetentionHigh firing during load>
- **Observed Symptoms & Alerts:** <e.g., WAL retained = 1.12 GiB; connector state = PAUSED>
- **Key Findings Collected:**
  1. Connect status: <...>
  2. Postgres slot status: <active=false, confirmed_flush_lsn stalled at ...>
  3. Consumer lag / DLQ / Docker stats: <...>
- **Tentative Root Cause:** <Specific component & mechanism causing the issue>
- **Confidence Level:** <High | Medium | Low> (and what would falsify it)
- **Safe Remediation Plan:** <Non-destructive steps to restore service>
- **Post-Fix Verification:** <Metrics/queries confirming full recovery>
```

---

## 4. Failure Runbooks & Tentative RCA Mapping

### Runbook A: `CdcConnectorDown` / Task `FAILED`
- **Typical Findings:** `GET /sources/{id}` shows `connectorState=PAUSED` or task `state=FAILED` with stack trace; `pg_replication_slots.active = false`.
- **Tentative RCA Matrix:**
  - *If task trace shows `PSQLException: Connection refused`:* `postgres-source` unreachable or restarted (*High confidence*).
  - *If task trace shows `replication slot "..." is active for PID`:* Transient rebalance overlap after worker crash (*High confidence*).
  - *If `connectorState=PAUSED`:* Intentional operator/API pause (*High confidence*).
- **Safe Remediation:** Restore `postgres-source` if down; call `POST /api/v1/sources/{id}/resume` (or Connect `/restart?includeTasks=true`); verify slot turns `active=true` and `CdcConnectorDown` resolves.

### Runbook B: Kafka Connect Worker Crash (`connect-1..3`)
- **Typical Findings:** One of `connect-1..3` exited (`ExitCode=137` if OOM, or `SIGKILL`); `count(up{job="kafka-connect"}) == 2`; rebalance spikes in Dashboard 2.
- **Tentative RCA Matrix:**
  - *If `OOMKilled=true`:* Connect JVM heap + native buffers exceeded `512 MiB` `mem_limit` (*High confidence*).
  - *If `ExitCode=137` without OOM or manual kill:* External container termination / Experiment #2 (*High confidence*).
- **Safe Remediation:** Verify remaining 2 workers rebalanced Task 0 and lag is draining; restart the crashed worker container (`docker compose up -d connect-1`) to restore full 3-worker HA redundancy.

### Runbook C: `CdcWalRetentionHigh` (Retained WAL > 1 GiB)
- **Typical Findings:** `pg_replication_slot_wal_retained_bytes > 1073741824`; `confirmed_flush_lsn` lags far behind `pg_current_wal_lsn()`.
- **Tentative RCA Matrix:**
  - *If slot `active=false`:* Connector is down/paused (see Runbook A) (*High confidence*).
  - *If slot `active=true` and `cdc_heartbeat` is stale:* Kafka broker `min.insync.replicas=2` blocked (2+ brokers down) or Schema Registry unreachable (*High confidence*).
  - *If slot `active=true` and traffic is idle:* Debezium heartbeat not advancing slot on an idle DB (*Medium confidence*).
- **Safe Remediation:** Fix downstream Connect/Kafka blocker so `confirmed_flush_lsn` advances naturally; verify `cdc_heartbeat` updates every 15s; NEVER drop the slot unless abandoning the lab environment intentionally.

### Runbook D: `CdcFreshnessP95Breach` (`p95 > 5 min`) & Consumer Lag Spike
- **Typical Findings:** `cdc_end_to_end_freshness_seconds` `p95 > 300s` **or** heartbeat staleness (`time() - cdc_sink_heartbeat_last_source_ts_seconds`) > 300s with no new freshness samples; `kafka_consumergroup_lag{consumergroup="cdc-sink"}` climbing monotonically (sink side) or flat with no new events (connector side, see Runbook A).
- **Tentative RCA Matrix:**
  - *If `cdc-sink` logs show `ConnectException` to `minio` or `iceberg-rest`:* Target Lakehouse outage (Experiment #5) (*High confidence*).
  - *If `cdc-sink` container exited:* Sink outage or OOMKill (*High confidence*).
  - *If `cdc-sink` running with high commit latency:* Oversized Iceberg Silver merge batch or MinIO I/O bottleneck (*Medium confidence*).
- **Safe Remediation:** Restore `minio` / `iceberg-rest` / `cdc-sink`; monitor linear lag drain on Dashboard 1; confirm `cdc-sink` resumes cleanly from last committed offset without Silver LSN corruption.

### Runbook E: Schema Registry Rejection & Poison Pills (`cdc.dlq`)
- **Typical Findings:** `schema_registry_compatibility_errors_total` incremented; connector task `FAILED` with an `io.confluent...SchemaRegistryException`/`409 Incompatible schema` trace (and `CdcConnectorDown` firing); or `cdc-sink` DLQ counter > 0 with `/api/v1/dlq` showing `SerializationException` or missing field.
- **Tentative RCA Matrix:**
  - *If the Debezium task is `FAILED` and Schema Registry returned `409`:* Breaking DDL was applied to `postgres-source` without a passing `POST /api/v1/schemas/{subject}/compatibility-check`, violating the active `BACKWARD`/`FORWARD`/`FULL`/`*_TRANSITIVE` rule (*High confidence*). Events after the DDL are not produced until the schema issue is resolved.
  - *If `cdc-sink` routes records to `cdc.dlq` with missing-field errors:* Iceberg `UpdateSchema` was not applied before the source DDL (expand-and-contract order violated) (*High confidence*).
  - *If `cdc.dlq` receives non-Avro bytes:* Manually produced malformed message in Kafka topic (*High confidence*).
  - *Tombstones (null-value records) never appear in `cdc.dlq`:* they are skipped and counted in `cdc_sink_tombstones_skipped_total`; if they appear in the DLQ, the sink's tombstone handling has regressed (*High confidence*).
- **Safe Remediation:** Follow expand-and-contract (apply Iceberg `UpdateSchema` first, pre-check with the compatibility-check endpoint, then evolve the source with compatible optional/defaulted fields); for a `FAILED` task, revert or compensate the breaking DDL with a compatible change, then restart the task (`/restart?includeTasks=true`); inspect `cdc.dlq` payload metadata, fix producer/schema, and replay cleanly if required.

### Runbook F: Control-Plane API `4xx`/`5xx` & OAuth2 / Idempotency Failures
- **Typical Findings:** Client receives `401`, `403`, `409`, or `502`/`503` with `{errorCode, message, logs, logsDump}`.
- **Tentative RCA Matrix:**
  - *`401 UNAUTHORIZED`:* Expired 15m JWT, wrong `iss`/`aud`, or `oauth2-server` unreachable (*High confidence*).
  - *`403 FORBIDDEN`:* Using `cdc-reader` token for write op or `cdc-operator` token for `DELETE` / `NONE` mode (*High confidence*).
  - *`409 IDEMPOTENCY_PAYLOAD_MISMATCH`:* Client reused a Request ID (`Idempotency-Key`) with a modified JSON body (*High confidence*).
  - *`503 CONNECT_CLUSTER_UNREACHABLE`:* All 3 Connect workers down or network partitioned (*High confidence*).
- **Safe Remediation:** Inspect `correlationId` in `logs` and `logsDump` (never bypassing redaction); refresh client-credentials token or generate a fresh `Idempotency-Key` UUID for distinct requests.

### Runbook G: Colima 8 GiB Memory Pressure / OOMKill (`ExitCode=137`)
- **Typical Findings:** One or more containers show `OOMKilled=true`; Colima VM swap thrashing; `docker stats` total approaching `8,192 MiB`.
- **Tentative RCA Matrix:**
  - *If JVM container OOMKilled:* `-Xmx` + off-heap/Metaspace (e.g., Parquet buffers in `cdc-sink`) exceeded `mem_limit` (*High confidence*).
- **Safe Remediation:** Tune batch size (`max.poll.records`) or GC flags (`-XX:MaxMetaspaceSize`) within the container's `mem_limit`; verify total Compose limits stay at **≤ 7,296 MiB** (`≤ 8,192 MiB` hard cap).
