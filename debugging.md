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
- **Typical Findings:** `GET /sources/{id}` shows `connectorState=PAUSED` or task `state=FAILED` with stack trace. A failed or stopped task releases the slot (`pg_replication_slots.active = false`). A **paused** connector does not: Debezium keeps its replication connection, so `active` stays `true` and the task can still report `RUNNING`. The sign of a pause is a `confirmed_flush_lsn` that no longer moves.
- **Tentative RCA Matrix:**
  - *If task trace shows `PSQLException: Connection refused`:* `postgres-source` unreachable or restarted (*High confidence*).
  - *If task trace shows `replication slot "..." is active for PID`:* Transient rebalance overlap after worker crash (*High confidence*).
  - *If `connectorState=PAUSED`:* Intentional operator/API pause (*High confidence*).
- **Safe Remediation:** Restore `postgres-source` if down; call `POST /api/v1/sources/{id}/resume` (or Connect `/restart?includeTasks=true`); verify that the slot is `active=true`, that `confirmed_flush_lsn` moves again and that `CdcConnectorDown` resolves.

### Runbook B: Kafka Connect Worker Crash (`connect-1..3`)
- **Typical Findings:** One of `connect-1..3` exited (`ExitCode=137` if OOM, or `SIGKILL`); `count(up{job="kafka-connect"}) == 2`; rebalance spikes in Dashboard 2.
- **Tentative RCA Matrix:**
  - *If `OOMKilled=true`:* Connect JVM heap + native buffers exceeded `512 MiB` `mem_limit` (*High confidence*). Incremental snapshots fill the worker that runs the task; check that it has the settings of [architecture.md §7](architecture.md). With the earlier heap of 304 MiB, repeated snapshots led to this kill (M14).
  - *If `ExitCode=137` without OOM or manual kill:* External container termination / Experiment #2 (*High confidence*).
- **Safe Remediation:** Verify remaining 2 workers rebalanced Task 0 and lag is draining; restart the crashed worker container (`docker compose up -d connect-1`) to restore full 3-worker HA redundancy.
- **What to expect:** until the group rebalances, the API still reports the task as `RUNNING` on the dead worker, so compare its `workerId` with the containers. No mandatory alert fires (section 5). The new owner repeats the changes since the last committed source offset, at most about 10 s of them. They appear twice in Bronze and once in Silver.
- **Same situation for one ZooKeeper node or one broker:** the pipeline keeps running, and the node has to be started by hand (`docker compose up -d zookeeper-1`). Wait at least 20 s after a broker died before you start it: its ZooKeeper session must expire first, or it exits again. Do not touch a second node of the same tier until `kafka_topic_partition_in_sync_replica` is 3 for every partition.

### Runbook C: `CdcWalRetentionHigh` (Retained WAL > 1 GiB)
- **Typical Findings:** `pg_replication_slot_wal_retained_bytes > 1073741824`; `confirmed_flush_lsn` lags far behind `pg_current_wal_lsn()`.
- **Tentative RCA Matrix:**
  - *If slot `active=false`:* The connector task is down or the connector is deleted (see Runbook A) (*High confidence*).
  - *If slot `active=true` and `connectorState=PAUSED`:* Operator/API pause; the slot stays active (see Runbook A) (*High confidence*).
  - *If slot `active=true`, the connector is `RUNNING` and `cdc_heartbeat` is stale:* Kafka broker `min.insync.replicas=2` blocked (2+ brokers down) or Schema Registry unreachable (*High confidence*).
  - *If slot `active=true` and traffic is idle:* Debezium heartbeat not advancing slot on an idle DB (*Medium confidence*).
- **Safe Remediation:** Fix downstream Connect/Kafka blocker so `confirmed_flush_lsn` advances naturally; verify `cdc_heartbeat` updates every 15s; NEVER drop the slot unless abandoning the lab environment intentionally.

### Runbook D: `CdcFreshnessP95Breach` (`p95 > 5 min`) & Consumer Lag Spike
- **Typical Findings:** `cdc_end_to_end_freshness_seconds` `p95 > 300s` **or** heartbeat staleness (`time() - cdc_sink_heartbeat_last_source_ts_seconds`) > 300s with no new freshness samples; `kafka_consumergroup_lag{consumergroup="cdc-sink"}` climbing monotonically (sink side) or flat with no new events (connector side, see Runbook A).
- **Tentative RCA Matrix:**
  - *If `cdc-sink` logs show `ConnectException` to `minio` or `iceberg-rest`:* Target Lakehouse outage (Experiment #5) (*High confidence*).
  - *If `cdc-sink` container exited:* Sink outage or OOMKill (*High confidence*).
  - *If `RestartCount` of `cdc-sink` is above 0 and lag climbs in steps:* OOM crash loop, see Runbook H (*High confidence*). The container reports `healthy` and `OOMKilled=false` between kills.
  - *If `cdc-sink` running with high commit latency:* Oversized Iceberg Silver merge batch or MinIO I/O bottleneck (*Medium confidence*).
- **Safe Remediation:** Restore `minio` / `iceberg-rest` / `cdc-sink`; monitor linear lag drain on Dashboard 1; confirm `cdc-sink` resumes cleanly from last committed offset without Silver LSN corruption.
- **After the recovery:** the alert stays active for 5 to 6 minutes although the lag is 0. The p95 looks back 5 minutes, and the events of the backlog were minutes old when they reached Silver. Judge the recovery by the lag and the heartbeat age.

### Runbook E: Schema Registry Rejection & Poison Pills (`cdc.dlq`)
- **Typical Findings:** `schema_registry_compatibility_errors_total` incremented; connector task `FAILED` with an `io.confluent...SchemaRegistryException`/`409 Incompatible schema` trace (and `CdcConnectorDown` firing); or `cdc-sink` DLQ counter > 0 with `/api/v1/dlq` showing `SerializationException` or missing field.
- **Tentative RCA Matrix:**
  - *If the Debezium task is `FAILED` and Schema Registry returned `409`:* Breaking DDL was applied to `postgres-source` without a passing `POST /api/v1/schemas/{subject}/compatibility-check`, violating the active `BACKWARD`/`FORWARD`/`FULL`/`*_TRANSITIVE` rule (*High confidence*). Events after the DDL are not produced until the schema issue is resolved.
  - *If `cdc-sink` routes records to `cdc.dlq` with missing-field errors:* Iceberg `UpdateSchema` was not applied before the source DDL (expand-and-contract order violated) (*High confidence*).
  - *If `cdc.dlq` receives non-Avro bytes:* Manually produced malformed message in Kafka topic (*High confidence*).
  - *Tombstones (null-value records) never appear in `cdc.dlq`:* they are skipped and counted in `cdc_sink_tombstones_skipped_total`; if they appear in the DLQ, the sink's tombstone handling has regressed (*High confidence*).
  - *If `traffic-generator schema-evolve` ends with `HTTP 422 SCHEMA_INCOMPATIBLE`:* the active mode or an earlier version does not allow the column. The source is unchanged and nothing has to be repaired (*High confidence*).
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
- **Typical Findings:** One or more containers show `OOMKilled=true`, or a `RestartCount` above 0 (a restart policy resets `OOMKilled`; the kernel log keeps every kill, see Runbook H step 3); Colima VM swap thrashing; `docker stats` total approaching `8,192 MiB`.
- **Tentative RCA Matrix:**
  - *If JVM container OOMKilled:* `-Xmx` + off-heap/Metaspace (e.g., Parquet buffers in `cdc-sink`) exceeded `mem_limit` (*High confidence*).
- **Safe Remediation:** Tune batch size (`max.poll.records`) or GC flags (`-XX:MaxMetaspaceSize`) within the container's `mem_limit`; verify total Compose limits stay at **≤ 7,296 MiB** (`≤ 8,192 MiB` hard cap).

### TLS Stack: Handshake, Login and ACL Failures
For the stack with `docker-compose.tls.yml` ([security.md §1.1](security.md)). `scripts/ci/stack-health.sh` detects it and probes it encrypted.

| Finding | Likely cause | Check or remedy |
|---|---|---|
| `certificate_required` in a client's log | The client sends no certificate. Some clients ignore the JVM's key store and need their own setting, as the Avro converter does | Key store settings of that client in `docker-compose.tls.yml` |
| `certificate_expired` or `certificate_unknown` everywhere | Certificates older than 90 days, or created again while the stack was running | `scripts/dev/gen-local-pki.sh`, then `docker compose up -d --force-recreate --wait` |
| `SaslAuthenticationException` | The password in `.env` changed after `kafka-access` created the account | `docker compose up kafka-access` sets it again; it can run at any time |
| `TopicAuthorizationException`, `GroupAuthorizationException` | No ACL allows the access | `docker logs kafka-1 2>&1 \| grep -i denied`; the ACLs are in `infra/tls/kafka-access.sh` |
| `no pg_hba.conf entry … no encryption` | The client connects without TLS | `sslmode=verify-full` in its address |
| The connector fails after a change between the two stacks | It keeps the database settings it was registered with | Remove the stack with its volumes, as in [README §4](README.md) |
| `400 Invalid SNI` from `iceberg-rest` | The request names another host, such as `127.0.0.1` | Use `https://iceberg-rest:8181` |

### Runbook H: `cdc-sink` Crash Loop, Rising Lag & Small-File Build-Up
Written after [incident #16](https://github.com/utkarshmankad/cdc-lab/issues/16). The full record is at the end of this runbook. The sink has compacted its own tables since then (Decision D17 in [architecture.md §4.2](architecture.md)), so this situation now means that maintenance has stopped or cannot keep up.

#### H.1 Symptoms
- `CdcSinkRestarting` fires within seconds of the second restart. It counts every start, so two planned restarts within 15 minutes fire it as well; `RestartCount` stays 0 then.
- `CdcConsumerLagGrowing` fires about a minute after the lag passes 10,000.
- On Dashboard 3, "Iceberg Files per Table" only rises. Healthy tables look like a saw-tooth.
- `CdcFreshnessP95Breach` fires. "Total Consumer Lag" rises in steps and never falls.
- "Iceberg Commit Latency & Snapshot Rate" drops to zero. Commit latency and the freshness percentiles go **blank**. These panels are rates over 1 minute, and without commits there is nothing to calculate. Grafana is not broken. Read the heartbeat age and the lag instead.
- "MinIO Storage" keeps growing although little is committed.
- `docker compose ps` still says `healthy`.

#### H.2 Detection steps
Run them in order. None of them changes anything.

1. **Is the source side healthy?** If the connector is `RUNNING` and the slot retains little WAL, the fault is in the sink or the lakehouse.
   ```bash
   docker exec postgres-source psql -U postgres -d retail -c "SELECT slot_name, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained FROM pg_replication_slots"
   ```
2. **Is the sink restarting?** Use `RestartCount`. Do not rely on `OOMKilled` or on the health status.
   ```bash
   docker inspect cdc-sink --format 'restarts={{.RestartCount}} started={{.State.StartedAt}} oom={{.State.OOMKilled}} exit={{.State.ExitCode}}'
   ```
3. **Who killed it?** The kernel log of the VM keeps every kill. The sink runs as UID 10002. Its times are local, not UTC.
   ```bash
   colima ssh -- sudo dmesg -T | grep -i "killed process"
   ```
4. **How close is it to the limit?** In `memory.events`, `max` counts how often the limit was hit.
   ```bash
   docker exec cdc-sink sh -c 'cat /sys/fs/cgroup/memory.current /sys/fs/cgroup/memory.max /sys/fs/cgroup/memory.events'
   ```
5. **When did it start?** In Prometheus (`http://127.0.0.1:9090`), over the last hour:
   - `sum(clamp_min(kafka_consumergroup_lag{consumergroup="cdc-sink"}, 0))`
   - `sum by (layer) (rate(cdc_sink_iceberg_commit_duration_seconds_count[1m]))`
   - `resets(cdc_sink_batches_committed_total[1h])` gives a lower bound for the number of restarts; quick ones fall between two scrapes.
   - `sum by (table, content) (cdc_sink_iceberg_files)` and `cdc_sink_maintenance_failures_total`: is the sink still compacting?
   - `sum by (area) (jvm_memory_committed_bytes{job="cdc-sink"})` and `process_resident_memory_bytes{job="cdc-sink"}`
6. **What does the log say?** `Maintained a table: 161 files became 4` is a healthy compaction; `Table maintenance failed` comes with its cause.
   ```bash
   docker logs cdc-sink 2>&1 | grep -E 'Maintained|maintenance|Committed snapshot|ScanReport|WARN|ERROR|AuthManagers' | tail -40 | cut -c1-300
   ```
   A new `AuthManagers Loading` line without an error before it means that the process was killed from outside.
7. **Are the tables fragmented?** Every index build logs a `ScanReport`. Compare `resultDataFiles`, `resultDeleteFiles` (delete files summed over all data files) and the planning time.
   ```bash
   docker logs cdc-sink 2>&1 | grep ScanReport | grep -oE 'tableName=[a-z_.]+|totalDuration=[^,]+|result(Data|Delete)Files=[^}]+' | tail -12
   ```

#### H.3 Tentative RCA matrix
- *Kernel kills of UID 10002, and `ScanReport`s with tens of thousands of delete files:* small-file build-up makes every start slow and memory-hungry (*High confidence*).
- *Kernel kills, but short `ScanReport`s:* the JVM settings do not fit the limit under load (*High confidence*). Heap, metaspace, code cache, threads, GC and zstd buffers must all fit into `mem_limit`.
- *No kills, but `cdc_sink_maintenance_failures_total` rises and files pile up:* compaction fails. The log names the cause, for example missing delete rights in MinIO, or another writer on the same tables (*High confidence*).
- *No kills and no restarts, but Silver commits are slow:* many changes hit rows whose location is no longer in memory, because the table has far more rows than `CDC_SINK_SILVER_INDEX_MAX_KEYS`. Each such batch reads the key column of the table (*Medium confidence*).
- *Restarts with an error or exit code 3 in the log:* not this runbook. Read the error.

#### H.4 Safe remediation
Never reset offsets, drop the slot, or delete files in MinIO. Kafka holds every event, and offsets move only after an Iceberg commit, so waiting loses nothing.

1. Open an incident issue with the Tentative RCA (section 3).
2. Stop optional load. Stop `kafka-ui` if it runs: `docker compose --profile ui stop kafka-ui`. This frees 512 MiB of the memory budget.
3. Give the sink more memory, larger batches and a larger index for the drain. Put this in a file **outside the repository**, for example `~/sink-drain.yml`:
   ```yaml
   services:
     cdc-sink:
       mem_limit: 1024m
       environment:
         JAVA_OPTS: "-Xms256m -Xmx640m -XX:MaxMetaspaceSize=96m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC"
         CDC_SINK_MAX_POLL_RECORDS: "5000"
         CDC_SINK_SILVER_INDEX_MAX_KEYS: "1000000"
   ```
   ```bash
   docker compose -f docker-compose.yml -f ~/sink-drain.yml up -d --no-deps cdc-sink
   ```
   With `kafka-ui` stopped, all limits together are 7,968 MiB, below the 8,192 MiB ceiling. **Do not start `kafka-ui` while this setting is active:** together they exceed the ceiling.
4. Be patient. Lag stays flat while the index is built (2.5 minutes in incident #16), then falls quickly.
5. Once lag is 0 and "Iceberg Files per Table" has dropped, recreate the sink with the committed settings: `docker compose up -d cdc-sink`. Versions from before Decision D17 do not compact; with those, keep the override, or the next start enters the loop again.

#### H.5 Verification
- [ ] Lag is 0, and `RestartCount` stays 0 during the drain.
- [ ] `CdcFreshnessP95Breach` resolves. It can take 5 minutes after the drain, because it looks at the last 5 minutes.
- [ ] `sum(cdc_sink_dlq_records_total)` did not grow.
- [ ] Silver rows with `is_deleted = false` equal the source, by content and not only by count, and no primary key appears twice (DuckDB with the `iceberg_readonly` account).

#### H.6 Incident record: 2026-12-12 (issue #16)
All times are UTC. All data is synthetic.

| Time | Event |
|---|---|
| 15:02 | Randomized test traffic starts: 5 to 600 transactions per second, 8 clients. The sink makes about 2.2 commits per second and layer. Lag stays near 300. |
| 15:12:44 | First kernel OOM kill, during a burst. |
| 15:13–15:30 | Five more kills (15:15, 15:19, 15:23, 15:26, 15:30). Each start reads the Silver tables for 2 to 4 minutes, commits a few batches and is killed. |
| 15:22:07 | `CdcFreshnessP95Breach` fires, 9.5 minutes after the first kill. |
| 15:28 | The owner reports the incident. Lag 198,136. Diagnosis starts, read-only. |
| 15:31:05 | Issue #16 is open with the Tentative RCA. Test traffic and `kafka-ui` are stopped. |
| 15:31:16 | The sink is recreated with the settings of H.4. Lag 206,869. |
| 15:33:50 | The indexes are built; the drain starts. |
| 15:34:30 | Lag 0. |
| 15:39:22 | The alert resolves. |

**Root cause.** Two weaknesses that meet:
1. *No compaction.* Each micro-batch adds one data file and one position-delete file per touched partition, and nothing merges them. After 10 minutes:

   | Table | Scan at start-up | Data files | Delete files | Delete-file references |
   |---|---:|---:|---:|---:|
   | `products` (about 4,000 rows) | 83 s | 1,262 | 1,223 | 157,764 |
   | `order_items` | 52 s | 3,204 | 833 | 31,592 |
   | `orders` | 43 s | 401 | 391 | 76,841 |
   | `price_changes` (never updated) | 1 s | 364 | 0 | 0 |

   `price_changes` has as many data files as `orders` but no deletes, and loads in 1 s. The delete files are the cost.
2. *Memory settings.* At the first kill the JVM had committed 286 MiB of heap and 137 MiB of non-heap memory, and its resident size was 507 of 512 MiB. `-Xmx320m` and 96 MiB of metaspace leave 96 MiB for everything else.

**Trigger.** Ten minutes of sustained test traffic, about 440 micro-batches. Any similar load would have done the same.

**Contributing factors.**
- No alert watches sink restarts or rising lag.
- `docker compose ps` hid the crash loop.
- The small-file limit was known ([M06 record](docs/m06-sink-silver.md)), but not what it does to a restart.

**Kernel log** (clock UTC+5:30):
```text
[20:42:44] Memory cgroup out of memory: Killed process 92219 (java) total-vm:1112776kB, anon-rss:514704kB, UID:10002
[20:45:29] Memory cgroup out of memory: Killed process 171402 (java) total-vm:1161904kB, anon-rss:520320kB, UID:10002
[20:49:08] Memory cgroup out of memory: Killed process 179951 (java) total-vm:1157716kB, anon-rss:520452kB, UID:10002
[20:53:07] Memory cgroup out of memory: Killed process 191160 (java) total-vm:1167620kB, anon-rss:520672kB, UID:10002
[20:56:38] Memory cgroup out of memory: Killed process 203341 (java) total-vm:1161896kB, anon-rss:520568kB, UID:10002
[21:00:06] Memory cgroup out of memory: Killed process 214075 (java) total-vm:1164756kB, anon-rss:520484kB, UID:10002
```

**Sink log around the first kill** (codec lines removed, shortened):
```text
15:12:44.213 INFO SnapshotProducer Committed snapshot [REDACTED] (BaseRowDelta)
15:12:44.806 INFO AuthManagers Loading AuthManager implementation: NoopAuthManager
15:13:29.436 INFO SnapshotScan Scanning table lakehouse.retail_silver.order_items
15:14:03.025 INFO LoggingMetricsReporter ScanReport{tableName=lakehouse.retail_silver.order_items, totalDuration=PT33.5S, resultDataFiles=3044, resultDeleteFiles=22536}
```

**Metrics:**

| Time | Lag | Silver commits/s | Sink RSS (MiB) | Heartbeat age (s) |
|---|---:|---:|---:|---:|
| 15:05 | 196 | 2.24 | 438 | 17 |
| 15:11 | 310 | 2.19 | 490 | 10 |
| 15:12 | 6,266 | 2.34 | 507 | 24 |
| 15:14 | 24,248 | 0.13 | 475 | 98 |
| 15:18 | 81,853 | 0 | 473 | 170 |
| 15:22 | 121,621 | 0 | 482 | 410 |
| 15:28 | 198,136 | 0.18 | 464 | 770 |
| 15:34:10 (draining) | 87,239 | – | 759 | – |
| 15:34:30 | 0 | – | 802 | – |

**Storage.** The bucket held 748 MiB. For `order_items` that was 24 MiB of data and 114 MiB of metadata, of which 102 MiB were 458 old `metadata.json` files. Every commit writes a new one that lists all snapshots, and none is removed.

**Data check after recovery.** No live row differs between PostgreSQL and Silver: 4,202 products, 74,275 orders, 219,722 order items and 22,839 price changes. There are no duplicate `order_items` keys and no DLQ records.

**Fix** (owner-approved, Decision D17 in [architecture.md §4.2](architecture.md)): the sink compacts its tables, expires snapshots, opens every delete file once, and has JVM bounds that fit its limit. Two alerts now warn early.

**Proof of the fix** (same day, committed settings with 512 MiB, starting with the fragmented tables of this incident):

| Check | Before | After |
|---|---|---|
| Files of the ten tables | 10,798 | 20, two minutes after the start |
| Start to first commit | 2 min 34 s, with twice the memory | 5 s |
| Highest memory, limit 512 MiB | killed 6 times | 466 MiB; the limit was never reached |
| Sink killed under load | never caught up | caught up within 90 s |
| First alert after the first kill (rules replayed on the recorded metrics) | 9.5 min | about 2.5 min (`CdcConsumerLagGrowing`) |

- **Load:** 25 and 13 minutes of the random traffic that caused the incident, then 15 minutes at a constant rate of about 420 events per second. No restart except the deliberate ones, and no failed maintenance.
- **Data:** afterwards 1,107,453 live rows were identical in PostgreSQL and Silver, with no duplicate keys. Bronze held exactly the 1,312,835 events of the Kafka topics. The DLQ was empty.
- **Freshness (p95):** 4 to 6 s at up to 150 events per second. During bursts of 600 events per second and more it rose to about 50 s and recovered within two minutes.
- **Limit found:** about 420 events per second is what the sink can sustain. Lag stayed near 7,000 and the p95 near 22 s, and the number of files still grew slowly. The performance test (M12) has to judge this.
- **Not cleaned up:** metadata files that were already orphaned before the fix stay in MinIO. `docker compose down -v` removes them with all other data.

---

## 5. Alerts Observed in the Failure Experiments
The outage experiments ([testing.md §8](testing.md)) check these runbooks against the running stack. Ranges cover ten connector outages on 2026-12-15, seven on Colima and three on GitHub runners; the resolution times come from the seven on Colima. Times come from the start and end time of the alert; Alertmanager and the alert history of the API show it about 15 s later.

| Fault | Alert | Fired after | Resolved after the recovery | Runbook |
|---|---|---:|---:|---|
| Connector paused | `CdcConnectorDown` | 66–81 s | 13–30 s | A |
| Connector paused, `wal_ballast` churned after the first alert | `CdcWalRetentionHigh` | 177–253 s | 29–45 s | C |
| Connector paused | `CdcFreshnessP95Breach` | 349–366 s | 313–315 s | D |
| `cdc-sink` stopped for 60 s | none of the mandatory alerts | – | – | D |
| `cdc-sink` stopped a second time within 15 minutes | `CdcSinkRestarting` | at the second start | when fewer than two starts lie within 15 minutes | H |
| One Connect worker, ZooKeeper node or broker killed | none of the mandatory alerts | – | – | B |
| `products.category` added under load (M15) | none of the mandatory alerts | – | – | E |

- **Losing one node of a tier** (M14, on Colima and GitHub runners): the task ran on another worker after 11–24 s, a new ZooKeeper leader was elected within 1.4 s, and the other brokers led every partition after 14–22 s.
- **A 60 s sink outage raises no mandatory alert.** The lag reaches about 4,000 records at 60 changes/s, below the 10,000 of `CdcConsumerLagGrowing`, and the heartbeat age stays far below 300 s.
- **After a pause of about 6 minutes** the slot drains 1.1 GiB of WAL within 8 to 31 s. Most of it is ballast, which the publication filters out.
