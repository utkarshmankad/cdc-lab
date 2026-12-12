# Dashboard & Observability Design: `cdc-lab`

## 1. Purpose & Design Goals
This document defines the Grafana dashboards, panel layouts, PromQL metric bindings, visual thresholds, template variables, and experiment annotations for `cdc-lab`, derived directly from [specs.md](specs.md).

The dashboards are designed to support two workflows:
1. **Steady-State Pipeline Monitoring:** Immediate visual confirmation of end-to-end CDC health, SLA compliance (`p95` freshness ≤ 5 min, WAL retention ≤ 1 GiB, connector `RUNNING`), and Apache Iceberg lakehouse ingestion.
2. **Live Controlled Failure Experiments:** High-frequency (`5s` auto-refresh, default `Last 15m` window) telemetry showing exact before/during/after behaviour across all 5 failure experiments (`connector outage`, `worker crash`, `schema evolution`, `incremental snapshot during live streaming`, `sink outage`).

All dashboards are provisioned automatically as code via Grafana provisioning (`infra/grafana/provisioning/dashboards/`) with Prometheus as the default datasource (`uid: prometheus`).

---

## 2. Global Dashboard Conventions & Variables

| Convention | Standard |
|---|---|
| **Default Time Range & Refresh** | `now-15m` to `now`, refresh interval `5s` (options: `5s`, `10s`, `30s`, `1m`) |
| **Template Variables** | `$connector` (default `retail-pg-source`), `$table` (multi-select: `products`, `orders`, `order_items`, `price_changes`, `cdc_heartbeat`), `$broker` (`kafka-1..3`), `$worker` (`connect-1..3`) |
| **Severity Colors** | Healthy: Green (`#73BF69`), Warning: Amber (`#FADE2A`), Critical/SLO Breach: Red (`#F2495C`), Rebalance/Paused: Blue (`#5794F2`) |
| **Experiment Annotations** | Horizontal/vertical event markers pulled from Prometheus `cdc_experiment_active` / Control-Plane experiment tags (`connector-outage`, `worker-crash`, `schema-evolution`, `incremental-snapshot`, `sink-outage`) and Alertmanager `ALERTS` firing windows. |

---

## 3. Dashboard Suite Overview

| # | Dashboard Title | UID | Primary Audience & Purpose |
|---|---|---|---|
| 1 | **CDC Pipeline Overview & SLOs** | `cdc-pipeline-overview` | Primary landing dashboard: end-to-end freshness, WAL retention, consumer lag, Iceberg Silver LSN-guard outcomes, and active alerts. |
| 2 | **HA Streaming Cluster & Kafka Connect** | `cdc-streaming-ha` | Deep dive into 3-node ZooKeeper quorum, 3-broker Kafka replication, 3-worker Connect rebalances, and Schema Registry compatibility checks. |
| 3 | **Control Plane, Iceberg & Resource Budget** | `cdc-control-plane-iceberg` | Control-Plane API traffic/idempotency/auth metrics, incremental snapshot progress, Bronze/Silver Iceberg metrics, and ≤ 8 GiB memory budget tracking. |

---

## 4. Dashboard 1: CDC Pipeline Overview & SLOs (`cdc-pipeline-overview`)

### Layout Grid (24-column Grafana grid)

#### Row 1 — Top-Level SLO & Alert Status (`y=0, h=4`)
| Panel | Type | Metric / PromQL | Thresholds & Display |
|---|---|---|---|
| **Connector Health** | Stat | `min(cdc_connect_connector_status{connector="$connector"})` (`1=RUNNING, 0=PAUSED, -1=FAILED/DOWN`, connector and tasks together, §8) | Value mappings: `1 → RUNNING (Green)`, `0 → PAUSED (Blue)`, `-1 → DOWN/FAILED (Red)` |
| **Active Connect Workers** | Stat | `count(up{job="kafka-connect"} == 1)` | `3 → Green`, `2 → Amber (Degraded)`, `<=1 → Red` |
| **p95 End-to-End Freshness** | Stat + Sparkline | `histogram_quantile(0.95, sum(rate(cdc_end_to_end_freshness_seconds_bucket[1m])) by (le))` | Unit: `s`; Green `< 60s`, Amber `60s–300s`, Red `>= 300s` (5-min SLO breach) |
| **Retained WAL (Source Slot)** | Stat + Sparkline | `pg_replication_slot_wal_retained_bytes{slot_name="debezium_retail_slot"}` | Unit: `bytes (IEC)`; Green `< 512 MiB`, Amber `512 MiB–1 GiB`, Red `>= 1 GiB` |
| **Total Consumer Lag** | Stat | `sum(clamp_min(kafka_consumergroup_lag{consumergroup="cdc-sink"}, 0))` (the exporter reports `-1` for a partition without a committed offset) | Unit: `records`; Green `< 1,000`, Amber `1,000–10,000`, Red `> 10,000` |
| **DLQ Records Total** | Stat | `sum(cdc_sink_dlq_records_total)` | Unit: `short`; Green `0`, Red `>= 1` |

#### Row 2 — Freshness & Throughput (`y=4, h=8`)
| Panel | Type | Metric / PromQL | Visual Details |
|---|---|---|---|
| **End-to-End Freshness Percentiles & Heartbeat Lag** (`p50`, `p95`, `p99`) | Time Series (`w=12`) | `histogram_quantile(0.50/0.95/0.99, sum(rate(cdc_end_to_end_freshness_seconds_bucket[1m])) by (le))` and heartbeat staleness `time() - max(last_over_time(cdc_sink_heartbeat_last_source_ts_seconds[1h]))` (keeps rising when no events flow, where the histogram has no data) | Logarithmic/linear toggle; red dashed threshold line at `300s` (5 min); experiment annotations overlaid. |
| **CDC Event Throughput by Table & Op** | Stacked Bar / Time Series (`w=12`) | `sum by (table, op) (rate(cdc_sink_events_processed_total{table=~"$table"}[1m]))` | Breaks out `c` (create), `u` (update), `d` (soft-delete), `r` (incremental snapshot read) across retail tables + `cdc_heartbeat`. |

#### Row 3 — WAL Retention, Lag & Alert Timeline (`y=12, h=8`)
| Panel | Type | Metric / PromQL | Visual Details |
|---|---|---|---|
| **Source Replication Slot WAL Retention** | Time Series (`w=12`) | `pg_replication_slot_wal_retained_bytes` and `rate(pg_stat_bgwriter_buffers_alloc_total[1m])` | Red threshold line at `1,073,741,824` bytes (`1 GiB`). Shows WAL buildup during Connector Outage and drain after recovery. |
| **Kafka Consumer Lag by Topic & Partition** | Time Series (`w=12`) | `sum by (topic, partition) (clamp_min(kafka_consumergroup_lag{consumergroup="cdc-sink"}, 0))` | Shows lag spike during Sink Outage or Worker Crash and linear drain post-recovery. |

#### Row 4 — Iceberg Silver LSN Guard & Firing Alerts (`y=20, h=8`)
| Panel | Type | Metric / PromQL | Visual Details |
|---|---|---|---|
| **Silver LSN Guard Outcomes (Idempotency & Snapshot Safety)** | Time Series (`w=12`) | `sum by (outcome) (rate(cdc_sink_silver_apply_total[1m]))` where `outcome ∈ {upserted, soft_deleted, skipped_duplicate_lsn, skipped_snapshot_behind_live, dlq_routed}` | Explicitly proves during Experiment #4 (Incremental Snapshot + Live Writes) that stale `op='r'` reads are `skipped_snapshot_behind_live` rather than overwriting live writes (Decision D16 in [architecture.md §4.2](architecture.md): only `r` events that do not come after the live row in commit order are skipped). |
| **Active Firing & Pending Alerts** | State Timeline (`w=12`) | `ALERTS{alertname=~"CdcConnectorDown|CdcFreshnessP95Breach|CdcWalRetentionHigh|CdcSinkRestarting|CdcConsumerLagGrowing"}` | Displays `inactive`, `pending`, and `firing` timelines for the 3 mandatory alerts and the 2 early warnings. |

---

## 5. Dashboard 2: HA Streaming Cluster & Kafka Connect (`cdc-streaming-ha`)

### Layout Grid

#### Row 1 — ZooKeeper Quorum & Kafka Cluster Health (`y=0, h=4`)
| Panel | Type | Metric / PromQL | Thresholds & Display |
|---|---|---|---|
| **ZooKeeper Quorum Nodes Online** | Stat (`w=6`) | `count(up{job="zookeeper"} == 1)` | `3 → Green`, `2 → Amber (Quorum intact, no redundancy)`, `<=1 → Red (Quorum lost)` |
| **Kafka Brokers Online** | Stat (`w=6`) | `count(up{job="kafka"} == 1)` | `3 → Green`, `2 → Amber`, `<=1 → Red` |
| **Under-Replicated / Offline Partitions** | Stat (`w=6`) | `sum(kafka_server_replicamanager_underreplicatedpartitions)` / `sum(kafka_controller_kafkacontroller_offlinepartitionscount)` | `0 → Green`, `>0 → Red` |
| **Active Kafka Controller** | Stat (`w=6`) | `sum(kafka_controller_kafkacontroller_activecontrollercount)` | `1 → Green`, `!=1 → Red` |

#### Row 2 — Kafka Connect Distributed Workers (`y=4, h=8`)
| Panel | Type | Metric / PromQL | Visual Details |
|---|---|---|---|
| **Worker Task Ownership & Failover Timeline** | State Timeline (`w=12`) | `sum by (worker) (cdc_connect_worker_task_count)` | Visually highlights when `connect-1`, `connect-2`, or `connect-3` crashes (`0` tasks) and surviving workers absorb the Debezium task during Experiment #2. |
| **Connect Rebalances & Task State** | Time Series (`w=12`) | `rate(kafka_connect_worker_rebalance_completed_total[1m])` & `kafka_connect_connector_task_status` | Shows rebalance duration and connector pause/resume transitions. |

#### Row 3 — Broker I/O & Schema Registry Evolution (`y=12, h=8`)
| Panel | Type | Metric / PromQL | Visual Details |
|---|---|---|---|
| **Kafka Topic Bytes In / Out & ISR Shrink Rate** | Time Series (`w=12`) | `sum by (instance) (rate(kafka_server_brokertopicmetrics_bytesin_total[1m]))` & `rate(kafka_server_replicamanager_isrshrinks_total[1m])` | Confirms `min.insync.replicas=2` behavior under single-broker fault injection. |
| **Schema Registry Versions & Compatibility Rejections** | Time Series (`w=12`) | `schema_registry_registered_count`, `rate(schema_registry_compatibility_errors_total[1m])` (registrations the registry refused) and the `422` rate of the control-plane `compatibility-check` route in `http_server_requests_seconds_count` (the registry answers those checks with `200`) | Tracks schema evolution events and rejected incompatible schemas during Experiment #3 (`BACKWARD`, `FORWARD`, `FULL`, `NONE`, `*_TRANSITIVE`). |

---

## 6. Dashboard 3: Control Plane, Iceberg & Resource Budget (`cdc-control-plane-iceberg`)

### Layout Grid

#### Row 1 — Spring Boot 4 Control-Plane API & Security (`y=0, h=7`)
| Panel | Type | Metric / PromQL | Visual Details |
|---|---|---|---|
| **API Request Rate by Route & Status** | Time Series (`w=8`) | `sum by (uri, status) (rate(http_server_requests_seconds_count{application="control-plane-api"}[1m]))` | Highlights `2xx`, `4xx`, `5xx` traffic across `/api/v1/sources/**` and `/api/v1/experiments/**`. |
| **OAuth2 Auth & Idempotency Enforcement** | Time Series (`w=8`) | `sum by (result) (rate(control_plane_idempotency_total[1m]))` (`new`, `replayed`, `conflict`) + `401/403` auth failures | Proves Request-ID idempotency replay/conflict handling and JWT enforcement. |
| **Control-Plane API Latency (p50, p95, p99)** | Time Series (`w=8`) | `histogram_quantile(0.50/0.95/0.99, sum(rate(http_server_requests_seconds_bucket{application="control-plane-api"}[1m])) by (le))` and `sum(hikaricp_connections_active{application="control-plane-api"})` | Monitors API responsiveness and `postgres-control-plane` HikariCP pool usage. |

#### Row 2 — Iceberg Lakehouse & Incremental Snapshots (`y=7, h=8`)
| Panel | Type | Metric / PromQL | Visual Details |
|---|---|---|---|
| **Iceberg Commit Latency & Snapshot Rate** | Time Series (`w=12`) | `histogram_quantile(0.95, sum(rate(cdc_sink_iceberg_commit_duration_seconds_bucket[1m])) by (le, layer))` (`bronze`, `silver`) | Compares Bronze append speed vs Silver merge/dedup commit duration. |
| **Incremental Snapshot Progress** | Time Series (`w=8`) | `sum by (table) (cdc_snapshot_rows_scanned_total)` and `max(cdc_snapshot_active)` | Shows active snapshot windows and the rows read per table. |
| **MinIO Storage** | Stat (`w=4`) | `minio_bucket_usage_total_bytes{bucket="cdc-lakehouse"}` | S3 Parquet footprint growth. MinIO's scanner refreshes the value every few minutes. |

#### Row 3 — Colima 8 GiB Memory Budget & Container Guardrail (`y=15, h=8`)
| Panel | Type | Metric / PromQL | Visual Details |
|---|---|---|---|
| **JVM Heap Usage % Across Java Services** | Bar Gauge / Time Series (`w=12`) | `sum by (application, instance) (jvm_memory_used_bytes{area="heap"}) / sum by (application, instance) (jvm_memory_max_bytes{area="heap"})` | Monitors `kafka-1..3`, `connect-1..3`, `schema-registry`, `cdc-sink`, `control-plane-api` against tight `-Xmx` ceilings (`> 85%` Amber, `> 95%` Red). |
| **Resident Memory vs 8,192 MiB Ceiling** | Gauge (`w=5`) | `sum(process_resident_memory_bytes) + sum(minio_node_process_resident_memory_bytes)` | Live RSS against the `7,296 MiB` of configured limits (amber) and the `8,192 MiB` ceiling (red). Both PostgreSQL servers, `iceberg-rest` and `oauth2-server` export no process metrics; `docker stats` covers them. |
| **Resident Memory per Service** | Table (`w=7`) | The same metrics by `instance` | The services behind the gauge, largest first. |

#### Row 4 — Table Health & Sink Maintenance (`y=23, h=8`)
| Panel | Type | Metric / PromQL | Visual Details |
|---|---|---|---|
| **Iceberg Files per Table** | Time Series (`w=12`) | `sum by (table, content) (cdc_sink_iceberg_files)` | A healthy table looks like a saw-tooth: files pile up and compaction merges them. A line that only rises means that compaction has stopped. |
| **Sink Maintenance & Restarts** | Time Series (`w=12`) | `sum by (table) (rate(cdc_sink_maintenance_duration_seconds_sum[5m]))`, `sum(increase(cdc_sink_maintenance_failures_total[5m]))` and `sum(changes(process_start_time_seconds{job="cdc-sink"}[15m]))` | Share of the time spent on maintenance (about 17 % for all tables together at most), failed runs and restarts. |

---

## 7. Alert Rules & Visual Integration

All three mandatory Prometheus alert rules are surfaced in **Alertmanager**, Grafana **Alerting**, and the **Active Firing & Pending Alerts** panel on Dashboard 1:

| Alert Name | Severity | Expression Summary | `for` Duration | Recovery Visualized |
|---|---|---|---|---|
| `CdcConnectorDown` | `critical` | `min by (connector) (cdc_connect_connector_status{connector="retail-pg-source"}) < 1` or `sum by (connector) (cdc_connect_task_failed_count{connector="retail-pg-source"}) > 0` or `absent(cdc_connect_connector_status{connector="retail-pg-source"})` | `1m` | Resolves when connector + task return to `RUNNING (1)` |
| `CdcFreshnessP95Breach` | `critical` | `(histogram_quantile(0.95, sum(rate(cdc_end_to_end_freshness_seconds_bucket[5m])) by (le)) > 300) or ((time() - max(last_over_time(cdc_sink_heartbeat_last_source_ts_seconds[1h]))) > 300) or absent_over_time(cdc_sink_heartbeat_last_source_ts_seconds[1h])` | `1m` | The histogram term covers slow-but-flowing pipelines; the staleness term fires when events stop entirely (connector or sink outage), where the histogram returns no data; the `absent_over_time` term covers a sink down for > 1h or never started. Resolves when p95 ≤ 300s **and** a heartbeat newer than 300s has been committed |
| `CdcWalRetentionHigh` | `critical` | `max by (slot_name) (pg_replication_slot_wal_retained_bytes{slot_name="debezium_retail_slot"}) > 1073741824` | `1m` | Resolves once connector consumes backlog & advances `confirmed_flush_lsn` |

The terms of each rule are aggregated to the same labels. An alert keeps one identity, and so one firing entry in the alert history, when the term that matches changes.

`CdcConnectorDown` and `CdcFreshnessP95Breach` also fire on a fresh stack until a source is registered and its first heartbeat has reached Silver.

Two more alerts warn before the freshness SLO is breached. They were added after incident #16, in which the first alert came 9.5 minutes after the first crash:

| Alert Name | Severity | Expression Summary | `for` Duration | Meaning |
|---|---|---|---|---|
| `CdcSinkRestarting` | `critical` | `sum(changes(process_start_time_seconds{job="cdc-sink"}[15m])) >= 2` | none | Crash loop. The container status looks healthy between kills |
| `CdcConsumerLagGrowing` | `warning` | consumer lag of `cdc-sink` `> 10000` **and** `deriv(...[3m:15s]) > 0` | `1m` | The sink does not keep up. A backlog that shrinks does not fire |

### Evaluation Timing
- `infra/prometheus/prometheus.yml` sets `scrape_interval: 15s` and `evaluation_interval: 15s`. With `for: 1m`, an alert reaches `firing` ≈ 75–105 s after its condition becomes true; experiments hold a fault for ≥ 3 minutes before asserting `firing` ([testing.md §8](testing.md)).
- `CdcWalRetentionHigh` cannot be reached by retail traffic alone within an experiment window; Experiment #1 uses the `wal_ballast` load ([database.md §2.3](database.md)).

### Alertmanager Verification Receiver
- Alertmanager routes firing/resolved alert payloads to `POST /api/v1/alerts/webhook` on `control-plane-api` (authenticated with the `WebhookSecret` shared secret, [security.md §2.2](security.md)) so automated experiment tests and the Control-Plane audit trail can assert exact alert fire/resolve timestamps alongside Grafana screenshots/panel states.

---

## 8. Metric Ownership (Who Exports Every Metric Used Above)

JMX exporter agents listen on port 9404 and read their rules from `infra/jmx-exporter/`. Prometheus sets `instance` to the bare service name.

Every metric referenced in dashboards or alert rules MUST have exactly one owner below. A milestone that adds a panel or rule adds its metric here first.

| Metric (prefix) | Exporter / Owner | Mechanism |
|---|---|---|
| `cdc_end_to_end_freshness_seconds_*`, `cdc_sink_heartbeat_last_source_ts_seconds`, `cdc_sink_events_processed_total`, `cdc_sink_silver_apply_total`, `cdc_sink_dlq_records_total`, `cdc_sink_tombstones_skipped_total`, `cdc_sink_iceberg_commit_duration_seconds_*`, `cdc_sink_iceberg_files{table,content}`, `cdc_sink_maintenance_duration_seconds_*`, `cdc_sink_maintenance_failures_total`, `process_start_time_seconds` | `cdc-sink` | Micrometer → `/metrics` (Prometheus registry) |
| `cdc_connect_connector_status` (`1`/`0`/`-1`), `cdc_connect_task_failed_count`, `cdc_connect_worker_task_count{worker}` | `control-plane-api` `ConnectStatusPoller` | Polls Connect REST `/connectors/{name}/status` of every registered source every 15s (with the same worker failover list). The status is `1` only if the connector **and** all of its tasks are `RUNNING`, `0` if it is paused, and `-1` otherwise: failed, unassigned, without a task, unknown to Connect, or Connect unreachable; exported via `/actuator/prometheus`. If the API itself is down, `CdcConnectorDown` uses `absent(cdc_connect_connector_status)` as an additional `or` term |
| `cdc_experiment_active{experiment}`, `control_plane_idempotency_total`, `http_server_requests_seconds_*`, `hikaricp_connections_active` | `control-plane-api` | Micrometer → `/actuator/prometheus` |
| `cdc_snapshot_rows_scanned_total`, `cdc_snapshot_active` | Debezium (in `connect-1..3`) | JMX exporter javaagent rules renaming Debezium `debezium.postgres:type=connector-metrics,context=snapshot` MBeans. Initial and incremental snapshots both report there |
| `kafka_server_*`, `kafka_controller_*` | `kafka-1..3` | JMX exporter javaagent ([architecture.md §7](architecture.md)) |
| `kafka_connect_worker_rebalance_*`, `kafka_connect_connector_task_status` | `connect-1..3` | JMX exporter javaagent |
| `schema_registry_*` | `schema-registry` | JMX exporter javaagent. `schema_registry_compatibility_errors_total` counts the `4xx` answers to schema registrations |
| `zookeeper_*`, `up{job="zookeeper"}` | `zookeeper-1..3` | JMX exporter javaagent. The Confluent image does not ship ZooKeeper's `PrometheusMetricsProvider` |
| `kafka_consumergroup_lag` | `kafka-exporter` | Native |
| `pg_replication_slot_wal_retained_bytes{slot_name}` | `postgres-exporter` | **Custom query** in `infra/postgres-exporter/queries.yaml`: `SELECT slot_name, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS wal_retained_bytes FROM pg_replication_slots` |
| `pg_stat_bgwriter_buffers_alloc_total` | `postgres-exporter` | Native |
| `minio_bucket_usage_total_bytes`, `minio_node_process_resident_memory_bytes` | `minio` | Native `/minio/v2/metrics/bucket` and `/cluster`. `minio-bootstrap` generates the bearer token at startup for the metrics-only account `prometheus_metrics` |
| `jvm_memory_*`, `process_resident_memory_bytes` | Java services; the Go services export the latter too | Micrometer and `ProcessMemoryMetrics` (own services) / JMX exporter (Confluent services) |
