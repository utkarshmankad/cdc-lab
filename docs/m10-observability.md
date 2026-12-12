# M10: Prometheus, alerts, Alertmanager and Grafana

M10 makes the pipeline observable. Prometheus scrapes every service, three rules raise the mandatory alerts, Alertmanager sends them to the control-plane API, and Grafana shows three dashboards. The panels, rules and the owner of every metric are specified in [design.md](../design.md).

## Interfaces

| Interface | Address | Login |
|---|---|---|
| Grafana | `http://127.0.0.1:3000` | `admin`, password `GRAFANA_ADMIN_PASSWORD` from `.env` |
| Prometheus | `http://127.0.0.1:9090` | none, loopback only |
| Alertmanager | `http://127.0.0.1:9093` | none, loopback only |
| Kafka UI | `http://127.0.0.1:8082`, after `docker compose --profile ui up -d kafka-ui` | `admin`, password `KAFKA_UI_PASSWORD` from `.env` |
| Alert history | `GET /api/v1/alerts` | JWT with `cdc:read` |

An existing `.env` needs three new variables: `CDC_MINIO_METRICS_SECRET`, `GRAFANA_ADMIN_PASSWORD` and `KAFKA_UI_PASSWORD` (see `.env.example`).

## How the parts fit

1. **Metrics.**
   - `zookeeper-1..3`, `kafka-1..3`, `connect-1..3` and `schema-registry` run the JMX exporter agent that the Confluent images contain. It listens on port 9404. Its rules in [`infra/jmx-exporter/`](../infra/jmx-exporter) read only the MBeans the dashboards need.
   - `cdc-sink` and `control-plane-api` use Micrometer.
   - `postgres-exporter` adds the WAL retained per replication slot, with a [custom query](../infra/postgres-exporter/queries.yaml). `kafka-exporter` adds consumer lag.
   - MinIO wants a bearer token. `minio-bootstrap` creates the metrics-only account `prometheus_metrics` and writes its token to a volume that Prometheus mounts read-only. The file committed at `infra/prometheus/secrets/minio-metrics-token` is a placeholder, so that `promtool check config` can resolve the path.
2. **Connector state.** [`ConnectStatusPoller`](../modules/control-plane-api/src/main/java/com/cdclab/controlplane/ConnectStatusPoller.java) asks Kafka Connect every 15 s about each registered connector and tries the workers in turn. A connector counts as running only if all of its tasks do.
3. **Alerts.** [`cdc.rules.yml`](../infra/prometheus/cdc.rules.yml) holds the three rules. [`cdc.test.yml`](../infra/prometheus/tests/cdc.test.yml) tests them with `promtool test rules` in Phase 4.
4. **History.** Alertmanager posts to the API's internal listener with the `WebhookSecret` header. Repeated notifications of the same alert are stored once.

### Kafka UI

[Kafbat UI](https://github.com/kafbat/kafka-ui) 1.5.1 shows topics, Avro-decoded messages, consumer groups with their lag, schemas and connectors. It starts on demand and needs 512 MiB. It is read-only: use the control-plane API to pause, resume or register a source. Prometheus does not scrape it, because an on-demand target would be down most of the time.

On a fresh stack `CdcConnectorDown` and `CdcFreshnessP95Breach` fire after a minute, until a source is registered and its first heartbeat reaches Silver. This is intended: nothing is being captured.

## Tests

- **Phase 4:** `observability_config.bats` runs the rule tests and checks the scrape targets, image pins, memory limits, published ports, accounts, dashboard layout, and that every metric used has an owner in design.md.
- **Unit:** `ConnectStatusPollerTest`, `ProcessMemoryMetricsTest`.
- **Integration:** `ControlPlaneContractIT` covers the connector, experiment and idempotency metrics and the Prometheus endpoint. `LakehouseBootstrapIT` checks that the metrics token opens the metrics endpoints and nothing else.

## Acceptance evidence (2026-12-12, Colima aarch64, all 22 core containers)

- **Start.** From empty volumes all 22 long-running containers were healthy in 35 s. All 19 scrape targets were `UP`.
- **One outage, three alerts.** The connector was paused through the API, and 45,000 rows were written to `wal_ballast`. Times are UTC, from a 15 s poll of Prometheus.

  | Alert | Firing | Resolved | Remark |
  |---|---|---|---|
  | `CdcConnectorDown` | 14:51:07 | 14:56:22 | Paused at 14:49:45, resumed at 14:56:07. |
  | `CdcWalRetentionHigh` | 14:51:52 | 14:56:37 | Peak 1.46 GiB; the slot drained within 30 s of the resume. |
  | `CdcFreshnessP95Breach` | 14:55:52 | 15:01:22 | Fired through heartbeat age. It stayed for 5 minutes after the recovery, see below. |

- **Alert history.** `GET /api/v1/alerts` held exactly one firing and one resolved entry per alert of this outage, with the same start time.
- **Earlier runs.** A pause alone fired `CdcConnectorDown` about 70 s later, and it resolved within 20 s of the resume. After `docker kill connect-1` the poller kept reporting through the other workers: the task was seen on `connect-3` within 52 s, and no alert fired.
- **Dashboards.** Every panel query was run through Grafana's datasource proxy and returned data. All three dashboards were checked in a browser. Without a login Grafana answers 401.
- **Resources.** No container was restarted or OOM-killed. Kafka is the closest to its limit, at 460 of 512 MiB.
- **Kafka UI.** All 3 brokers, 12 topics and the connector are listed, and messages of `cdc.public.orders` are decoded. Creating a topic and pausing the connector are refused with 405. Without a login every page redirects to the login form. Ten rounds of five parallel searches over the data topics peaked at 419 of 512 MiB, with no restart.
- **Tests.** 204 unit and 16 integration tests and 122 Bats tests pass. SpotBugs finds 0. Merged coverage (lines / branches): `common-observability` 100% / 100%, `cdc-sink` 96% / 93%, `control-plane-api` 93% / 86%.
- **Images.** Trivy finds no fixable HIGH or CRITICAL vulnerability in `control-plane-api` and `cdc-sink`.

`CdcFreshnessP95Breach` evaluates the p95 over 5 minutes. After a long outage the drained backlog counts as late, so the alert can outlast the recovery by up to 5 minutes. The 1-minute p95 on the dashboard was back at 2 s long before.

### Tentative RCA 1: a firing alert was stored with an end time in year 1

- **Observed symptoms:** `GET /api/v1/alerts` returned `endsAt = 0001-01-01T00:00:00Z` for the first real `CdcConnectorDown`.
- **Root cause:** Alertmanager sends Go's zero time while an alert is firing. The M09 tests left the field out, so the API stored what it received. **Confidence:** high; the stored row shows it.
- **Remediation:** the API stores no end time for a firing alert. The integration test now sends the zero time.

### Tentative RCA 2: the sink's integration tests could not start MinIO's bootstrap

- **Observed symptoms:** all three `cdc-sink` integration test classes failed with "Container startup failed" for the `minio-client` image.
- **Root cause:** the tests run the real `bootstrap.sh`, which now requires the metrics secret and the token directory. The test fixture did not set them. **Confidence:** high.
- **Remediation:** the fixture sets both, and a new test uses the token.

### Tentative RCA 3: kafka-ui was OOM-killed during message searches

- **Observed symptoms:** with a limit of 384 MiB the container restarted under three parallel searches; `OOMKilled=true`.
- **Root cause:** the JVM allows direct buffers as large as the heap (192 MiB) on top of heap and metaspace. **Confidence:** medium. The kill is certain; the share of each memory area was not measured.
- **Remediation:** direct buffers are capped at 64 MiB and the limit is 512 MiB. A heavier load then levelled off near 420 MiB.

## Known limits

- **Resident memory.** Both PostgreSQL servers, `iceberg-rest` and `oauth2-server` export no process metrics. The memory panels leave them out; use `docker stats`.
- **Image scans.** Phase 12 scans the project's own images only. A local Trivy 0.77.0 scan on 2026-12-12 found fixable HIGH findings in the third-party images Prometheus (2), Alertmanager (2), Grafana (10), kafka-exporter (1) and Kafbat UI (11, plus 2 CRITICAL in its bundled Spring WebFlux: CVE-2026-47890 and CVE-2026-47892). Each is the newest patch of its release line. The UI runs on demand, on loopback, read-only and behind a login; do not expose it further before a fixed release is pinned. Review the pins when upstream rebuilds them.
- **Bucket size.** MinIO's scanner refreshes the bucket size only every few minutes.
