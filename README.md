# `cdc-lab`: High-Availability Change Data Capture & Apache Iceberg Lakehouse Lab

`cdc-lab` is a self-contained, local Change Data Capture (CDC) experimentation platform designed to run on a 24 GB Mac (Colima) within a strict **≤ 8 GiB (8,192 MiB)** total container memory budget.

It streams real-time retail transactions (`products`, `orders`, `order_items`, `price_changes`) from PostgreSQL 16 (`pgoutput`) through a fault-tolerant **3-node ZooKeeper + 3-broker Kafka + 3-worker Debezium Kafka Connect** pipeline and **Confluent Schema Registry (Avro)** into a **Java 21 idempotent sink** writing Medallion **Apache Iceberg v2** columnar tables (`retail_bronze` & `retail_silver`) on MinIO. A **Spring Boot 4 Control-Plane API** (secured with OAuth2 JWTs, `Idempotency-Key` idempotency, and cursor pagination) manages connector lifecycles and incremental snapshots, while **Prometheus, Alertmanager, and Grafana** monitor SLOs and alert thresholds during controlled failure experiments.

---

## 1. End-to-End Data Flow

```mermaid
flowchart LR
    PG["postgres-source\nPostgreSQL 16\n(pgoutput WAL)"] -->|"Logical Replication"| KC["connect-1..3\nDebezium PG Connector\n(Avro)"]
    KC <-->|"Schema Validation"| SR["schema-registry\n(BACKWARD/FORWARD/FULL/NONE)"]
    KC -->|"acks=all, RF=3, minISR=2"| KAF["kafka-1..3 + zookeeper-1..3\n(HA Streaming)"]
    KAF -->|"Manual Offset Commit"| SINK["cdc-sink\n(Java 21 + Iceberg SDK)"]
    SINK -->|"Poison Pills"| DLQ["cdc.dlq"]
    SINK -->|"1. Raw Append"| BRONZE["retail_bronze.*\n(Iceberg Parquet on MinIO)"]
    SINK -->|"2. LSN-Guarded RowDelta"| SILVER["retail_silver.*\n(Iceberg v2 Deduplicated)"]
    API["control-plane-api\n(Spring Boot 4 + OAuth2)"] -->|"Lifecycle / Signal"| KC & PG
    API -->|"State & Idempotency"| PGCP["postgres-control-plane\n(PostgreSQL 16)"]
    PROM["Prometheus + Alertmanager"] --> GRAF["Grafana\n(3 Dashboards)"]
```

1. **Capture:** Retail DML on `postgres-source` (`products`, `orders`, `order_items`, `price_changes`) plus periodic `cdc_heartbeat` and `debezium_signal` rows are written to the PostgreSQL WAL (`wal_level=logical`).
2. **Stream & Schema Enforcement:** The active Debezium task across the 3-worker Connect cluster reads via `pgoutput` slot `debezium_retail_slot`, serializes payloads to Avro via Schema Registry, and produces keyed events to the 3-broker Kafka cluster (`RF=3`, `min.insync.replicas=2`).
3. **Bronze & LSN-Guarded Silver Sink:** `cdc-sink` (Java 21) consumes micro-batches with manual offset commits:
   - Unrecoverable/malformed records are routed to `cdc.dlq` with sanitized metadata, advancing offsets cleanly.
   - Valid records append to `retail_bronze.*` (permitting upstream at-least-once duplicates).
   - `retail_silver.*` applies atomic Iceberg v2 `RowDelta` upserts/soft-deletes guarded on `source_lsn` and commit order, guaranteeing replays leave Silver state unchanged and incremental snapshot reads (`op='r'`) **never overwrite** newer live streaming writes (`c`, `u`, `d`).
   - Kafka offsets commit **only after** Iceberg commits succeed.
4. **Control & Observability:** `control-plane-api` (backed by its own `postgres-control-plane` DB) exposes OAuth2-protected REST endpoints to register, pause, resume, and incrementally re-snapshot sources. Prometheus scrapes all planes, enforces 3 SLO alerts (`CdcConnectorDown`, `CdcFreshnessP95Breach > 5m`, `CdcWalRetentionHigh > 1 GiB`) and 2 early warnings (`CdcSinkRestarting`, `CdcConsumerLagGrowing`), notifies Alertmanager → Control-Plane webhook, and powers 3 Grafana dashboards.

---

## 2. Tech Stack & Key Technology Choices

| Component | Technology | Why This Choice Was Made |
|---|---|---|
| **Backend & Sink** | **Java 21 LTS** + **Spring Boot 4.x** (latest supported release, pinned at M01) + **Maven** | Required backend language; strong static/security ecosystem (Spotless, Checkstyle, SpotBugs, FindSecBugs, JaCoCo) and native Iceberg Java SDK support. |
| **Target Lakehouse** | **Apache Iceberg v2** + **MinIO (S3)** + **Iceberg REST Catalog** + **DuckDB CLI** | Chosen over Snowflake and Athena (cloud-only SaaS with no local Docker runtime). Runs 100% locally in Docker Compose with columnar Parquet files, ACID snapshots, v2 row-level deletes/upserts, field-ID schema evolution, and Medallion deduplication. |
| **Source & Control DB** | **PostgreSQL 16** (2 isolated instances) | Native `pgoutput` logical decoding on `postgres-source`; dedicated `postgres-control-plane` DB keeps Flyway-managed API/idempotency/Iceberg catalog metadata cleanly separated. |
| **HA Streaming** | **ZooKeeper (3x)** + **Kafka (3x)** + **Kafka Connect (3x)** | True HA quorum and replication (`RF=3`, `minISR=2`, `unclean.leader.election.enable=false`) enabling real 1-node crash/rebalance experiments inside ≤ 8 GiB. |
| **Schema Governance** | **Confluent Schema Registry (Avro)** | Full compatibility matrix testing (`BACKWARD`, `FORWARD`, `FULL`, `NONE`, and `*_TRANSITIVE`) paired with expand-and-contract Iceberg `UpdateSchema` evolution. |
| **Auth** | **`mock-oauth2-server` (RS256 JWT + JWKS)** | ~192 MiB lightweight OIDC issuer enforcing 15m TTL, strict `iss`/`aud`, and `cdc-reader` / `cdc-operator` / `cdc-admin` scopes without Keycloak's 700+ MiB footprint. |
| **Observability** | **Prometheus + Alertmanager + Grafana + Exporters** | Complete SLO tracking with `cdc_heartbeat` liveness so idle traffic never triggers false freshness alerts. |

---

## 3. Project Documentation Index

| Document | Purpose |
|---|---|
| [specs.md](specs.md) | Core functional/non-functional specifications, 22-container memory budget (7,808 MiB with the on-demand services, 7,968 MiB with the one-shot bootstrap), and 16-phase CI requirement |
| [architecture.md](architecture.md) | System planes, Maven module layout, Iceberg LSN-guard write path, and JVM memory tuning |
| [database.md](database.md) | PostgreSQL 16 retail ERD, Apache Iceberg Bronze/Silver schemas, and Control-Plane Flyway ERD |
| [api.md](api.md) | REST API contracts, `Idempotency-Key`, cursor pagination, and uniform `{errorCode, message, logs, logsDump}` errors |
| [design.md](design.md) | 3 Grafana dashboards, PromQL queries, thresholds, and alert visualizations |
| [security.md](security.md) | POC vs. Production Hardening Baseline, RBAC client profiles, least-privilege DB/S3 accounts, and data-flow guardrails |
| [testing.md](testing.md) | Unit, Testcontainers, contract, JaCoCo 80% coverage, smoke, and 5x flash-sale burst performance test plan |
| [debugging.md](debugging.md) | "Diagnose Before Mutating" rules, 6-step triage checklist, Tentative RCA template, and outage runbooks |
| [branching.md](branching.md) | Trunk-Based Development policy: short-lived branches, squash-merge, Phase 16 required check, and branch cleanup |
| [AGENTS.md](AGENTS.md) | AI SDLC agent execution rules and architectural/security guardrails |
| [plan.md](plan.md) | Milestone backlog M00–M17 with the verification of each milestone |
| [CHANGELOG.md](CHANGELOG.md) | Every change with its files, root-cause analyses, verification and PR |
| [docs/acceptance-v1.0.0.md](docs/acceptance-v1.0.0.md) | The 7 acceptance criteria of [specs.md §6](specs.md) with the CI runs and experiments that prove them |
| [docs/release-notes-v1.0.0.md](docs/release-notes-v1.0.0.md) | What `v1.0.0` contains, its limits and how to upgrade a local stack |

---

## 4. Local Setup Guide (macOS + Colima)

Every command in this section was run from a clean clone on a new Colima VM before `v1.0.0` ([plan.md M17](plan.md)).

### Prerequisites
- **macOS (24 GB RAM)** with **Colima**, `docker` and `docker compose`
- **Java 21** (for example Temurin). The build refuses any other version; Maven itself comes with the repository (`./mvnw`).
- **Python 3.10+**, `curl` and `jq`, for the test and experiment scripts
- **GitHub CLI (`gh`)**, only to work with pull requests and CI runs

### Step 1: Start Colima with Headroom
The VM needs room for the Docker daemon plus every container limit: 7,968 MiB with all profiles, at most 8,192 MiB.
```bash
colima start --cpu 6 --memory 12 --disk 60
```
Colima shares only your home folder with the VM. Clone the repository below it: Compose cannot mount the configuration files of a clone in `/tmp` or another folder outside it.

### Step 2: Configure Environment & Build
```bash
git clone https://github.com/utkarshmankad/cdc-lab.git
cd cdc-lab
cp .env.example .env
./mvnw clean verify -DskipITs
```
If `java -version` does not print 21, point Maven at a Java 21 installation first, for example `export JAVA_HOME=$(/usr/libexec/java_home -v 21)`. The `.env` values are synthetic local defaults; never reuse them elsewhere.

### Step 3: Launch the 22-Container HA Stack
```bash
docker compose up -d --wait
docker compose ps
docker stats --no-stream   # Verify total container memory <= 8,192 MiB
```
The first start builds the local images and downloads the others, which takes about 10 minutes. The one-shot `minio-bootstrap` creates the lakehouse bucket and service accounts and then exits with code 0.

### Step 4: Obtain an OAuth2 Token & Register the Source Connector
```bash
# Host header makes the token's `iss` match the issuer the API validates (http://oauth2-server:8085/default)
TOKEN=$(curl -s -X POST http://localhost:8085/default/token \
  -H "Host: oauth2-server:8085" \
  -d "grant_type=client_credentials&client_id=cdc-operator&client_secret=operator-secret&scope=cdc:read cdc:write" \
  | jq -r .access_token)

curl -X POST http://localhost:8080/api/v1/sources \
  -H "Authorization: Bearer $TOKEN" \
  -H "Idempotency-Key: $(uuidgen)" \
  -H "Content-Type: application/json" \
  -d @infra/kafka-connect/retail-source-request.json
```
The answer is `201 Created` with the new `sourceId`. `operator-secret` is the synthetic secret of the local mock issuer. The token is valid for 15 minutes.

### Step 5: Verify Data Flow & Open Dashboards
Read the source until its status is `RUNNING`. Only this detail request asks Kafka Connect; the list shows the status stored at the last request.
```bash
SOURCE_ID=$(curl -s http://localhost:8080/api/v1/sources -H "Authorization: Bearer $TOKEN" | jq -r '.items[0].sourceId')
curl -s http://localhost:8080/api/v1/sources/$SOURCE_ID -H "Authorization: Bearer $TOKEN" | jq -r .status
```
Insert a synthetic product:
```bash
docker exec -i postgres-source sh -c 'PGPASSWORD="$CDC_TRAFFIC_GEN_PASSWORD" psql -X -h 127.0.0.1 -U traffic_gen_user -d retail' <<'SQL'
INSERT INTO products (product_id, sku, name, price_cents)
VALUES (gen_random_uuid(), 'demo-' || gen_random_uuid(), 'Demo product', 999);
SQL
```
Wait about a minute, then count the rows the sink has written to Silver. The first change after registration takes longest, because Kafka creates the topics with it and the sink then subscribes to them; repeat the query if `products` is still 0.
```bash
curl -s http://localhost:9090/api/v1/query \
  --data-urlencode 'query=sum by (table) (cdc_sink_silver_apply_total{outcome="upserted"})' \
  | jq -r '.data.result[] | "\(.metric.table) \(.value[1])"'
```
`products` counts one row more than before the insert. The smoke test below checks the rows themselves in Bronze and Silver.

- **Grafana:** `http://localhost:3000`, user `admin` with `GRAFANA_ADMIN_PASSWORD` from `.env` (3 provisioned dashboards: `CDC Pipeline Overview & SLOs`, `HA Streaming Cluster & Kafka Connect`, `Control Plane, Iceberg & Resource Budget`)
- **Kafka UI** (on demand: `docker compose --profile ui up -d kafka-ui`)**:** `http://localhost:8082` (read-only topics, decoded messages, consumer lag, schemas and connectors)
- **Prometheus:** `http://localhost:9090`
- **Alertmanager:** `http://localhost:9093`
- **Control-Plane OpenAPI:** `http://localhost:8080/swagger-ui.html`

MinIO and the Iceberg catalog publish no port on the host. The smoke test and the experiments read the lakehouse with a pinned DuckDB CLI in a container on the Compose network.

Use `docker compose down` to stop the stack and keep its data, or `docker compose --profile '*' down -v` to delete it as well.

### Run the Phase 14 smoke test

The smoke test replaces steps 3 to 5 on a stack without a registered source. It needs a fresh, isolated Docker environment with Linux amd64 or arm64 containers, Python 3.10+ and curl. After Step 2, remove any earlier stack with `docker compose --profile '*' down -v`, then run:

```bash
docker compose build
scripts/ci/smoke.sh
```

The test starts the full stack with the built images, registers `retail-pg-source` and inserts four synthetic rows. It caches the checksum-verified DuckDB 2.0.1 CLI and extensions under `target/smoke`. The first run needs access to GitHub releases and DuckDB extensions. The 30-second data check starts after the source transaction commits.

The stack stays up for inspection. Repeat runs within the API idempotency window reuse the registration and write fresh UUIDs. A source registered by hand in Step 4 makes the test fail with `HTTP Error 409`. Use `docker compose down` to stop the local stack and retain its volumes.

### Run the stack with TLS

The TLS stack encrypts and authenticates the links between ZooKeeper, Kafka, Connect, Schema Registry, PostgreSQL, MinIO and the Iceberg catalog ([security.md §1.1](security.md)). It is an overlay, so it replaces the default stack instead of running beside it. Remove the default stack with its volumes first: a connector that was registered without TLS cannot connect to the encrypted database.

```bash
docker compose --profile '*' down -v
docker compose build
scripts/ci/smoke-tls.sh
```

The script creates certificates in `.pki/`, runs the smoke test on the encrypted stack, and checks that unencrypted and unauthorized access is refused. To start the stack without the test:

```bash
scripts/dev/gen-local-pki.sh
export COMPOSE_FILE=docker-compose.yml:docker-compose.tls.yml
docker compose up -d --wait
```

`COMPOSE_FILE` makes every later `docker compose` command in this shell use the overlay; `unset COMPOSE_FILE` returns to the default stack. The certificates are valid for 90 days. After creating new ones, recreate the stack with `docker compose up -d --force-recreate --wait`.

---

## 5. Controlled Failure Experiments & Performance Test

### Phase 15 on Colima

Use a fresh isolated stack after Step 2, with Python 3.10+, curl and the same DuckDB download access as Phase 14. The test registers the source. Leave the optional UI profile off.

```bash
docker compose --profile load build
docker compose up -d --wait
docker compose --profile load up -d --wait traffic-generator
scripts/experiments/perf-flash-sale.sh
```

The load service waits for the script to start traffic after registration. Two clients poll source status while the generator runs 120 seconds at 60 changes/s, 120 seconds at 300 changes/s plus 500 launch inserts, then 60 seconds at 30 changes/s. The script exits nonzero on any [Phase 15 threshold](testing.md#72-mandatory-passfail-thresholds) failure. It writes synthetic fixtures and checks soft deletion only for its own probe keys. Run `docker compose --profile load down` when finished to stop the stack and keep its volumes.

### Experiment scripts
Start the stack and the on-demand load generator first, then run automated experiments from `scripts/experiments/` (see [testing.md §8](testing.md) for pass/fail criteria):
```bash
docker compose up -d --wait
docker compose --profile load up -d --wait traffic-generator
scripts/experiments/connector-outage.sh   # about 13 minutes
scripts/experiments/sink-outage.sh        # about 3 minutes
scripts/experiments/worker-crash.sh       # about 4 minutes
scripts/experiments/schema-evolution.sh   # about 2 minutes
scripts/experiments/incremental-snapshot.sh   # about 1 minute
```
Each script registers the source if needed, starts and stops its own load of 60 changes/s, undoes its fault even when it fails or is interrupted, and records the run with its measurements in `GET /api/v1/experiments`. Grafana marks the run on every dashboard. The scripts need the same tools as Phase 15, an empty DLQ and a source in state `RUNNING`.

1. `connector-outage.sh` — Pause the connector and churn `wal_ballast` until `CdcConnectorDown`, `CdcWalRetentionHigh` and `CdcFreshnessP95Breach` all fire; resume, then verify zero data loss and that all three resolve.
2. `worker-crash.sh` — `docker kill connect-1` (and the task owner, if that is another worker), verify that the task moves to a surviving worker within 30 s; then kill the ZooKeeper leader and the active Kafka controller in turn. Verify that changes keep flowing and none is lost.
3. `schema-evolution.sh` — Add `products.category` under load with `traffic-generator schema-evolve` (Iceberg, then the compatibility check, then the source) and verify that its values reach Silver without downtime. Then check four candidate schemas in all 7 compatibility modes. The column stays afterwards; the next run clears and drops it in the source first. The command below evolves the schema without the experiment.
4. `incremental-snapshot.sh` — Trigger an incremental snapshot of `products` through the API while the same rows are updated and deleted, and while a transaction stays open across the snapshot; verify that Silver keeps the latest live change of every row. Each run leaves 9,979 more products in the source.
5. `sink-outage.sh` — Stop `cdc-sink` for 60 s, verify lag accumulation, then zero offset loss & idempotent catch-up on restart.
6. `perf-flash-sale.sh` — Execute baseline + **5x Flash-Sale Burst** (500 new products + rapid `price_changes` + `orders` spikes).

`schema-evolve` needs the password of the table owner, which the load service does not have. This passes it to a one-off container only:
```bash
( set -a; . ./.env; CDC_OPERATOR_CLIENT_SECRET=operator-secret
  docker compose --profile load run --rm --no-deps \
    -e CDC_SCHEMA_EVOLVER_PASSWORD -e CDC_OPERATOR_CLIENT_SECRET traffic-generator schema-evolve )
```

---

## 6. CI/CD & POC Disclaimer
All PRs are gated by a **16-phase CI/CD pipeline** covering repo hygiene, style, Java 21 compile, unit tests, Testcontainers integration tests, OpenAPI/Avro contracts, SpotBugs + FindSecBugs, CodeQL, dependency & container scans, 80% JaCoCo coverage, smoke tests, and 5x flash-sale performance validation.

Pull requests run Phases 1–16; Phase 16 (`CI gate`) is the required check. Every night at 02:00 UTC the workflow also runs the five failure experiments and the TLS smoke test on `main`. When the experiments or the TLS smoke test fail, the job opens an issue labelled `ci-nightly-failure`, and no release tag is created while one is open ([branching.md §5](branching.md)). A nightly run that fails before those jobs opens no issue, so check the run itself before a release.

> **Note:** `cdc-lab` is a local Proof-of-Concept (POC). Before deploying to production, apply the **Production Hardening Baseline** described in [security.md](security.md).
