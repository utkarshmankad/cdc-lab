# Security Specification & Data-Flow Guardrails: `cdc-lab`

## 1. Security Scope & Deployment Posture
`cdc-lab` is a **local Proof-of-Concept (POC)** CDC platform running inside an isolated Docker Compose bridge network (`cdc-net`). Because it is a POC application, formal enterprise CVE-blocking SLAs and public bug-bounty disclosure workflows are out of scope; however, strong authentication, least-privilege access, input validation, and data-flow hygiene are enforced by design.

- **Local POC Transport (`cdc-net`):** Inter-service communication (ZooKeeper, Kafka, Kafka Connect, Schema Registry, PostgreSQL, MinIO, Iceberg REST) runs inside the isolated `cdc-net` Docker bridge network to stay within the **≤ 8,192 MiB** Colima memory budget. The optional **TLS stack** (§1.1) encrypts and authenticates these links.
- **Production Hardening Baseline:** When promoted beyond a POC to production, the deployment MUST enforce:
  1. **TLS 1.3 / mTLS** for all service-to-service traffic (Kafka listeners, Connect REST, Schema Registry, PostgreSQL `sslmode=verify-full`, MinIO HTTPS, Iceberg REST).
  2. **SASL/SCRAM-SHA-512** (or mTLS) authentication and Kafka ACLs per topic/consumer group.
  3. **External Production OIDC/OAuth2 IdP** replacing `mock-oauth2-server`.
  4. **External Secrets Manager / KMS** (no `.env` plaintext credentials) and strict network segmentation.

### 1.1 TLS Stack
`docker-compose.tls.yml` is an overlay for the default stack that shows items 1 and 2 of the baseline locally ([README §4](README.md)). `scripts/ci/smoke-tls.sh` proves it every night ([testing.md §6.1](testing.md)).

| Link | Encryption | Who may connect |
|---|---|---|
| ZooKeeper quorum; brokers → ZooKeeper (2281) | TLS 1.3 | Cluster certificates only |
| Broker ↔ broker, operator scripts (9093) | TLS 1.3 | Cluster certificates only |
| Kafka clients (9092) | TLS 1.3 | SASL/SCRAM-SHA-512 accounts, limited by ACLs (§4) |
| Kafka Connect REST | TLS 1.3 | Control certificates (Connect workers, Control-Plane API, Kafka UI) and cluster certificates |
| Schema Registry | TLS 1.3 | Any lab certificate that is valid for clients |
| Both PostgreSQL servers | TLS 1.3, clients use `sslmode=verify-full` | SCRAM-SHA-256 password; connections without TLS match no `pg_hba.conf` rule |
| MinIO | TLS 1.3 with every lab client | S3 account. MinIO has no setting that refuses TLS 1.2 |
| Iceberg REST catalog | TLS 1.3 | Reads: anyone on `cdc-net`, because the DuckDB checks cannot present a certificate. Changes: the certificates of `cdc-sink` and `traffic-generator` only |

- **Certificates:** `scripts/dev/gen-local-pki.sh` creates them on the machine that uses them, in `.pki/`, which Git ignores. They are valid for 90 days. The CA keys are deleted after the last certificate is signed. Each service mounts only its own private key.
- **Three CAs:** the cluster CA signs the certificates of ZooKeeper, the brokers and the operator (`lab-admin`), and ZooKeeper and the brokers' internal listener trust no other. A stolen certificate of an application therefore does not open ZooKeeper, which stores the SCRAM credentials. The control CA does the same for Connect REST, which can run any connector. The databases, MinIO and the Iceberg catalog have certificates that are valid for servers only.
- **Accepted limits:** Schema Registry has no authorization in this edition, so every client with a certificate can also write schemas. Connect REST does not tell its callers apart either; Kafka UI is read-only by its own configuration.
- **Private keys in `.pki/`** are readable by every user inside the container that mounts them, because the images run as different users. The directory is closed to other users of the host. This is acceptable for throw-away local keys only.
- **Not shown locally:** the external IdP and the secrets manager (items 3 and 4), network segmentation, and TLS for the Control-Plane API, the test issuer, the metrics endpoints and the web interfaces. Passwords still come from `.env`.

---

## 2. Authentication & Token Validation

### 2.1 Control-Plane API (`control-plane-api`)
- **Flow:** OAuth2 `client_credentials` grant issuing **RS256-signed JWTs** via `oauth2-server` JWKS endpoint.
- **Token Lifetime:** Short-lived access tokens with **15-minute (900s) max TTL** and **≤ 30s clock skew**.
- **Strict Claim Validation:** Every protected request validates:
  - Signature against live JWKS key set
  - Exact `iss` (issuer) match
  - Exact `aud` (audience = `cdc-lab-control-plane`) match
  - `exp` / `nbf` validity
  - Required `scope` and `roles` claims
- **Fixed Issuer & Hostname:** `control-plane-api` validates `iss = http://oauth2-server:8085/default` and fetches JWKS from `http://oauth2-server:8085/default/jwks`. Because `mock-oauth2-server` derives `iss` from the request `Host` header, host-side clients request tokens from `http://localhost:8085/default/token` with `Host: oauth2-server:8085`.
- **POC Limitation — Client Authentication:** `mock-oauth2-server` does not verify client secrets; the `cdc-reader` / `cdc-operator` / `cdc-admin` profiles are realized by per-client token callbacks in `infra/oauth2-server/config.json` that set `scope`, `roles`, `aud`, and the 900s TTL. Anyone who can reach port 8085 can therefore mint any profile's token. RBAC is enforced on the **API side** and is real; client authentication is not. The Production Hardening Baseline (external OIDC IdP) closes this gap.

### 2.2 Alertmanager Webhook (`/api/v1/alerts/webhook`)
- Protected by **both** internal `cdc-net` Docker network isolation and a **static shared secret**: Alertmanager's native `webhook_config.http_config.authorization` (`type: WebhookSecret`, `credentials_file` mounted as a Compose secret from `.env`) sends `Authorization: WebhookSecret <secret>`, verified with constant-time comparison. Alertmanager cannot sign request bodies, so HMAC is not used. The custom `WebhookSecret` scheme (not `Bearer`) keeps Spring's bearer-token resolver from treating it as a JWT, and the endpoint is served by a separate `SecurityFilterChain` without the OAuth2 resource server.
- This is the single documented exception to JWT validation and `Idempotency-Key` ([AGENTS.md §3.3](AGENTS.md)). Replays are deduplicated on SHA-256 of `groupKey` + `status` + each alert's `fingerprint` and `startsAt` (`alert_events.dedup_hash`, unique).

---

## 3. Authorization & User/Client Access Rules (RBAC)

Access to the Control-Plane API is partitioned across three distinct OAuth2 client profiles:

| Client Profile | Role | Granted Scopes | Permitted Operations |
|---|---|---|---|
| `cdc-reader` | `ROLE_VIEWER` | `cdc:read` | Read-only `GET` access to `/sources`, `/sources/{id}/snapshots`, `/schemas/{subject}`, `/audits`, `/dlq`, `/experiments`, `/alerts`. |
| `cdc-operator` | `ROLE_OPERATOR` | `cdc:read`, `cdc:write` | All `cdc-reader` permissions + `POST /sources`, `pause`, `resume`, `snapshots`, `POST/PATCH /experiments`, `POST /schemas/{subject}/compatibility-check`, and `PUT /schemas/{subject}/compatibility` (`BACKWARD`, `FORWARD`, `FULL`, `*_TRANSITIVE`). |
| `cdc-admin` | `ROLE_ADMIN` | `cdc:read`, `cdc:write`, `cdc:admin` | All `cdc-operator` permissions + destructive `DELETE /sources/{sourceId}` and switching Schema Registry compatibility to `NONE`. |

### Endpoint Access Matrix
- `GET /api/v1/**` → requires `cdc:read` (`ROLE_VIEWER`+)
- `POST /api/v1/sources`, `POST .../pause`, `POST .../resume`, `POST .../snapshots`, `POST/PATCH /api/v1/experiments`, `POST /api/v1/schemas/{subject}/compatibility-check`, `PUT /api/v1/schemas/{subject}/compatibility` (any mode except `NONE`) → requires `cdc:write` (`ROLE_OPERATOR`+)
- `PUT /api/v1/schemas/{subject}/compatibility` (mode `NONE`) and `DELETE /api/v1/sources/{sourceId}` → requires `cdc:admin` (`ROLE_ADMIN`)
- `/actuator/health`, `/actuator/prometheus`, `/v3/api-docs/**`, `/swagger-ui/**` → unauthenticated read-only endpoints (health, Prometheus scrape, API docs)
- `POST /api/v1/alerts/webhook` → shared secret only (§2.2)

### Observability Interfaces
- Grafana (`127.0.0.1:3000`) requires the `admin` login from `.env`; sign-up and anonymous access are off.
- Kafka UI (`127.0.0.1:8082`, profile `ui`) requires the `admin` login from `.env` and runs read-only: it cannot produce, delete, or change topics, offsets, schemas or connectors. Its login shows every topic payload, so the synthetic-data rule of §6.1 applies.
- Prometheus (`127.0.0.1:9090`) and Alertmanager (`127.0.0.1:9093`) have no authentication. They are published on loopback only. The Production Hardening Baseline puts them behind TLS and authentication.

---

## 4. Least-Privilege Infrastructure Service Accounts

No application service connects as PostgreSQL `SUPERUSER` or MinIO root administrator. The Kafka accounts exist on the TLS stack, where the brokers deny whatever no ACL allows (`infra/tls/kafka-access.sh`); the default stack has no Kafka authentication:

| Component | Service Account | Granted Privileges (Least Privilege) | Denied / Guarded |
|---|---|---|---|
| `postgres-source` | `debezium_replicator` | `LOGIN`, `REPLICATION`, `SELECT` on retail tables; `SELECT, INSERT, DELETE` on `debezium_signal` (incremental-snapshot open/close watermark rows); `INSERT, UPDATE` only on `cdc_heartbeat` | No `SUPERUSER`, no DDL (`CREATE`/`ALTER`/`DROP`); does not own `cdc_retail_pub`, so the connector runs with `publication.autocreate.mode=disabled` |
| `postgres-source` | `cp_signal_writer` | `INSERT, SELECT` on `public.debezium_signal` only | No access to retail domain tables or replication |
| `postgres-source` | `cp_slot_admin` | `LOGIN`, `REPLICATION` (needed only for `pg_drop_replication_slot` during `DELETE /api/v1/sources/{id}`) | No table privileges, no `SUPERUSER`, no DDL |
| `postgres-source` | `traffic_gen_user` | `SELECT, INSERT, UPDATE, DELETE` on `products`, `orders`, `order_items`, `price_changes`, `wal_ballast` | No DDL, no `REPLICATION`, no access to `debezium_signal` |
| `postgres-source` | `schema_evolver` | Owner of the 4 retail tables (PostgreSQL requires ownership for `ALTER TABLE`); used only for Schema Evolution Experiment #3: by `traffic-generator schema-evolve` after the Iceberg `UpdateSchema` step, and by `schema-evolution.sh` inside the database container to drop the column of an earlier run. Only the one-off container of `schema-evolve` receives the password; the long-running `traffic-generator` service has that of `traffic_gen_user` alone | No `SUPERUSER`, no `REPLICATION`, no `CREATE` on schema/database |
| `postgres-source` | `postgres_exporter` | `pg_monitor` role only | No table data `SELECT`, no writes |
| `postgres-control-plane` | `cp_app_user` | DML (`SELECT, INSERT, UPDATE, DELETE`) on `control_plane` DB | Isolated from `iceberg_catalog` DB; DDL restricted to Flyway migration role |
| `postgres-control-plane` | `iceberg_catalog_user` | Full access strictly on `iceberg_catalog` DB | Zero access to `control_plane` DB |
| `minio` | `cdc_sink_rw` | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` on `cdc-lakehouse` bucket | No bucket creation/deletion or IAM admin actions |
| `minio` | `iceberg_readonly` | `s3:GetObject`, `s3:ListBucket` on `cdc-lakehouse` (used by DuckDB verification) | Zero write/delete permissions |
| `minio` | `iceberg_rest_catalog` | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` on `cdc-lakehouse/warehouse/*` (used by `iceberg-rest` to write table metadata, including `UpdateSchema` commits from `traffic-generator schema-evolve`) | No bucket creation/deletion or IAM admin actions |
| `minio` | `prometheus_metrics` | `admin:Prometheus`: read the metrics endpoints. `minio-bootstrap` derives its bearer token and shares it with Prometheus through a volume | No object access, no IAM admin actions |
| `kafka` | `control-plane-api` | Read `cdc.dlq` (consumer group `control-plane-dlq-indexer`) | No produce; no access to data topics |
| `kafka` | `cdc-sink` | Read `cdc.public.*` (consumer group `cdc-sink`); create and write `cdc.dlq` | No write to the change topics |
| `kafka` | `connect` | Own topics `connect-*` and worker group; create and write `cdc.public.*` and `__debezium-heartbeat.*` | No access to `cdc.dlq`, `_schemas` or other groups |
| `kafka` | `schema-registry` | Own topic `_schemas` and group; describe `__consumer_offsets` | No access to data topics |
| `kafka` | `kafka-exporter` | Describe topics, groups and the cluster | No payloads |
| `kafka` | `kafka-ui` (profile `ui`) | Read and describe every topic | No writes, no administration |
| Kafka Connect | DB password | Supplied to workers as env var `CDC_SOURCE_DB_PASSWORD` and referenced in connector config as `${env:CDC_SOURCE_DB_PASSWORD}` (`EnvVarConfigProvider`) | Never in `control_plane` DB, audit rows, API responses, or Connect REST output |

---

## 5. Threat Model & Vulnerability Mitigations

| Threat / Vulnerability | Attack / Failure Vector | Mitigation in `cdc-lab` |
|---|---|---|
| **Credential / Token Leakage** | Secrets logged in `logs`, `logsDump`, `cdc.dlq`, or committed to public Git | `LogSanitizer` redacts `Bearer` tokens, passwords, secrets, and JDBC URLs before emission; `.env` gitignored; CI repo secret/PII guard. |
| **Broken Access Control (BOLA/BFLA)** | Low-privilege token triggering `DELETE /sources` or setting compatibility `NONE` | Method-level `@PreAuthorize` enforcing distinct client profiles (`ROLE_VIEWER`, `ROLE_OPERATOR`, `ROLE_ADMIN`), strict `aud`/`iss`, and short 15m TTL. |
| **SSRF / Internal Host Probing** | Malicious `dbHost`/`dbPort` passed to `POST /api/v1/sources` | Strict allowlist validation on `dbHost` (e.g., `postgres-source` / approved host pattern) and `dbPort` (`5432`) before creating connector configs. |
| **SQL Injection & Deserialization Attacks** | Crafted inputs in API filters/cursors or malformed Kafka payloads | Parameterized JPA/JDBC queries only; opaque Base64 cursor validation; Avro schema validation via Schema Registry with poison-pill isolation to `cdc.dlq`. |
| **Replay & Race-Condition Attacks** | Duplicate mutating requests, cross-client key reuse, or out-of-order CDC replays | Mandatory `Idempotency-Key` scoped to `(client_id, key)` with SHA-256 request hash check (`409` on mismatch/in-flight) so one client can never receive another client's stored response; Silver Iceberg `source_lsn` monotonic guard. |
| **Webhook Spoofing** | Forged alerts posted to `/api/v1/alerts/webhook` | Constant-time `WebhookSecret` shared-secret validation + `groupKey` dedup + internal `cdc-net` isolation. |
| **WAL Disk Exhaustion (DoS)** | Connector left paused/down indefinitely while traffic continues | Prometheus `CdcWalRetentionHigh` alert at `> 1 GiB` + Debezium `heartbeat.interval.ms` slot advancement. |

---

## 6. Data & Data-Flow Pipeline Guardrails

### 6.1 Data Classification & Synthetic PII Rule
- All retail data in `cdc-lab` is **synthetic**. Real PII (emails, phone numbers, physical addresses, payment PANs, government IDs) is strictly prohibited in `postgres-source`, test fixtures, Kafka payloads, Iceberg tables, and Git commits.
- Identifiers such as `orders.customer_ref` and `price_changes.changed_by` MUST use opaque pseudonymous tokens (e.g., `cust-00412`, `pricing-bot`).

### 6.2 End-to-End Pipeline Guardrails
1. **Capture Boundary (`postgres-source` → Debezium):** Publication `cdc_retail_pub` explicitly enumerates the allowed tables (`products`, `orders`, `order_items`, `price_changes`, `debezium_signal`, `cdc_heartbeat`) so unrelated or administrative tables are never replicated.
2. **Schema & Serialization Guardrail (`connect` ↔ `schema-registry`):** Every event conforms to a registered Avro schema; incompatible schema mutations are rejected according to the subject's compatibility mode (`BACKWARD`, `FORWARD`, `FULL`, `*_TRANSITIVE`).
3. **Stream Integrity (`kafka-1..3`):** `acks=all`, `min.insync.replicas=2`, and `unclean.leader.election.enable=false` prevent silent event loss or split-brain truncation.
4. **Sink & Lakehouse Integrity (`cdc-sink` → `retail_bronze` / `retail_silver`):**
   - `retail_silver` enforces the LSN guard and incremental-snapshot non-overwrite rules of [architecture.md §4.2](architecture.md).
   - `cdc.dlq` records sanitize sensitive headers and truncate oversized raw payloads (`≤ 64 KB`) before emission.
   - Optional field-level SHA-256 pseudonymization utility is provided in `cdc-sink` for fields tagged sensitive in future schemas.
5. **API Error Output Guardrail (`control-plane-api`):** Every `4xx`/`5xx` `logs` entry and `logsDump` is scrubbed by `LogSanitizer` before serialization so stack traces or diagnostic dumps never leak credentials or bearer tokens.
