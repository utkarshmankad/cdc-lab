# Control-Plane API Specification: `cdc-lab`

> **Contract source of truth:** The machine-readable contract is `contracts/openapi.yaml` (created with the first API milestone). This document is its human-readable companion. CI Phase 8 diffs the generated OpenAPI against `contracts/openapi.yaml` and requires the `errorCode` set there to equal the catalogue in §4 below ([.github/ci-cd-rules.md](.github/ci-cd-rules.md)).

## 1. Base Conventions, Auth & Cross-Cutting Contracts

- **Base URL:** `http://localhost:8080/api/v1`
- **Content-Type:** `application/json` (UTF-8)
- **Authentication:** OAuth2 Bearer JWT (`Authorization: Bearer <access_token>`) issued via `client_credentials` grant from `oauth2-server` (`http://oauth2-server:8085/default/token`, validated via JWKS).
  - **Fixed issuer:** The API accepts only `iss = http://oauth2-server:8085/default`. `mock-oauth2-server` derives `iss` from the request's `Host`, so clients outside `cdc-net` (host shell, smoke test, README) MUST request tokens from `http://localhost:8085/default/token` with header `Host: oauth2-server:8085`; otherwise every call fails with `401` (see [security.md §2.1](security.md)).
  - Required scopes:
    - `cdc:read` — all `GET` endpoints
    - `cdc:write` — source lifecycle, snapshots, schema compatibility (any mode except `NONE`) and compatibility checks, experiment tracking
    - `cdc:admin` — source deletion (`DELETE`), setting compatibility to `NONE`, and destructive maintenance
  - Exempt from JWT: `/actuator/health`, `/actuator/prometheus`, `/v3/api-docs/**`, `/swagger-ui/**` (incl. `/swagger-ui.html`), and the Alertmanager webhook `/api/v1/alerts/webhook`, which is instead authenticated by a static shared secret (`Authorization: WebhookSecret <secret>`; see §3.10 and [security.md §2.2](security.md)).
- **Correlation ID:** Clients may pass `X-Correlation-Id: <uuid>`; if omitted, the API generates a UUID and echoes `X-Correlation-Id` in all responses.
- **Idempotency Keys (All Mutating Endpoints):**
  - Every `POST`, `PUT`, `PATCH`, and `DELETE` request MUST include header `Idempotency-Key: <request-id>` (non-empty string, max 128 chars, e.g., UUID). Sole exception: the Alertmanager webhook (§3.10).
  - Keys are scoped per OAuth2 client: the stored identity is `(client_id, Idempotency-Key)`. The same key sent by two different clients is two independent requests; one client can never receive another client's stored response.
  - Records are retained for 24 hours (`expires_at`); after expiry the key may be reused.
  - Missing `Idempotency-Key` → `400 Bad Request` (`MISSING_IDEMPOTENCY_KEY`).
  - Same `Idempotency-Key` + identical `(method, path, body SHA-256)` after completion → replays original status & body with header `X-Idempotency-Replayed: true`.
  - Same `Idempotency-Key` + different payload → `409 Conflict` (`IDEMPOTENCY_PAYLOAD_MISMATCH`).
  - Same `Idempotency-Key` while first request is still executing → `409 Conflict` (`IDEMPOTENCY_IN_PROGRESS`).
- **Cursor Pagination (All Collection `GET` Endpoints):**
  - Query parameters: `cursor` (optional opaque Base64URL token), `limit` (optional integer, default `20`, min `1`, max `100`).
  - Response envelope:
    ```json
    {
      "items": [],
      "page": {
        "limit": 20,
        "nextCursor": "eyJjcmVhdGVkQXQiOiIyMDI2LTEyLTExVDEwOjAwOjAwWiIsImlkIjoiLi4uIn0",
        "hasMore": true
      }
    }
    ```

---

## 2. Consistent Error Envelope (`4xx` and `5xx`)

Every `4xx` and `5xx` response strictly conforms to the following JSON structure:

```json
{
  "errorCode": "SOURCE_ALREADY_EXISTS",
  "message": "A CDC source with connectorName 'retail-pg-source' is already registered.",
  "logs": [
    {
      "timestamp": "2026-12-11T09:30:12.104Z",
      "level": "INFO",
      "logger": "com.cdclab.controlplane.filter.CorrelationIdFilter",
      "correlationId": "c8f1b8f2-7b4d-4d62-9e5a-8e33a9d11f21",
      "message": "Incoming POST /api/v1/sources requestId=req-991"
    },
    {
      "timestamp": "2026-12-11T09:30:12.118Z",
      "level": "WARN",
      "logger": "com.cdclab.controlplane.service.SourceService",
      "correlationId": "c8f1b8f2-7b4d-4d62-9e5a-8e33a9d11f21",
      "message": "Duplicate connectorName detected during registration: retail-pg-source"
    }
  ],
  "logsDump": "[2026-12-11T09:30:12.104Z] INFO correlationId=c8f1b8f2-7b4d-4d62-9e5a-8e33a9d11f21 Incoming POST /api/v1/sources auth=Bearer [REDACTED]\n[2026-12-11T09:30:12.118Z] WARN SourceService Duplicate connectorName=retail-pg-source"
}
```

### Error Field Guarantees
- `errorCode`: Upper-snake-case stable machine identifier.
- `message`: Concise human-readable description safe to display in UI/CLI.
- `logs`: Bounded array (0–50 entries) of structured breadcrumbs tied strictly to the request's `correlationId`.
- `logsDump`: Always non-null, sanitized diagnostic text dump (`[REDACTED]` applied to Bearer tokens, passwords, JDBC credentials, client secrets, and PII).

---

## 3. Endpoints Specification

### 3.1 Register CDC Source — `POST /api/v1/sources`
Registers a new Debezium PostgreSQL source in `control_plane` DB and deploys the connector across `connect-1..3`.

- **Scope:** `cdc:write` | **Headers:** `Authorization`, `Idempotency-Key`
- **Request Body:**
```json
{
  "name": "retail-postgres-primary",
  "connectorName": "retail-pg-source",
  "dbHost": "postgres-source",
  "dbPort": 5432,
  "dbName": "retail",
  "slotName": "debezium_retail_slot",
  "publicationName": "cdc_retail_pub",
  "tableIncludeList": [
    "public.products",
    "public.orders",
    "public.order_items",
    "public.price_changes",
    "public.cdc_heartbeat",
    "public.debezium_signal"
  ],
  "snapshotMode": "initial",
  "heartbeatIntervalMs": 15000
}
```
- **M08 lab validation:** Send the fields shown above. Only `postgres-source:5432`, database `retail`, publication `cdc_retail_pub`, snapshot mode `initial` and the 15000 ms heartbeat are supported in this lab. Table entries must be distinct published names. Source and connector names use 1–128 ASCII letters, digits, underscores or hyphens, starting with a letter or digit. Slot names use 1–63 lowercase ASCII letters, digits or underscores. The API rejects unmanaged slots and active claims with `409 SOURCE_ALREADY_EXISTS`. It never adopts a hand-registered slot.
- **Connector config derived by the API (not client-settable):** `topic.prefix=cdc`, `plugin.name=pgoutput`, `publication.autocreate.mode=disabled`, `tombstones.on.delete=false`, `signal.enabled.channels=source`, `signal.data.collection=public.debezium_signal` (verify format against the pinned Debezium version), `heartbeat.interval.ms` and `heartbeat.action.query` (updates `cdc_heartbeat`), on the TLS stack `database.sslmode=verify-full` and `database.sslrootcert`, and `database.user=debezium_replicator` with `database.password=${env:CDC_SOURCE_DB_PASSWORD}` (Kafka Connect config-provider placeholder). Database credentials are **never** accepted in the request body, persisted in `cdc_sources.config_json`, written to audit rows, or returned in responses.
- `tableIncludeList` MUST contain `public.debezium_signal` (required for source-channel signals and incremental snapshots); omitting it is a `400 VALIDATION_ERROR`.
- **Success Response (`201 Created`):**
```json
{
  "sourceId": "4f8b9c1a-22c4-41d0-9b3e-1a5f2d80c910",
  "name": "retail-postgres-primary",
  "connectorName": "retail-pg-source",
  "dbHost": "postgres-source",
  "dbPort": 5432,
  "dbName": "retail",
  "slotName": "debezium_retail_slot",
  "publicationName": "cdc_retail_pub",
  "tableIncludeList": [
    "public.products",
    "public.orders",
    "public.order_items",
    "public.price_changes",
    "public.cdc_heartbeat",
    "public.debezium_signal"
  ],
  "status": "UNASSIGNED",
  "createdAt": "2026-12-11T09:30:00Z",
  "updatedAt": "2026-12-11T09:30:00Z"
}
```
- **Status semantics:** `status` mirrors the Kafka Connect connector state observed when the response is built (`UNASSIGNED` → `RUNNING` / `PAUSED` / `FAILED`; `DELETED` after §3.8). A newly created connector is normally still `UNASSIGNED` when `201` is returned; clients poll `GET /api/v1/sources/{sourceId}` until `RUNNING`. The API never reports `RUNNING` before Connect does.
- **Failure Modes:**
  - `400 Bad Request` (`VALIDATION_ERROR` or `MISSING_IDEMPOTENCY_KEY`) — invalid port, empty `tableIncludeList`, or missing `Idempotency-Key`.
  - `401 Unauthorized` (`UNAUTHORIZED`) / `403 Forbidden` (`FORBIDDEN`).
  - `409 Conflict` (`SOURCE_ALREADY_EXISTS`, `IDEMPOTENCY_PAYLOAD_MISMATCH`, `IDEMPOTENCY_IN_PROGRESS`).
  - `502 Bad Gateway` (`CONNECT_CLUSTER_ERROR`) — Kafka Connect rejected connector config.
  - `503 Service Unavailable` (`CONNECT_CLUSTER_UNREACHABLE`) — all 3 Connect workers unreachable.

---

### 3.2 List CDC Sources — `GET /api/v1/sources`
- **Scope:** `cdc:read` | **Query:** `?status=RUNNING&cursor=<token>&limit=20`
- **Success Response (`200 OK`):**
```json
{
  "items": [
    {
      "sourceId": "4f8b9c1a-22c4-41d0-9b3e-1a5f2d80c910",
      "name": "retail-postgres-primary",
      "connectorName": "retail-pg-source",
      "status": "RUNNING",
      "dbName": "retail",
      "slotName": "debezium_retail_slot",
      "createdAt": "2026-12-11T09:30:00Z",
      "updatedAt": "2026-12-11T09:30:01Z"
    }
  ],
  "page": {
    "limit": 20,
    "nextCursor": null,
    "hasMore": false
  }
}
```
- **Status semantics:** `status` is the state stored by the last lifecycle request or detail read (§3.3); the list does not ask Kafka Connect. Read `GET /api/v1/sources/{sourceId}` for the live state, which also updates the stored one.
- **Failure Modes:** `400` (`INVALID_CURSOR` / `INVALID_LIMIT`), `401`, `403`.

---

### 3.3 Get CDC Source & Live Worker/Task Status — `GET /api/v1/sources/{sourceId}`
- **Scope:** `cdc:read`
- **Success Response (`200 OK`):**
```json
{
  "sourceId": "4f8b9c1a-22c4-41d0-9b3e-1a5f2d80c910",
  "name": "retail-postgres-primary",
  "connectorName": "retail-pg-source",
  "status": "RUNNING",
  "connectCluster": {
    "connectorState": "RUNNING",
    "workerId": "connect-2:8083",
    "tasks": [
      {
        "id": 0,
        "state": "RUNNING",
        "workerId": "connect-2:8083",
        "trace": null
      }
    ]
  },
  "createdAt": "2026-12-11T09:30:00Z",
  "updatedAt": "2026-12-11T09:30:01Z"
}
```
- **Failure Modes:** `400` (`INVALID_UUID`), `401`, `403`, `404` (`SOURCE_NOT_FOUND`), `503` (`CONNECT_CLUSTER_UNREACHABLE`).

---

### 3.4 Pause CDC Source — `POST /api/v1/sources/{sourceId}/pause`
- **Scope:** `cdc:write` | **Headers:** `Authorization`, `Idempotency-Key`
- **Request Body:**
```json
{
  "reason": "Controlled connector outage experiment #1"
}
```
- **Success Response (`200 OK`):**
```json
{
  "sourceId": "4f8b9c1a-22c4-41d0-9b3e-1a5f2d80c910",
  "connectorName": "retail-pg-source",
  "status": "PAUSED",
  "updatedAt": "2026-12-11T09:40:00Z"
}
```
- **Failure Modes:** `400`, `401`, `403`, `404` (`SOURCE_NOT_FOUND`), `409` (`INVALID_STATE_TRANSITION` if deleted, or `IDEMPOTENCY_*`), `502`/`503`.

---

### 3.5 Resume CDC Source — `POST /api/v1/sources/{sourceId}/resume`
- **Scope:** `cdc:write` | **Headers:** `Authorization`, `Idempotency-Key`
- **Request Body:**
```json
{
  "reason": "Recovering connector after outage experiment"
}
```
- **Success Response (`200 OK`):**
```json
{
  "sourceId": "4f8b9c1a-22c4-41d0-9b3e-1a5f2d80c910",
  "connectorName": "retail-pg-source",
  "status": "RUNNING",
  "updatedAt": "2026-12-11T09:46:10Z"
}
```
- **Failure Modes:** `400`, `401`, `403`, `404` (`SOURCE_NOT_FOUND`), `409` (`INVALID_STATE_TRANSITION`, `IDEMPOTENCY_*`), `502`/`503`.

---

### 3.6 Trigger Incremental Re-Snapshot — `POST /api/v1/sources/{sourceId}/snapshots`
Inserts an `execute-snapshot` row into `postgres-source.public.debezium_signal` so Debezium streams an incremental snapshot concurrently with live WAL events.

- **Scope:** `cdc:write` | **Headers:** `Authorization`, `Idempotency-Key`
- **Request Body:**
```json
{
  "dataCollections": [
    "public.products",
    "public.orders"
  ],
  "additionalCondition": null
}
```
- M09 accepts omitted or null `additionalCondition` only. Non-null filters return 400. Requests remain REQUESTED with null completedAt until an authoritative completion event is available. A signal insert alone is insufficient evidence of completion.
- **Success Response (`202 Accepted`):**
```json
{
  "snapshotId": "9a1c3f44-01e8-4a1c-823a-6d8d2b11e002",
  "sourceId": "4f8b9c1a-22c4-41d0-9b3e-1a5f2d80c910",
  "signalId": "sig-9a1c3f44-01e8-4a1c-823a-6d8d2b11e002",
  "dataCollections": [
    "public.products",
    "public.orders"
  ],
  "status": "REQUESTED",
  "requestedAt": "2026-12-11T10:00:00Z"
}
```
- **Failure Modes:** `400` (`VALIDATION_ERROR` — empty `dataCollections`), `401`, `403`, `404` (`SOURCE_NOT_FOUND`), `409` (`INVALID_STATE_TRANSITION` — cannot run incremental snapshot while the source is `PAUSED` or `DELETED`, or `IDEMPOTENCY_*`), `422` (`UNSUPPORTED_COLLECTION` — collection not in the source's `tableIncludeList`), `503` (`SOURCE_DB_UNREACHABLE`).

---

### 3.7 List Snapshots for Source — `GET /api/v1/sources/{sourceId}/snapshots`
- **Scope:** `cdc:read` | **Query:** `?cursor=<token>&limit=20`
- **Success Response (`200 OK`):**
```json
{
  "items": [
    {
      "snapshotId": "9a1c3f44-01e8-4a1c-823a-6d8d2b11e002",
      "signalId": "sig-9a1c3f44-01e8-4a1c-823a-6d8d2b11e002",
      "dataCollections": ["public.products", "public.orders"],
      "status": "REQUESTED",
      "requestedBy": "cdc-lab-cli",
      "requestedAt": "2026-12-11T10:00:00Z",
      "completedAt": null
    }
  ],
  "page": {
    "limit": 20,
    "nextCursor": null,
    "hasMore": false
  }
}
```
- **Failure Modes:** `400`, `401`, `403`, `404` (`SOURCE_NOT_FOUND`).

---

### 3.8 Deregister / Delete CDC Source — `DELETE /api/v1/sources/{sourceId}`
- **Scope:** `cdc:admin` | **Headers:** `Authorization`, `Idempotency-Key`
- **Semantics (in order):**
  1. Verify the managed connector's class, database endpoint, publication and slot against the registered source. Stop it with `PUT /connectors/{name}/stop` and wait for `STOPPED` with no tasks. Clear only that connector's source offsets with `DELETE /connectors/{name}/offsets`, then verify an empty offsets collection with GET before `DELETE /connectors/{name}`. Abort on failed verification. This owner-approved reset is exclusive to intentional deregistration. Reusing the connector name starts a fresh initial snapshot. No Kafka sink consumer offsets are changed.
  2. If the slot still exists, verifies its database and pgoutput plugin and waits for inactivity. Drops the source's replication slot (`pg_drop_replication_slot`) using the dedicated `cp_slot_admin` role, so an abandoned slot cannot retain WAL indefinitely. This is an intentional deregistration, not incident remediation; the "never drop the slot as a first-line fix" rule in [debugging.md](debugging.md) still applies to incidents.
  3. Soft-deletes the `cdc_sources` row (`status = 'DELETED'`, `deleted_at`). The unique constraints on `name` and `connector_name` apply only to non-deleted rows, so the same names can be registered again.
  4. Writes an audit event.
- **Success Response (`200 OK`):**
```json
{
  "sourceId": "4f8b9c1a-22c4-41d0-9b3e-1a5f2d80c910",
  "connectorName": "retail-pg-source",
  "status": "DELETED",
  "deletedAt": "2026-12-11T10:15:00Z"
}
```
- **Failure Modes:** `400`, `401`, `403`, `404` (`SOURCE_NOT_FOUND`), `409` (`INVALID_STATE_TRANSITION` if already `DELETED`, or `IDEMPOTENCY_*`), `502`/`503`.

---

### 3.9 Schema Registry Compatibility & Evolution Endpoints
Used directly during Schema Evolution Experiment (#3) to inspect or update Schema Registry subject compatibility modes (`BACKWARD`, `FORWARD`, `FULL`, `NONE`, `BACKWARD_TRANSITIVE`, `FORWARD_TRANSITIVE`, `FULL_TRANSITIVE`).

1. **`GET /api/v1/schemas/{subject}`** (`cdc:read`)
   - **Success (`200 OK`):**
     ```json
     {
       "subject": "cdc.public.products-value",
       "compatibilityLevel": "BACKWARD",
       "latestVersion": 2,
       "schemaId": 14,
       "schemaType": "AVRO"
     }
     ```
2. **`PUT /api/v1/schemas/{subject}/compatibility`** (`cdc:write`; setting `NONE` requires `cdc:admin`; requires `Idempotency-Key`)
   - **Request Body:**
     ```json
     {
       "compatibility": "FULL_TRANSITIVE"
     }
     ```
   - **Success (`200 OK`):**
     ```json
     {
       "subject": "cdc.public.products-value",
       "compatibility": "FULL_TRANSITIVE"
     }
     ```
   - **Failure Modes:** `400` (`INVALID_COMPATIBILITY_MODE`), `401`, `403` (`FORBIDDEN` — e.g., `NONE` requested without `cdc:admin`), `404` (`SCHEMA_SUBJECT_NOT_FOUND`), `409` (`IDEMPOTENCY_*`), `502` (`SCHEMA_REGISTRY_ERROR`), `503` (`SCHEMA_REGISTRY_UNREACHABLE`).
3. **`POST /api/v1/schemas/{subject}/compatibility-check`** (`cdc:write`, requires `Idempotency-Key`)
   - Checks a candidate Avro schema against the subject's active compatibility mode via Schema Registry's compatibility API (`/compatibility/subjects/{subject}/versions/latest`, or all versions for `*_TRANSITIVE`). Registers nothing. Used by Schema Evolution Experiment (#3) so incompatible DDL is never applied to the live source.
   - **Request Body:**
     ```json
     {
       "schema": "{\"type\":\"record\",\"name\":\"Value\",\"fields\":[...]}"
     }
     ```
   - **Success (`200 OK`, compatible):**
     ```json
     {
       "subject": "cdc.public.products-value",
       "compatibilityLevel": "BACKWARD",
       "compatible": true
     }
     ```
   - **Failure Modes:** `400` (`VALIDATION_ERROR` — schema not valid Avro), `401`, `403`, `404` (`SCHEMA_SUBJECT_NOT_FOUND`), `409` (`IDEMPOTENCY_*`), `422` (`SCHEMA_INCOMPATIBLE` — incompatible; Schema Registry's messages are returned in `logs`), `502` (`SCHEMA_REGISTRY_ERROR`), `503` (`SCHEMA_REGISTRY_UNREACHABLE`).

---

### 3.10 Audit Trail, DLQ Inspection, Failure Experiments & Alerts

| Endpoint | Method | Scope | Description |
|---|---|---|---|
| `/api/v1/audits` | `GET` | `cdc:read` | Cursor-paginated connector & security audit events (`?sourceId=&cursor=&limit=`) |
| `/api/v1/dlq` | `GET` | `cdc:read` | Cursor-paginated `cdc.dlq` poison-pill metadata (`topic`, `partition`, `offset`, `errorClass`, `sanitizedReason`) read from `control_plane.dlq_events`, which the API's DLQ indexer (consumer group `control-plane-dlq-indexer`) populates from `cdc.dlq`. Raw payloads are never stored or returned. |
| `/api/v1/experiments` | `POST` | `cdc:write` | Start/record a failure experiment (`connector_outage`, `worker_crash`, `schema_evolution`, `incremental_snapshot`, `sink_outage`); requires `Idempotency-Key` |
| `/api/v1/experiments` | `GET` | `cdc:read` | Cursor-paginated list of recorded experiment runs & outcomes |
| `/api/v1/experiments/{experimentId}` | `PATCH` | `cdc:write` | Complete/fail an experiment run with measured metrics summary; requires `Idempotency-Key` |
| `/api/v1/alerts/webhook` | `POST` | Internal (shared secret) | Receives Alertmanager firing/resolved notifications. **Documented exception** to JWT and `Idempotency-Key` ([AGENTS.md §3.3](AGENTS.md)): authenticated by `Authorization: WebhookSecret <secret>` (sent natively by Alertmanager `http_config.authorization`; constant-time compare); deduplicated on SHA-256 of `groupKey` + `status` + each alert's `fingerprint` and `startsAt`. Missing/invalid secret → `401 UNAUTHORIZED`; duplicate → `200` without re-inserting. |
| `/api/v1/alerts` | `GET` | `cdc:read` | Cursor-paginated Alertmanager alert history (`?alertName=&status=&cursor=&limit=`) |

---

Alertmanager delivers to `http://control-plane-api:8086/api/v1/alerts/webhook` inside the Compose network. The host-facing API port rejects webhook deliveries.

Experiment POST records a run with `experimentType` and optional `sourceId`. It returns 201 with a new `experimentId`, RUNNING status and start timestamp. It does not initiate disruptions. PATCH accepts status COMPLETED or FAILED and a `summary` object of numeric metrics, sets the end time and returns 200. A second terminal transition returns 409. GET lists these records by descending start time and identifier.

## 4. Failure Mode Catalogue (Complete Reference)

All failure responses below return the exact `{errorCode, message, logs, logsDump}` envelope:

| HTTP Status | `errorCode` | Trigger Condition |
|---|---|---|
| `400` | `MISSING_IDEMPOTENCY_KEY` | Mutating request missing `Idempotency-Key` header |
| `400` | `VALIDATION_ERROR` | Bean validation failure on JSON body or query parameter |
| `400` | `INVALID_CURSOR` | Malformed or tampered Base64 pagination cursor |
| `400` | `INVALID_LIMIT` | `limit` outside `1..100` or not an integer |
| `400` | `INVALID_UUID` | Path parameter is not a valid UUID |
| `400` | `INVALID_COMPATIBILITY_MODE` | Unknown Schema Registry compatibility mode |
| `401` | `UNAUTHORIZED` | Missing, expired, or invalid-signature OAuth2 JWT |
| `403` | `FORBIDDEN` | Valid JWT lacking required `cdc:*` scope |
| `404` | `SOURCE_NOT_FOUND` | Unknown `sourceId` |
| `404` | `EXPERIMENT_NOT_FOUND` | Unknown experiment identifier |
| `404` | `SCHEMA_SUBJECT_NOT_FOUND` | Unknown Schema Registry subject |
| `409` | `SOURCE_ALREADY_EXISTS` | Duplicate active `name`, `connectorName`, or `slotName`, or a pre-existing unmanaged replication slot |
| `409` | `IDEMPOTENCY_PAYLOAD_MISMATCH` | Reused `Idempotency-Key` with different method/path/body |
| `409` | `IDEMPOTENCY_IN_PROGRESS` | Concurrent duplicate request with same `Idempotency-Key` |
| `409` | `INVALID_STATE_TRANSITION` | e.g., triggering snapshot on a `PAUSED` or `DELETED` source, pausing/resuming or deleting a `DELETED` source |
| `422` | `UNSUPPORTED_COLLECTION` | Snapshot requested for a collection not in the source's `tableIncludeList` |
| `422` | `SCHEMA_INCOMPATIBLE` | Candidate Avro schema rejected by the subject's compatibility rule (compatibility-check endpoint) |
| `502` | `CONNECT_CLUSTER_ERROR` | Kafka Connect returned 4xx/5xx (e.g., rejected connector config) |
| `502` | `SCHEMA_REGISTRY_ERROR` | Schema Registry returned an unexpected 4xx/5xx |
| `503` | `CONNECT_CLUSTER_UNREACHABLE` | All 3 Kafka Connect workers timed out or refused connections |
| `503` | `SCHEMA_REGISTRY_UNREACHABLE` | Schema Registry timed out or refused connections |
| `503` | `SOURCE_DB_UNREACHABLE` | `postgres-source` unreachable when writing `debezium_signal` |
| `500` | `INTERNAL_ERROR` | Unexpected unhandled exception (stack trace sanitized in `logsDump`) |

### Example `401 Unauthorized` Error Output
```json
{
  "errorCode": "UNAUTHORIZED",
  "message": "Bearer JWT is missing, expired, or failed signature verification.",
  "logs": [
    {
      "timestamp": "2026-12-11T10:20:01.005Z",
      "level": "WARN",
      "logger": "com.cdclab.controlplane.security.JwtAuthEntryPoint",
      "correlationId": "a12f0019-94be-44cc-a822-5b618fe3e210",
      "message": "JWT validation failed on POST /api/v1/sources: Jwt expired at 2026-12-11T10:15:00Z"
    }
  ],
  "logsDump": "[2026-12-11T10:20:01.005Z] WARN correlationId=a12f0019-94be-44cc-a822-5b618fe3e210 JWT validation failed token=[REDACTED]"
}
```

### Example `503 Service Unavailable` Error Output
```json
{
  "errorCode": "CONNECT_CLUSTER_UNREACHABLE",
  "message": "Unable to reach any Kafka Connect worker (connect-1..3) while pausing connector 'retail-pg-source'.",
  "logs": [
    {
      "timestamp": "2026-12-11T10:22:14.210Z",
      "level": "WARN",
      "logger": "com.cdclab.controlplane.client.ConnectClient",
      "correlationId": "d44028ab-52ce-4b99-8210-f9931ab01100",
      "message": "Worker connect-1:8083 failed: ConnectTimeoutException"
    },
    {
      "timestamp": "2026-12-11T10:22:16.215Z",
      "level": "ERROR",
      "logger": "com.cdclab.controlplane.client.ConnectClient",
      "correlationId": "d44028ab-52ce-4b99-8210-f9931ab01100",
      "message": "All 3 Kafka Connect workers unreachable after failover attempts"
    }
  ],
  "logsDump": "[2026-12-11T10:22:14.210Z] WARN ConnectClient worker=connect-1:8083 ConnectTimeoutException\n[2026-12-11T10:22:16.215Z] ERROR ConnectClient All 3 Kafka Connect workers unreachable; dbPass=[REDACTED]"
}
```
