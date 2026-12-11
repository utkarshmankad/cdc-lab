# Control-Plane API Specification: `cdc-lab`

## 1. Base Conventions, Auth & Cross-Cutting Contracts

- **Base URL:** `http://localhost:8080/api/v1`
- **Content-Type:** `application/json` (UTF-8)
- **Authentication:** OAuth2 Bearer JWT (`Authorization: Bearer <access_token>`) issued via `client_credentials` grant from `oauth2-server` (`http://oauth2-server:8085/default/token`, validated via JWKS).
  - Required scopes:
    - `cdc:read` — all `GET` endpoints
    - `cdc:write` — source lifecycle, snapshots, schema compatibility, experiment tracking
    - `cdc:admin` — source deletion (`DELETE`) and destructive maintenance
  - Exempt paths: `/actuator/health`, `/actuator/prometheus`, `/v3/api-docs/**`, and internal Docker-network Alertmanager webhook `/api/v1/alerts/webhook` (network/shared-secret guarded).
- **Correlation ID:** Clients may pass `X-Correlation-Id: <uuid>`; if omitted, the API generates a UUID and echoes `X-Correlation-Id` in all responses.
- **Idempotency Keys (All Mutating Endpoints):**
  - Every `POST`, `PUT`, `PATCH`, and `DELETE` request MUST include header `Idempotency-Key: <request-id>` (non-empty string, max 128 chars, e.g., UUID).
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
    "public.cdc_heartbeat"
  ],
  "snapshotMode": "initial",
  "heartbeatIntervalMs": 15000
}
```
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
    "public.cdc_heartbeat"
  ],
  "status": "RUNNING",
  "createdAt": "2026-12-11T09:30:00Z",
  "updatedAt": "2026-12-11T09:30:01Z"
}
```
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
- **Failure Modes:** `400` (`VALIDATION_ERROR` — empty `dataCollections`), `401`, `403`, `404` (`SOURCE_NOT_FOUND`), `409` (`SOURCE_PAUSED` — cannot run incremental snapshot while connector is paused, or `IDEMPOTENCY_*`), `422` (`UNSUPPORTED_COLLECTION`), `503` (`SOURCE_DB_UNREACHABLE`).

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
      "status": "COMPLETED",
      "requestedBy": "cdc-lab-cli",
      "requestedAt": "2026-12-11T10:00:00Z",
      "completedAt": "2026-12-11T10:00:42Z"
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
- **Success Response (`200 OK`):**
```json
{
  "sourceId": "4f8b9c1a-22c4-41d0-9b3e-1a5f2d80c910",
  "connectorName": "retail-pg-source",
  "status": "DELETED",
  "deletedAt": "2026-12-11T10:15:00Z"
}
```
- **Failure Modes:** `400`, `401`, `403`, `404` (`SOURCE_NOT_FOUND`), `409` (`IDEMPOTENCY_*`), `502`/`503`.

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
2. **`PUT /api/v1/schemas/{subject}/compatibility`** (`cdc:write`, requires `Idempotency-Key`)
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
   - **Failure Modes:** `400` (`INVALID_COMPATIBILITY_MODE`), `404` (`SCHEMA_SUBJECT_NOT_FOUND`), `422` (`SCHEMA_INCOMPATIBLE`), `502`/`503` (`SCHEMA_REGISTRY_UNREACHABLE`).

---

### 3.10 Audit Trail, DLQ Inspection, Failure Experiments & Alerts

| Endpoint | Method | Scope | Description |
|---|---|---|---|
| `/api/v1/audits` | `GET` | `cdc:read` | Cursor-paginated connector & security audit events (`?sourceId=&cursor=&limit=`) |
| `/api/v1/dlq` | `GET` | `cdc:read` | Cursor-paginated recent `cdc.dlq` poison-pill metadata (`topic`, `partition`, `offset`, `errorClass`, `sanitizedReason`) |
| `/api/v1/experiments` | `POST` | `cdc:write` | Start/record a failure experiment (`connector_outage`, `worker_crash`, `schema_evolution`, `incremental_snapshot`, `sink_outage`); requires `Idempotency-Key` |
| `/api/v1/experiments` | `GET` | `cdc:read` | Cursor-paginated list of recorded experiment runs & outcomes |
| `/api/v1/experiments/{experimentId}` | `PATCH` | `cdc:write` | Complete/fail an experiment run with measured metrics summary; requires `Idempotency-Key` |
| `/api/v1/alerts/webhook` | `POST` | Internal | Receives Alertmanager firing/resolved notifications (requires `Idempotency-Key` or Alertmanager groupKey deduplication) |
| `/api/v1/alerts` | `GET` | `cdc:read` | Cursor-paginated Alertmanager alert history (`?alertName=&status=&cursor=&limit=`) |

---

## 4. Failure Mode Catalogue (Complete Reference)

All failure responses below return the exact `{errorCode, message, logs, logsDump}` envelope:

| HTTP Status | `errorCode` | Trigger Condition |
|---|---|---|
| `400` | `MISSING_IDEMPOTENCY_KEY` | Mutating request missing `Idempotency-Key` header |
| `400` | `VALIDATION_ERROR` | Bean validation failure on JSON body or query parameter |
| `400` | `INVALID_CURSOR` | Malformed or tampered Base64 pagination cursor |
| `401` | `UNAUTHORIZED` | Missing, expired, or invalid-signature OAuth2 JWT |
| `403` | `FORBIDDEN` | Valid JWT lacking required `cdc:*` scope |
| `404` | `SOURCE_NOT_FOUND` | Unknown `sourceId` |
| `404` | `SCHEMA_SUBJECT_NOT_FOUND` | Unknown Schema Registry subject |
| `409` | `SOURCE_ALREADY_EXISTS` | Duplicate `name` or `connectorName` |
| `409` | `IDEMPOTENCY_PAYLOAD_MISMATCH` | Reused `Idempotency-Key` with different method/path/body |
| `409` | `IDEMPOTENCY_IN_PROGRESS` | Concurrent duplicate request with same `Idempotency-Key` |
| `409` | `INVALID_STATE_TRANSITION` | e.g., triggering snapshot on a `PAUSED` or `DELETED` source |
| `422` | `SCHEMA_INCOMPATIBLE` | Avro schema rejected by Schema Registry compatibility rule |
| `502` | `CONNECT_CLUSTER_ERROR` | Downstream Kafka Connect or Schema Registry returned 4xx/5xx |
| `503` | `CONNECT_CLUSTER_UNREACHABLE` | All 3 Kafka Connect workers timed out or refused connections |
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
