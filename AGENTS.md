# AI Agent Rules & Guardrails: `cdc-lab`

## 1. Purpose & Source of Truth
This file defines the mandatory operational rules and engineering guardrails for any AI coding or automation agent working on `cdc-lab`.

Before designing, modifying, or reviewing any code or configuration, agents MUST read and adhere to the canonical project specifications:
1. [specs.md](file:///Users/utkarshmankad/Codes/cdc-lab/specs.md) — Functional, HA, lakehouse, failure experiment, memory, and CI requirements.
2. [architecture.md](file:///Users/utkarshmankad/Codes/cdc-lab/architecture.md) — System topology, Java 21 / Maven stack, Iceberg write path, and JVM memory tuning.
3. [database.md](file:///Users/utkarshmankad/Codes/cdc-lab/database.md) — Source Postgres 16, Iceberg Bronze/Silver, and Control-Plane Postgres 16 schemas.
4. [api.md](file:///Users/utkarshmankad/Codes/cdc-lab/api.md) — Control-Plane REST endpoints, OAuth2, `Idempotency-Key`, cursor pagination, and error envelope.
5. [design.md](file:///Users/utkarshmankad/Codes/cdc-lab/design.md) — Grafana dashboards, PromQL queries, and Alertmanager thresholds.
6. Security Specification (`security.md`), CI/CD Gate Rules (`.github/ci-cd-rules.md`), and [plan.md](file:///Users/utkarshmankad/Codes/cdc-lab/plan.md).

If a conflict or ambiguity is discovered between code and these specifications, **stop and surface it** or propose a spec update first—never silently diverge from the specification.

---

## 2. AI SDLC Milestone Execution Protocol
1. **One Milestone Per Run:** Read `plan.md` and select the **single highest-priority `PENDING` milestone** whose dependencies are all `DONE`. Never combine multiple milestones into one run.
2. **Vertical Feature Completeness:** Each milestone must deliver a complete, runnable, tested feature (code + Flyway/Iceberg migrations + unit/integration tests + metrics/configs where applicable). Stubs, `TODO` placeholders, or unverified code are forbidden.
3. **Pre-Completion Verification:** Run all applicable local checks (formatting, build, unit tests, integration tests, SpotBugs/FindSecBugs, coverage ≥ 80%, OpenAPI/Avro contract checks) before marking a milestone `DONE`.
4. **Plan & Git Updates:** Update the milestone status in `plan.md` only after verification passes, commit with a Conventional Commit message (`feat:`, `fix:`, `ci:`, `docs:`, `test:`), and leave a clean working tree.

---

## 3. Non-Negotiable Architecture & Runtime Guardrails

### 3.1 High-Availability Streaming & Memory Ceiling
- **HA Topology Lock:** Do NOT reduce replicas below **3 ZooKeeper nodes**, **3 Kafka brokers** (`default.replication.factor=3`, `min.insync.replicas=2`, `unclean.leader.election.enable=false`), or **3 Kafka Connect workers** (`RF=3` on internal topics).
- **8 GiB Memory Ceiling:** The sum of `mem_limit` across all services in `docker-compose.yml` MUST NOT exceed **8,192 MiB** (target baseline: **7,296 MiB**).
- **JVM Bounds:** Every Java container MUST explicitly declare `-Xms`, `-Xmx`, `-XX:MaxMetaspaceSize`, and `-XX:+ExitOnOutOfMemoryError` matching `architecture.md`.

### 3.2 CDC Sink & Apache Iceberg Invariants
- **Target Store:** Target sink MUST write to **Apache Iceberg v2** (Parquet on MinIO via Iceberg REST Catalog)—never directly to PostgreSQL as the analytical target.
- **Medallion Discipline:** Append raw CDC envelopes to `retail_bronze.*`; maintain deduplicated, LSN-guarded state in `retail_silver.*`.
- **LSN Guard & Incremental Snapshot Safety:**
  - Every Silver write MUST enforce `incoming.source_lsn > existing.source_lsn`.
  - Incremental snapshot reads (`op = 'r'`) MUST NEVER overwrite newer live streaming writes (`c`, `u`, `d`).
  - Mutable Silver tables (`products`, `orders`, `order_items`) MUST perform soft deletes (`is_deleted = true`, `deleted_at`, `source_lsn`) rather than physical row removal without LSN retention.
- **No Silver Foreign Keys:** Silver Iceberg tables MUST NOT enforce cross-table foreign keys.
- **Manual Offset Commit & DLQ:** Commit Kafka offsets (`commitSync`) ONLY after Iceberg commits succeed. Route poison-pill/unrecoverable records to `cdc.dlq` with sanitized error metadata, increment DLQ metrics, and advance offsets.
- **Expand-and-Contract Evolution:** Always apply Iceberg `UpdateSchema` expansions prior to source `ALTER TABLE` mutations.

### 3.3 Control-Plane API & Database Invariants
- **Database Isolation:** `control-plane-api` MUST use `postgres-control-plane` (managed via Flyway) and NEVER store control-plane metadata inside `postgres-source`.
- **Security:** Every protected endpoint MUST validate OAuth2 RS256 JWTs and scopes (`cdc:read`, `cdc:write`, `cdc:admin`) against `oauth2-server` JWKS.
- **Idempotency & Pagination:** Every mutating endpoint (`POST`, `PUT`, `PATCH`, `DELETE`) MUST enforce `Idempotency-Key`; every collection `GET` endpoint MUST implement cursor pagination (`cursor`, `limit`, `nextCursor`, `hasMore`).
- **Uniform Error Envelope:** Every `4xx` and `5xx` response MUST return `{errorCode, message, logs, logsDump}` via the shared `common-observability` contract, with `logs` bounded (`≤ 50` entries) and `logsDump` strictly sanitized.

---

## 4. Security, Privacy & Public Repository Guardrails
1. **Zero Secrets or PII in Git:** Never commit passwords, private keys, `.env` files, real tokens, emails, or PII. Use `.env.example` with clearly synthetic local defaults.
2. **Mandatory Redaction:** All `logs`, `logsDump`, DLQ metadata, and structured application logs MUST pass through `LogSanitizer` to redact `Authorization: Bearer ...`, `password`, `secret`, `token`, and JDBC credentials.
3. **No Gate Bypassing:** Never disable, weaken, or bypass Spotless, Checkstyle, SpotBugs, FindSecBugs, CodeQL, dependency CVE scans, container scans, or the 80% coverage gate. Any SpotBugs exclusion requires a narrow scope and documented security rationale.

---

## 5. Code Quality & Testing Guardrails
1. **Java 21 Standards:** Prefer immutable `record` DTOs, `sealed` error/outcome hierarchies, `switch` pattern matching, and constructor injection. Avoid field injection (`@Autowired` on fields).
2. **No Duplicated Logic:** Extract shared utilities (error mapping, cursor encoding, `LogSanitizer`, Avro field extractors) into `common-observability` or focused helper classes.
3. **Real Verification Over Mocks:**
   - Unit tests verify LSN guard logic, cursor encoding, idempotency hashing, and log sanitization.
   - Integration tests use **Testcontainers** (PostgreSQL 16, Kafka, MinIO/Iceberg) or Compose smoke tests—never claim an integration flow works unless tests executed after the final edit.
   - Never use `@Disabled`, `Assumptions.assumeFalse`, or relaxed assertions to force a green build.
4. **Do Not Commit Build Artifacts:** Ensure `.gitignore` excludes `target/`, `.idea/`, `.DS_Store`, `*.log`, `.env`, and local MinIO/Postgres data volumes.
