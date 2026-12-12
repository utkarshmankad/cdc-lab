# AI Agent Rules & Guardrails: `cdc-lab`

## 1. Purpose & Source of Truth
This file defines the mandatory operational rules and engineering guardrails for any AI coding or automation agent working on `cdc-lab`.

Before designing, modifying, or reviewing any code or configuration, agents MUST read and adhere to the canonical project specifications:
1. [specs.md](specs.md) — Functional, HA, lakehouse, failure experiment, memory, and CI requirements.
2. [architecture.md](architecture.md) — System topology, Java 21 / Maven stack, Iceberg write path, and JVM memory tuning.
3. [database.md](database.md) — Source Postgres 16, Iceberg Bronze/Silver, and Control-Plane Postgres 16 schemas.
4. [api.md](api.md) — Control-Plane REST endpoints, OAuth2, `Idempotency-Key`, cursor pagination, and error envelope.
5. [design.md](design.md) — Grafana dashboards, PromQL queries, and Alertmanager thresholds.
6. [security.md](security.md) — POC vs. Production Hardening Baseline, RBAC, and data-flow guardrails.
7. [testing.md](testing.md) — Unit, integration, contract, coverage, smoke, performance, and failure-experiment pass/fail thresholds enforced by CI.
8. [debugging.md](debugging.md) — "Diagnose Before Mutating" rules, triage checklist, Tentative RCA template, and runbooks.
9. [.github/ci-cd-rules.md](.github/ci-cd-rules.md) — 16-phase CI/CD gate rules and path-filter applicability.
10. [branching.md](branching.md) — Trunk-Based Development, branch naming, squash-merge, and branch cleanup policy.
11. [plan.md](plan.md) — Milestone backlog and status (created by the bootstrap milestone **M00**, see [branching.md §0](branching.md)).
12. `contracts/openapi.yaml` — Machine-readable Control-Plane API contract (created with the first API milestone); [api.md](api.md) is its human-readable companion and MUST stay consistent with it.

If a conflict or ambiguity is discovered between code and these specifications, **stop and surface it** or propose a spec update first—never silently diverge from the specification.

---

## 2. AI SDLC Milestone Execution Protocol
1. **One Milestone Per Run:** Read `plan.md` and select the **single highest-priority `PENDING` milestone** whose dependencies are all `DONE`. Never combine multiple milestones into one run.
2. **Vertical Feature Completeness:** Each milestone must deliver a complete, runnable, tested feature (code + Flyway/Iceberg migrations + unit/integration tests + metrics/configs where applicable). Stubs, `TODO` placeholders, or unverified code are forbidden.
3. **Pre-Completion Verification:** Run all applicable local checks (formatting, build, unit tests, integration tests, SpotBugs/FindSecBugs, coverage ≥ 80%, OpenAPI/Avro contract checks) before marking a milestone `DONE`.
4. **Branch Per Milestone (Trunk-Based):** Before any change, create one short-lived branch from the latest `origin/main` named per [branching.md](branching.md) (`feat/m<NN>-<slug>` for milestones). Never commit directly to `main`.
5. **Plan & Git Updates:** After verification passes, set the milestone to `DONE` in `plan.md` **within the same branch/PR** (PR number + verification summary; never the merge SHA), commit with a Conventional Commit message (`feat(mNN):`, `fix:`, `test:`, `refactor:`, `docs:`, `ci:`, `chore:`), and leave a clean working tree. Because the PR number exists only after the PR is opened, follow the two-step flow in [branching.md §4.1](branching.md): open the PR, then push one follow-up commit that records `PR #<n>` in `plan.md`.
6. **Open PR, Then Stop:** Rebase on `origin/main`, push with `--force-with-lease` (own branch only), open the PR, and wait for the Phase 16 `CI gate` to pass. Agents MUST NOT merge their own PR unless the repository owner explicitly grants merge authority for that run.
7. **Branch Cleanup:** After the PR is merged, confirm `MERGED` state, then delete the branch remotely and locally (`git branch -D`, since squash merges are not detected by `-d`) and `git fetch --prune`. Leave zero stale branches.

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
  - Every Silver write MUST enforce `incoming.source_lsn > existing.source_lsn` between two live events or two snapshot reads of a row.
  - Between a live event and a snapshot read, the write MUST compare `source_commit_lsn` instead ([architecture.md §4.2](architecture.md), Decision D16 as amended in M06): a live event is applied at an equal or higher value, a snapshot read only at a higher one.
  - Incremental snapshot reads (`op = 'r'`) MUST NEVER overwrite newer live streaming writes (`c`, `u`, `d`).
  - Mutable Silver tables (`products`, `orders`, `order_items`) MUST perform soft deletes (`is_deleted = true`, `deleted_at`, `source_lsn`) rather than physical row removal without LSN retention.
- **No Silver Foreign Keys:** Silver Iceberg tables MUST NOT enforce cross-table foreign keys.
- **Manual Offset Commit & DLQ:** Commit Kafka offsets (`commitSync`) ONLY after Iceberg commits succeed. Route poison-pill/unrecoverable records to `cdc.dlq` with sanitized error metadata, increment DLQ metrics, and advance offsets.
- **Tombstones Are Not Poison Pills:** Null-value Kafka records (Debezium tombstones) MUST be skipped and counted (`cdc_sink_tombstones_skipped_total`), never routed to `cdc.dlq`.
- **Expand-and-Contract Evolution:** Always apply Iceberg `UpdateSchema` expansions prior to source `ALTER TABLE` mutations.

### 3.3 Control-Plane API & Database Invariants
- **Database Isolation:** `control-plane-api` MUST use `postgres-control-plane` (managed via Flyway) and NEVER store control-plane metadata inside `postgres-source`.
- **Security:** Every protected endpoint MUST validate OAuth2 RS256 JWTs and scopes (`cdc:read`, `cdc:write`, `cdc:admin`) against `oauth2-server` JWKS.
- **Idempotency & Pagination:** Every mutating endpoint (`POST`, `PUT`, `PATCH`, `DELETE`) MUST enforce `Idempotency-Key`, scoped per authenticated client (`client_id` + key); every collection `GET` endpoint MUST implement cursor pagination (`cursor`, `limit`, `nextCursor`, `hasMore`).
- **Single Documented Exception — Alertmanager Webhook (`POST /api/v1/alerts/webhook`):** Alertmanager cannot present an OAuth2 JWT or a per-request `Idempotency-Key`. This endpoint instead MUST verify a static shared secret sent by Alertmanager's native `http_config.authorization` as `Authorization: WebhookSecret <secret>` (constant-time comparison; secret from `.env`, never in Git), be served by a separate Spring `SecurityFilterChain` without the OAuth2 resource server, and deduplicate on a hash of Alertmanager's `groupKey` + `status` + alert `startsAt`/`fingerprint` values, per [security.md §2.2](security.md) and [api.md §3.10](api.md). No other endpoint may be exempted without a spec update.
- **Uniform Error Envelope:** Every `4xx` and `5xx` response MUST return `{errorCode, message, logs, logsDump}` via the shared `common-observability` contract, with `logs` bounded (`≤ 50` entries) and `logsDump` strictly sanitized.

---

## 4. Security, Privacy & Public Repository Guardrails
1. **Zero Secrets or PII in Git:** Never commit passwords, private keys, `.env` files, real tokens, emails, or PII. Use `.env.example` with clearly synthetic local defaults.
2. **Mandatory Redaction:** All `logs`, `logsDump`, DLQ metadata, and structured application logs MUST pass through `LogSanitizer` to redact `Authorization: Bearer ...`, `password`, `secret`, `token`, and JDBC credentials.
3. **No Gate Bypassing:** Never disable, weaken, or bypass Spotless, Checkstyle, SpotBugs, FindSecBugs, CodeQL, dependency CVE scans, container scans, or the 80% coverage gate. The SpotBugs baseline is threshold `Medium` with every FindSecBugs `SECURITY` pattern enforced at any rank ([.github/ci-cd-rules.md](.github/ci-cd-rules.md) Phase 9); it may only be tightened. Any SpotBugs exclusion requires a narrow scope and documented security rationale.

---

## 5. Code Quality & Testing Guardrails
1. **Java 21 Standards:** Prefer immutable `record` DTOs, `sealed` error/outcome hierarchies, `switch` pattern matching, and constructor injection. Avoid field injection (`@Autowired` on fields).
2. **No Duplicated Logic:** Extract shared utilities (error mapping, cursor encoding, `LogSanitizer`, Avro field extractors) into `common-observability` or focused helper classes.
3. **Real Verification Over Mocks:**
   - Unit tests verify LSN guard logic, cursor encoding, idempotency hashing, and log sanitization.
   - Integration tests use **Testcontainers** (PostgreSQL 16, Kafka, MinIO/Iceberg) or Compose smoke tests—never claim an integration flow works unless tests executed after the final edit.
   - Never use `@Disabled`, `Assumptions.assumeFalse`, or relaxed assertions to force a green build.
4. **Do Not Commit Build Artifacts:** Ensure `.gitignore` excludes `target/`, `.idea/`, `.DS_Store`, `*.log`, `.env`, and local MinIO/Postgres data volumes.
