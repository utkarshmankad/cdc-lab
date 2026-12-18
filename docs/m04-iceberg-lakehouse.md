# M04: MinIO, Iceberg REST catalog and lakehouse tables

M04 adds the lakehouse storage tier and the `cdc-sink` module's lakehouse bootstrap. The sink's Bronze and Silver write paths arrive in M05 and M06.

| Service | Image | `mem_limit` | Settings (architecture.md §7) |
|---|---|---:|---|
| `postgres-control-plane` | `postgres:16-alpine` 16.16, pinned by digest | 256 MiB | `shared_buffers=64MB`, `work_mem=4MB`, `max_connections=50` |
| `minio` | `cgr.dev/chainguard/minio`, pinned by digest | 256 MiB | single node, volume `/data`, `GOMEMLIMIT=192MiB` |
| `minio-bootstrap` (one-shot) | `cgr.dev/chainguard/minio-client`, pinned by digest | 160 MiB (128 MiB until M17) | `GOMEMLIMIT=96MiB`; exits after provisioning |
| `iceberg-rest` | `cdc-lab/iceberg-rest:${CDC_IMAGE_TAG}`, built from [`infra/iceberg-rest/Dockerfile`](../infra/iceberg-rest/Dockerfile) | 256 MiB | `-Xms96m -Xmx160m -XX:MaxMetaspaceSize=64m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC` |

The configured total is now 5,248 MiB across 15 services, inside the 8,192 MiB ceiling.

## Owner decisions (2026-12-12, asked and answered in the M04 run)

1. **Catalog role naming.** plan.md M04.1 names the Postgres role of the catalog database `iceberg_rest_catalog`. security.md §4 calls it `iceberg_catalog_user` and keeps `iceberg_rest_catalog` for the MinIO account of `iceberg-rest`. Decision: **follow security.md.** The plan.md wording is treated as a typo.
2. **Object store.** Upstream MinIO OSS is archived: dl.min.io answers "410 Gone … archived and no longer maintained", `minio/minio` no longer exists on Docker Hub, and `quay.io/minio` requires authentication. Decision: **use Chainguard's maintained MinIO build** (`cgr.dev/chainguard/minio` and `minio-client`). These images are rebuilt and CVE-patched, run as non-root, are multi-arch and can be pulled anonymously. Every MinIO-based spec still applies. Risk: the free tier publishes only `:latest`, so an old digest may disappear and the pin may need a bump.
3. **REST catalog server.** Decision: **our own image running Iceberg 1.12.0.** The official `apache/iceberg-rest-fixture` was not used: its last release tag is 1.10.1 (newer builds are untagged snapshots), and it ships no PostgreSQL driver. Our image runs the same Iceberg release as the sink's BOM.
4. **Guava CVE-2026-102554.** Iceberg 1.12.0, the newest release, relocates Guava 33.7.1 into `iceberg-bundled-guava-1.12.0.jar`. Guava ≤ 33.7.1 has a denial of service when Java-deserializing crafted collections. cdc-lab never Java-deserializes untrusted data: the catalog speaks JSON and the sink reads Avro. Decision: **one time-boxed `.trivyignore.yaml` entry**, scoped to that jar and PURL and expiring 2027-03-12. Every other finding still fails.
5. **License exceptions.** The approved Logback exception is extended to `modules/cdc-sink/pom.xml`, which inherits Logback through `common-observability`. Jakarta Servlet API 6.0.0, licensed EPL-2.0 OR GPL-2.0 WITH Classpath-exception and a Jetty dependency of the REST image, is accepted under EPL-2.0 for `infra/iceberg-rest/pom.xml` only. The entry expires 2027-03-12.

## Storage tier

- **`postgres-control-plane`:** [`01-databases.sh`](../infra/postgres-control-plane/01-databases.sh) creates the `iceberg_catalog` database. Its owner is `iceberg_catalog_user`, which has full access to it and nothing else. PUBLIC loses `CONNECT` on `control_plane`, `iceberg_catalog` and `postgres`. A live check confirmed that `iceberg_catalog_user` gets "User does not have CONNECT privilege" on `control_plane`. The `control_plane` roles (`cp_app_user` and the Flyway role) arrive with `control-plane-api` in M07.
- **`minio` and `minio-bootstrap`:** [`bootstrap.sh`](../infra/minio/bootstrap.sh) is idempotent. It runs on every `up` and creates the bucket `cdc-lakehouse` plus three accounts, each with its own policy (security.md §4):
  - `cdc_sink_rw`: Get, Put, Delete and List on `cdc-lakehouse`.
  - `iceberg_readonly`: Get and List.
  - `iceberg_rest_catalog`: Get, Put and Delete under `warehouse/*`, and List of that prefix only.

  A live check with `mc` as each account confirmed: the sink can write and delete but cannot create buckets or run `admin`; read-only cannot put; the catalog can write under `warehouse/` but not outside it, and cannot create buckets. The root credentials reach only `minio` and `minio-bootstrap`. `mc admin user add` takes the secret as an argument, so the secret is visible only inside that short-lived container.
- **`iceberg-rest`:** Apache Iceberg 1.12.0 `RESTCatalogServer` with `JdbcCatalog` on `iceberg_catalog` (schema V1) and `S3FileIO` on MinIO. The warehouse is `s3://cdc-lakehouse/warehouse`, and table metadata is written with the `iceberg_rest_catalog` account. Clients receive no object-store credentials: `/v1/config` and load-table responses carry no `config` and no `storage-credentials` (verified).
- **Healthchecks** start no second JVM:
  - MinIO: bash `/dev/tcp` against `/minio/health/ready`, matched with a bash pattern, because the image has neither curl nor grep;
  - `iceberg-rest`: busybox `wget` on `/v1/config`;
  - Postgres: `pg_isready` over TCP.

  `docker compose up -d --wait` handles the one-shot bootstrap, which `iceberg-rest` waits for through `service_completed_successfully`.

## REST catalog image (`infra/iceberg-rest`)

- A build stage (`maven:3.9-eclipse-temurin-21`, pinned by digest) resolves [`pom.xml`](../infra/iceberg-rest/pom.xml) with `mvn -C`, which fails on any checksum mismatch. The resolved jars are:
  - Iceberg core, core-tests, open-api test fixtures, aws and aws-bundle, all 1.12.0;
  - Jetty 12.1.16;
  - pgjdbc 42.7.15;
  - Jackson, pinned to 2.22.3 to fix HIGH findings in Iceberg's 2.22.2;
  - the Hadoop classes `RESTCatalogServer` instantiates: `hadoop-common` 3.4.3 without its transitive dependencies, plus Woodstox, commons-configuration2 and commons-collections4.
- The runtime stage is `eclipse-temurin:21-jre-alpine`, pinned by digest, with `apk upgrade` applied. It runs as uid/gid 10001. Without ignores, trivy finds exactly one HIGH/CRITICAL issue with a fix, CVE-2026-102554 (decision 4). With `.trivyignore.yaml` it finds 0.
- **Credential leak found and fixed.** On start-up, `RESTCatalogServer` logs its full catalog property map at INFO, including `jdbc.password` and `s3.secret-access-key`. The image's entrypoint therefore fixes that logger at WARN. A later `-D` overrides `JAVA_OPTS`, so the setting cannot be turned off from Compose. The integration test asserts that the container logs contain neither secret, and a live check confirmed it.
- Phase 11 now resolves `infra/*/pom.xml` before `trivy fs`, so the image's Maven tree is scanned from the local cache, with strict checksums, instead of from Maven Central. A local run of trivy against Central hit HTTP 429 (`Retry-After: 1800`).

## Lakehouse bootstrap (`modules/cdc-sink`)

- [`LakehouseTables`](../modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/LakehouseTables.java) defines database.md §3 exactly:
  - **Bronze:** `retail_bronze.{products,orders,order_items,price_changes,cdc_heartbeat}_raw`, 13 envelope columns, partitioned by `day(ingest_ts)`.
  - **Silver:** `retail_silver.{products,orders,order_items,price_changes,cdc_heartbeat}`. The domain columns hold UUIDs as `STRING`. Seven guard and soft-delete columns follow them. The primary key is the required identifier field. Partitioning is `bucket(4, product_id)`, `day(created_at)`, `bucket(8, order_id)`, `day(changed_at)`, or none for `cdc_heartbeat`.
  - **Properties:** every table is format v2, Parquet, zstd. Silver tables are merge-on-read for delete, update and merge.
  - **Field IDs:** assigned 1..n in declaration order, which is also the order Iceberg assigns. The catalog therefore stores exactly these IDs (verified through REST and DuckDB). `products.category` (experiment #3) will receive the next ID through `UpdateSchema`.
- [`LakehouseBootstrap`](../modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/LakehouseBootstrap.java) creates missing namespaces and tables, tolerating concurrent creation. Each existing table is checked for:
  - every expected column by field ID, name, type and nullability;
  - the identifier fields;
  - the partition spec;
  - format version 2;
  - the table properties.

  Additive columns are allowed (expand-and-contract). Any other drift fails with every problem listed, and the bootstrap never changes an existing table.
- [`LakehouseBootstrapMain`](../modules/cdc-sink/src/main/java/com/cdclab/sink/lakehouse/LakehouseBootstrapMain.java) is the command-line entry point. It reads `ICEBERG_REST_URI` (http/https only; default `http://iceberg-rest:8181`) and exits with 0 for success, 1 for drift or a catalog failure, and 2 for invalid configuration. It needs no object-store credentials. M05's `cdc-sink` calls it at start-up.
- Logging: `logback.xml` sets INFO and routes every line through `common-observability`'s `SanitizingLayout`. Without the file, Logback logged at DEBUG, including HTTP client wire traces.

Run on the Compose stack:

```bash
./mvnw -B -ntp -pl modules/cdc-sink -am install -DskipTests
./mvnw -B -ntp -pl modules/cdc-sink dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=target/lib
docker run --rm --network cdc-net -v "$PWD/modules/cdc-sink/target:/app:ro" -e ICEBERG_REST_URI=http://iceberg-rest:8181 \
  eclipse-temurin:21-jre-alpine java -cp '/app/cdc-sink-0.1.0-SNAPSHOT.jar:/app/lib/*' com.cdclab.sink.lakehouse.LakehouseBootstrapMain
```

## Tests

- **Unit tests (25):**
  - `LakehouseTablesTest`: names, field IDs, types, nullability, identifier fields, partition specs, properties.
  - `LakehouseBootstrapTest`, against Iceberg's `InMemoryCatalog`: creation, a no-op second run with unchanged metadata files, accepted additive evolution, every kind of drift, concurrent creation, null and immutability contracts.
  - `LakehouseBootstrapMainTest`: exit codes, URI validation, close failure, an unreachable REST catalog.
- **Integration test `LakehouseBootstrapIT`** (Testcontainers). It starts the same images Compose pins, read from `docker-compose.yml`: Postgres with `01-databases.sh`, MinIO with `bootstrap.sh` run twice, and the REST image built from `infra/iceberg-rest`. The containers talk by IP on the default bridge network, so no user-defined network is needed. The test bootstraps twice and checks: 10 created, then 10 verified with identical metadata locations; schema, spec, format v2, location and no snapshot for each table; and no secrets in the REST logs.
- **Coverage (`cdc-sink`, merged unit + IT):** 272/280 lines (97%) and 52/56 branches (93%).
- **Bats suite [`lakehouse_config.bats`](../scripts/ci/tests/lakehouse_config.bats):**
  - trivy suppressions each have an ID, a scope, a statement and an expiry ≤ 90 days;
  - digest pins;
  - the least-privilege catalog and storage identities, and the root credentials held only by `minio` and `minio-bootstrap`;
  - the REST image's hardening and log suppression;
  - MinIO policy scopes;
  - catalog database isolation.

## Acceptance evidence (2026-12-12, Colima aarch64, Docker 29.5.2, Compose 5.8.1)

- **Start-up:** after `docker compose down -v`, `docker compose up -d --wait` started all 15 services in 30–31 s. `minio-bootstrap` exited 0. `stack-health.sh` passed all 7 M02/M03 checks. Memory: `iceberg-rest` about 100–176/256 MiB, `minio` about 36–53/256 MiB, `postgres-control-plane` about 21–41/256 MiB.
- **Bootstrap** (`LakehouseBootstrapMain` on `cdc-net`): the first run printed "10 table(s) created", the second "0 table(s) created, 10 already present and verified". `iceberg_tables` in `iceberg_catalog` holds 5 `retail_bronze` and 5 `retail_silver` rows.
- **DuckDB 2.0.1:** the CLI was SHA-256-verified against the GitHub release and run on `cdc-net` with the `iceberg_readonly` account. `iceberg_scan` on each table's current metadata file returned 0 rows for all 10 tables, with 13 columns for Bronze and 17/14/14/14/10 for Silver. `ATTACH … (TYPE iceberg)` on the REST catalog listed 5 tables in each namespace. DuckDB warns that the `ENDPOINT` attach option is deprecated in favour of `URI`; the final run used `URI`.

### Tentative RCA 1: `minio-bootstrap` OOM-killed

- **Symptom:** `minio-bootstrap` exited with code 137 during `mc admin user add`.
- **Findings:** `docker inspect` showed `OOMKilled=true` at `mem_limit: 64m`. The kernel log shows a memory-cgroup OOM kill of `mc`. Rerunning the same commands with limits of 96 MiB and 128 MiB passed.
- **Root cause:** the Go `mc` client needs more than 64 MiB. **Confidence:** high.
- **Remediation:** `mem_limit: 128m` with `GOMEMLIMIT=96MiB`. **Verification:** bootstrap completes on every `up` and in the integration test, which runs it twice.

### Tentative RCA 2: MinIO healthcheck never passed

- **Symptom:** `minio` was reported unhealthy, and the services that depend on it never started.
- **Findings:** the image has no `grep` (exit 127). MinIO answered 400 to an HTTP/1.0 request with no `Host` header.
- **Root cause:** the probe was wrong; MinIO itself was fine. **Confidence:** high.
- **Remediation:** an HTTP/1.1 request with `Host`, checked with a bash pattern match. The same no-grep fix was applied to `bootstrap.sh`. **Verification:** `minio` turns healthy within about 20 s.

### Tentative RCA 3: Colima guest stall during local verification

- **Symptom:** after the acceptance run, the Colima `default` VM stopped answering. `colima list` reported Running, but guest SSH refused connections and the Docker socket was dead for more than 10 minutes. The unrelated profile `m54-fast` changed from Running to Stopped at about the same time.
- **Findings:**
  1. The previous boot's guest journal has no entries from about 11:55 until NTP timeouts at 12:06, then nothing until the restart.
  2. The kernel log shows no VM-wide OOM kill (only the cgroup OOM of RCA 1, at 11:39).
  3. A 15-service stack, a no-cache image build and trivy had been running.
- **Tentative root cause:** a guest or VM stall of unknown cause. Memory exhaustion was suspected but is **not supported** by the kernel log. **Confidence:** low. A guest OOM kill or a panic would confirm or refute a cause.
- **Remediation:** with owner approval, `colima restart` of the `default` profile only. **Verification:** all final checks were re-run one at a time afterwards: Maven verify, integration test and coverage gate; a no-cache image build and trivy; a fresh Compose stack with stack health, bootstrap ×2 and DuckDB. All passed.
