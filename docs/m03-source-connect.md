# M03: Source Postgres, Kafka Connect ×3 and Debezium

M03 adds the CDC source and capture tier to the M02 streaming layer:

| Service | Image | `mem_limit` | Engine / JVM settings (architecture.md §7) |
|---|---|---:|---|
| `postgres-source` | `postgres:16-alpine` (16.16), pinned by digest | 384 MiB | `shared_buffers=96MB`, `work_mem=4MB`, `max_connections=60` |
| `connect-1..3` | `cdc-lab/kafka-connect:${CDC_IMAGE_TAG}`, built from [`infra/kafka-connect/Dockerfile`](../infra/kafka-connect/Dockerfile) | 512 MiB each | `-Xms256m -Xmx256m -XX:MaxMetaspaceSize=96m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC`, `MALLOC_ARENA_MAX=2` (both since M14) |

The configured total is now 4,352 MiB across 11 services, inside the 8,192 MiB ceiling. Phase 3 now enforces Connect ×3, because `infra/kafka-connect/Dockerfile` exists (M02 owner decision).

## Source database (`postgres-source`)

- **Replication settings** (database.md §2.1): `wal_level=logical`, `max_replication_slots=4`, `max_wal_senders=4` and `max_slot_wal_keep_size=-1`. With the last setting the slot keeps WAL during outages, so the volume needs at least 5 GiB free.
- **Initialization:** two scripts in `infra/postgres-source/` run once, when the data volume is empty.
  - [`01-roles.sh`](../infra/postgres-source/01-roles.sh) creates the six least-privilege login roles of security.md §4. Each password comes from `.env` and reaches `psql` as a variable, so it never appears in SQL text or process arguments. PUBLIC loses `CONNECT` on `retail` and `postgres` and loses `CREATE` on `public`.
  - [`02-retail-schema.sql`](../infra/postgres-source/02-retail-schema.sql) creates the tables of database.md §2.3: `products`, `orders`, `order_items` and `price_changes`, plus `debezium_signal`, `cdc_heartbeat` (seeded with row `id = 1`) and `wal_ballast`. It also sets `REPLICA IDENTITY FULL` on the 4 retail tables and creates the publication `cdc_retail_pub` over exactly the 6 captured tables, leaving `wal_ballast` out. Finally it applies the ownership and grant matrix.
- **Roles and privileges** (verified live with `psql` as each role over `cdc-net`):

  | Role | Holds | Denied (observed) |
  |---|---|---|
  | `debezium_replicator` | `LOGIN REPLICATION`; `SELECT` on the 4 retail tables; `SELECT, INSERT, DELETE` on `debezium_signal`; `INSERT, UPDATE` on `cdc_heartbeat` | `SELECT` on `cdc_heartbeat`; `CREATE TABLE` (no `CREATE` on `public`) |
  | `cp_signal_writer` | `SELECT, INSERT` on `debezium_signal` | any retail table |
  | `cp_slot_admin` | `LOGIN REPLICATION` | every table |
  | `traffic_gen_user` | DML on the 4 retail tables and `wal_ballast` (+ `USAGE` on its sequence) | `debezium_signal` |
  | `schema_evolver` | owns the 4 retail tables, so it can `ALTER TABLE` | `CREATE TABLE` |
  | `postgres_exporter` | `pg_monitor` | table data |

  No service connects as the bootstrap superuser `postgres` (`CDC_SOURCE_ADMIN_PASSWORD`). The publication belongs to that superuser, which is why the connector uses `publication.autocreate.mode=disabled`.
- **Healthcheck:** the check runs `pg_isready` against `127.0.0.1`. During initialization the entrypoint's temporary server listens only on the Unix socket, so the check passes only after the init scripts have finished.

## Kafka Connect image (`infra/kafka-connect/Dockerfile`)

- **Base:** `confluentinc/cp-kafka-connect:7.9.11`, pinned by its multi-arch index digest. That is Kafka 3.9 on Java 17, the same Platform patch as M02.
- **Debezium PostgreSQL 3.7.1.Final:** downloaded from Maven Central over HTTPS in a separate stage and checked with `sha256sum -c` against the SHA-256 that Central publishes (`0b2ec2bb…f955`). 3.7.1.Final is the latest stable release; 3.8.0 is still Beta1.
- **Confluent Avro converter:** shipped in the base image. Its jar is checked against a pinned SHA-256 (`a2f013cd…cfab`). The plugin path is `/opt/cdc-lab/connect-plugins` and holds only `debezium-connector-postgres` and `kafka-serde-tools`, so the worker never scans the rest of `/usr/share/java`.
- **User:** the image runs as the base image's non-root `appuser` (uid 1000).
- **Phase 12 hardening.** The unmodified base image had **69 HIGH/CRITICAL findings with a fix available** (trivy 0.77.0, `--ignore-unfixed`):

  | Source | Findings | Remediation |
  |---|---:|---|
  | RHEL 8.10 packages (glibc, krb5, platform-python, sqlite, json-glib) | 50 | `microdnf -y update` from the UBI 8 repositories at build time |
  | Guava 32.0.1 and async-http-client 2.16.1, bundled in Control Center, ACL, telemetry, monitoring interceptors, REST utils and the Schema Registry server | 13 | Those directories were removed. A Connect worker never loads them: they are on neither the worker classpath nor the plugin path. |
  | Guava 32.0.1 in `kafka-serde-tools` (the Avro converter plugin) | 1 | Replaced with Guava 33.8.0-jre and failureaccess 1.0.3, both SHA-256-verified |
  | msgpack, urllib3 and setuptools vendored inside `pip` | 5 | `pip` is uninstalled; nothing uses it at run time |

  The final image has **0** such findings. No `.trivyignore.yaml` entry was added and no gate was relaxed. The trade-off is that `microdnf update` makes the OS layer depend on the build date. The base digest stays pinned, and each Phase 12 run rescans the image it builds.

## Connect workers (`connect-1..3`)

- **Cluster:** distributed group `cdc-connect-cluster` with `connect.protocol=sessioned`. The internal topics `connect-configs`, `connect-offsets` and `connect-status` have RF 3 and `min.insync.replicas=2`, set through the KIP-605 `*.storage.min.insync.replicas` settings. Verified with `kafka-configs --describe`.
- **Converters:** Avro for both keys and values, registered in `schema-registry`. Producers use `acks=all`. `client.id` equals the service name, so the members of the group are identifiable.
- **Secrets:** `config.providers=env` uses `EnvVarConfigProvider` (KIP-887), limited by `allowlist.pattern` to `^CDC_SOURCE_DB_PASSWORD$`. A connector config holds only `${env:CDC_SOURCE_DB_PASSWORD}`, and `GET /connectors/<name>/config` returns that placeholder, never the value (verified).
- **Failover tuning:** `scheduled.rebalance.max.delay.ms=10000` and `offset.flush.interval.ms=10000`. The reasons are in the Tentative RCAs below.
- **Healthcheck:** `curl` on `GET /health` (Kafka 3.9, KIP-1017). It returns 200 only after the worker has completed startup. It uses no second JVM.

## Reference connector (`infra/kafka-connect/retail-pg-source.json`)

This file matches architecture.md §4.1:

- `topic.prefix=cdc` and `plugin.name=pgoutput`;
- slot `debezium_retail_slot`;
- the publication `cdc_retail_pub`, with `publication.autocreate.mode=disabled`;
- `table.include.list` equal to the 6 published tables, `debezium_signal` included;
- `signal.enabled.channels=source` and `signal.data.collection=public.debezium_signal`;
- `heartbeat.interval.ms=15000`;
- `tombstones.on.delete=false`;
- Avro-safe name adjustment;
- auto-created topics with 3 partitions, RF 3 and ISR 2.

The heartbeat must work with only the write privileges that security.md §4 grants on `cdc_heartbeat` (`INSERT, UPDATE`):

- `heartbeat.action.query` is `UPDATE public.cdc_heartbeat SET ts = now(), seq = txid_current()`. It references no table column, so it needs no `SELECT`, and `txid_current()` increases monotonically.
- `snapshot.include.collection.list` leaves out `cdc_heartbeat`, because snapshotting a table needs `SELECT`. Heartbeat rows still stream from the WAL every 15 s.

M08 retires direct registration. The JSON above is now a server-side template. Use [the API registration request](../README.md#step-4-obtain-an-oauth2-token--register-the-source-connector) on a fresh stack. An existing manually registered connector or unmanaged slot must be reconciled separately before reuse. Preserve its WAL and offsets until migration is explicitly planned. The API never drops an unmanaged slot to resolve a registration conflict.

## Stack health (M03.5)

[`scripts/ci/stack-health.sh`](../scripts/ci/stack-health.sh) keeps the four M02 checks and adds three:

5. **3 Connect workers in group `cdc-connect-cluster`.** `kafka-consumer-groups` refuses groups of protocol type `connect` ("is not a consumer group"). The tool container therefore runs [`lib/connect_group_probe.py`](../scripts/ci/lib/connect_group_probe.py), a standard-library client that sends FindCoordinator v0 and DescribeGroups v0. The group must be `Stable`, of type `connect`, and its members must be exactly `connect-1`, `connect-2` and `connect-3`.
6. **Debezium plugin present.** `GET /connector-plugins` on each worker must list `io.debezium.connector.postgresql.PostgresConnector`.
7. **Source reachable with logical replication.** A short-lived container from the `postgres-source` image connects over `cdc-net` as `debezium_replicator` with `replication=database` and runs `IDENTIFY_SYSTEM` on database `retail`. It also requires `wal_level=logical`, the `REPLICATION` attribute, and `cdc_retail_pub` publishing exactly the 6 tables. The password comes from `CDC_SOURCE_DB_PASSWORD` or from `.env`, and reaches the container only through its environment.

The Bats suite now has 26 stack-health tests. They run against five reports recorded from the real M03 stack (healthy; `kafka-2`, `zookeeper-1` or `connect-1` killed; `postgres-source` stopped), against synthetic variants of those reports, and against a fake-broker test of the probe's protocol encoding. A separate suite, [`kafka_connect_config.bats`](../scripts/ci/tests/kafka_connect_config.bats), pins the connector-config and image invariants above.

## Acceptance evidence (2026-12-12, Colima aarch64, Docker 29.5.2, Compose 5.8.1)

- **Start-up:** `docker compose up -d --wait` brought all 11 services up healthy in 26–30 s. `docker stats` showed Connect workers at about 331–349 of 512 MiB, brokers at about 340/512 MiB and `postgres-source` at about 20–55/384 MiB. There were no OOM kills.
- **Health:** `stack-health.sh` passed all 7 checks.
- **Connector:** after registration the connector and its task were `RUNNING`. The initial snapshot completed, and the slot `debezium_retail_slot` (`pgoutput`) became active. No permission errors appeared, and the heartbeat row advanced every 15 s.
- **Capture:** `traffic_gen_user` inserted one row into each of the 4 retail tables. `kafka-avro-console-consumer` decoded `op=c` records from `cdc.public.products`, `cdc.public.orders`, `cdc.public.order_items` and `cdc.public.price_changes`, plus `op=u` heartbeat records from `cdc.public.cdc_heartbeat`. Schema Registry listed `-key` and `-value` subjects for all five topics. The topics have 3 partitions, RF 3 and `min.insync.replicas=2`.
- **Worker crash:** the task ran on `connect-1`, and `docker kill connect-1` was sent at 05:07:13Z. The task was `RUNNING` on `connect-3` **22 s** later. Its log shows "Found previous partition offset" and "no snapshot will be executed". After the failover, an `UPDATE` to `products` and an `INSERT` into `orders` were both captured. Per topic, the records were exactly: products 1 `c` + 1 `u`; orders 2 `c`; order_items 1 `c`; price_changes 1 `c`. There were no duplicates and no losses. With the worker down, `stack-health.sh` failed only the group and plugin checks.
- **Other faults:** a stopped `postgres-source` failed only the source check. Killing `kafka-2` failed the broker and ISR checks, and killing `zookeeper-1` failed the quorum check. After each restart all 7 checks passed, and the connector was `RUNNING` again.
- **Final run, after the last edit:** the image was rebuilt with `--no-cache` and trivy again found 0 fixable HIGH/CRITICAL. The stack started from empty volumes, and `stack-health.sh` passed 7/7. Killing the task owner `connect-1` moved the task to `connect-2` in 13 s. The per-topic counts were again exactly one record per change.
- **Image:** Phase 12 was run locally: build, non-root `appuser`, digest-pinned `FROM` lines, and `trivy image --severity HIGH,CRITICAL --ignore-unfixed` exited 0.

### Tentative RCA 1: killed worker's task not reassigned for 5 minutes

- **Experiment:** worker crash (testing.md §8, experiment 2, which requires reassignment within 30 s).
- **Observed symptoms:** `docker kill connect-1` was sent at 04:55:00Z. The surviving workers rebalanced at 04:55:11 with an empty assignment and `delay=300000`. The status still showed the task on `connect-1`.
- **Key findings:**
  1. The worker log shows `scheduled.rebalance.max.delay.ms = 300000`, the Kafka default.
  2. Under incremental cooperative rebalancing, a departed worker's connectors and tasks are held for that delay in case it returns.
  3. The task moved to `connect-2` at 05:00:15, exactly 300 s after the rebalance.
- **Tentative root cause:** the default scheduled-rebalance delay of 300 s.
- **Confidence:** high. The reassignment time matched the configured delay to the second.
- **Safe remediation:** set `CONNECT_SCHEDULED_REBALANCE_MAX_DELAY_MS=10000`. Detection takes about 10 s of session timeout, so failover takes about 20 s. No data, offsets or slot were touched.
- **Post-fix verification:** reassignment took 20 s, 22 s and 13 s in three runs.

### Tentative RCA 2: initial snapshot re-run after an early worker crash

- **Experiment:** worker crash, about 30 s after the connector was registered.
- **Observed symptoms:** after the failover, the products, orders, order_items and price_changes topics each held an extra `op=r` record for the rows inserted before the crash.
- **Key findings:**
  1. The new owner logged "No previous offsets found" and "data will be snapshotted".
  2. The worker uses the default `offset.flush.interval.ms` of 60 s, and the task was killed 30 s after it started, before any source offset was committed.
  3. No `c` event was duplicated or lost, because Debezium skips WAL older than the snapshot position.
- **Tentative root cause:** no source offset had been committed yet, so the next owner treated the connector as new.
- **Confidence:** high. The log lines and the timing are unambiguous.
- **Safe remediation:** set `CONNECT_OFFSET_FLUSH_INTERVAL_MS=10000`, which bounds replay after a crash to about 10 s. Delivery stays at-least-once by design: the Silver LSN guard (M06) absorbs replays. The slot was not dropped and offsets were not edited.
- **Post-fix verification:** a crash 15 s after registration resumed from the stored offset without re-running the snapshot, with exactly-once counts (see the acceptance evidence above).

### Observation outside M03 scope: broker restart right after a kill

`docker start kafka-2`, issued about 15 s after `docker kill kafka-2`, exited with a `NullPointerException` in the ZooKeeper ephemeral-node check. The old broker session had not yet expired (`zookeeper.session.timeout.ms` defaults to 18 s). Restarting after 40 s or more worked. A later `docker compose up -d --wait` also brought the broker back healthy. M03 does not change this M02 behaviour. The failure experiments (M13–M15) should allow for the session expiry, or add a restart policy, when they restart brokers.
