# M02: HA Kafka layer

M02 adds the first Compose services: a 3-node ZooKeeper quorum, 3 Kafka brokers and Schema Registry, all from Confluent Platform **7.9.11** and pinned by digest. Kafka Connect, Debezium and the source database arrive in M03.

| Service | Image (digest-pinned) | `mem_limit` | JVM flags (architecture.md §7) |
|---|---|---:|---|
| `zookeeper-1..3` | `confluentinc/cp-zookeeper:7.9.11` | 192 MiB | `-Xms96m -Xmx128m -XX:MaxMetaspaceSize=32m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC` |
| `kafka-1..3` | `confluentinc/cp-kafka:7.9.11` | 512 MiB | `-Xms256m -Xmx320m -XX:MaxMetaspaceSize=64m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC` |
| `schema-registry` | `confluentinc/cp-schema-registry:7.9.11` | 320 MiB | `-Xms128m -Xmx192m -XX:MaxMetaspaceSize=64m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC` |

The configured total is 2,432 MiB. The architecture total of 7,296 MiB, with the `load` profile, is reached as later milestones add services.

## Configuration

- **Kafka safety:** `default.replication.factor=3`, `min.insync.replicas=2` and `unclean.leader.election.enable=false`. The offsets topic and the transaction-state topic use RF 3, and the transaction-state topic uses ISR 2. Schema Registry stores schemas in `_schemas` with RF 3. Its default compatibility is `BACKWARD`.
- **Network:** every service is on `cdc-net`, a network with a fixed name. No port is published to the host. Container names equal service names, so `docker kill kafka-2` works as documented.
- **Storage:** named volumes hold ZooKeeper data and logs and each broker's log directory. Remove them with `docker compose down -v`.
- **Healthchecks:** no healthcheck starts a second JVM in a memory-capped container.
  - [`infra/zookeeper/zk-ready.sh`](../infra/zookeeper/zk-ready.sh) sends `srvr`. It passes only for `Mode: leader` or `Mode: follower`, so a node passes only after it joins a quorum. The four-letter commands are whitelisted through `KAFKA_OPTS`, and the AdminServer is disabled.
  - [`infra/kafka/broker-ready.sh`](../infra/kafka/broker-ready.sh) sends a raw Kafka `ApiVersions` v0 request and requires `error_code` 0. A broker answers only after start-up and ZooKeeper registration, so an open port alone does not pass.
  - Schema Registry must return HTTP 200 for `GET /subjects`.
- **Deferred to M10:** the in-process Prometheus JMX exporter and the ZooKeeper Prometheus metrics provider (architecture.md §7). Prometheus itself arrives in M10.

## Run and check

```bash
cp .env.example .env
docker compose up -d --wait
scripts/ci/stack-health.sh
```

`stack-health.sh` runs its probes in a short-lived container. It uses the brokers' own pinned image on `cdc-net`, with a 384 MiB limit and a 128 MiB tool heap. [`scripts/ci/lib/stack_health.py`](../scripts/ci/lib/stack_health.py) then checks the collected output:

1. The quorum has 3 members: exactly one leader and two followers.
2. Brokers 1, 2 and 3 are registered and answering.
3. Every `__consumer_offsets` partition has ISR 3. Schema Registry's group coordination creates this topic at start-up.
4. Schema Registry `GET /subjects` returns 200.

Exit codes are 0 (healthy), 1 (unhealthy) and 2 (malformed report). Optional variables:

- `STACK_HEALTH_SAVE=<file>` keeps the collected report.
- `STACK_HEALTH_REPORT=<file>` evaluates a saved report instead of collecting a new one.

The Bats suite [`scripts/ci/tests/stack_health.bats`](../scripts/ci/tests/stack_health.bats) runs against three reports recorded from the real stack (healthy, `kafka-2` killed, `zookeeper-1` killed) and against synthetic variations of them. M11's smoke test reuses the script.

## Phase 3 topology rule before Connect exists

Phase 3 `compose-budget.sh` used to require exactly three `connect-N` services in every Compose file. Connect arrives in M03, so no M02 Compose file could pass. On 2026-12-12 the owner approved this rule:

- ZooKeeper ×3, Kafka ×3, the memory budget, the Kafka safety settings and the JVM bounds are enforced from M02.
- Connect ×3 is required once `infra/kafka-connect/Dockerfile` exists, or as soon as any `connect-N` service is declared. A partial Connect tier always fails.
- Phase 1 treats `infra/kafka-connect/Dockerfile` as one-way. A PR that removes it fails, so the requirement cannot be switched off again.

## Acceptance evidence (2026-12-12, Colima aarch64, Docker 29.5.2, Compose 5.8.1)

- `docker compose up -d --wait`: all 7 services were healthy in about 16 s. `docker stats` showed brokers at about 320/512 MiB, Schema Registry at 231/320 MiB and ZooKeeper at about 67/192 MiB. There were no OOM kills or restarts.
- `stack-health.sh` passed.
- **Broker loss:**
  1. Created a 3-partition topic with RF 3 and ISR 2.
  2. Produced 100 records with `acks=all` and idempotence.
  3. Ran `docker kill kafka-2`.
  4. Produced 100 more records with `acks=all`.
  5. Consumed from the beginning: 100 + 100 records, 200 unique, none lost.
  6. `stack-health.sh` then failed as expected: broker 2 missing, and 50 of 50 offsets partitions below ISR 3.
- **Recovery:** after `docker start kafka-2`, the broker was healthy again and `stack-health.sh` passed.
- **Second failure:** with `zookeeper-1` killed, the quorum check failed as expected. The same round trip, with `kafka-3` killed while `zookeeper-1` was down, still delivered 200 of 200 records. After both were restarted, `stack-health.sh` passed.

The round trip used the brokers' image, run as short-lived containers on `cdc-net`:

```bash
B=kafka-1:9092,kafka-2:9092,kafka-3:9092
kafka-topics --bootstrap-server "$B" --create --topic m02-failover --partitions 3
seq 1 100 | kafka-console-producer --bootstrap-server "$B" --topic m02-failover --producer-property acks=all
docker kill kafka-2      # from the host
seq 101 200 | kafka-console-producer --bootstrap-server "$B" --topic m02-failover --producer-property acks=all
kafka-console-consumer --bootstrap-server "$B" --topic m02-failover --from-beginning --timeout-ms 20000
```

### Tentative RCA: local network creation failure

- **Incident:** the first `docker compose up` failed with "all predefined address pools have been fully subnetted".
- **Observed symptoms:** `cdc-net` could not be created. No container started.
- **Key findings:**
  1. The Colima default profile already held 31 user networks from another, unrelated Compose project.
  2. Docker's default address pools were exhausted.
  3. `docker compose config` was valid.
- **Tentative root cause:** the host's Docker address pools were exhausted by stale networks. The cause is the host, not this Compose file.
- **Confidence:** high. Creating the network with an explicit subnet outside the default pools succeeded immediately.
- **Safe remediation:** the other project's networks were left untouched. The local run used an override file outside the repository that sets only the `cdc-net` subnet (`10.250.0.0/24`). The committed Compose file keeps automatic addressing, which works on fresh hosts and CI runners.
- **Post-fix verification:** all services were healthy and every acceptance check above passed.
