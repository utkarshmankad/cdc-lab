# M05: `cdc-sink` Bronze path, DLQ and offset discipline

M05 adds the running sink: it consumes the five Debezium topics, appends every raw envelope to `retail_bronze.*`, isolates poison pills in `cdc.dlq`, and commits Kafka offsets only after the Iceberg commit. The Silver path, the freshness histogram and the heartbeat gauge arrive in M06.

## How a micro-batch flows

1. **Collect.** [`SinkLoop`](../modules/cdc-sink/src/main/java/com/cdclab/sink/pipeline/SinkLoop.java) polls until it has 500 records or 1 s has passed since the first ones arrived. The topic list is explicit, so `cdc.dlq` is never consumed.
2. **Sort.** [`BatchProcessor`](../modules/cdc-sink/src/main/java/com/cdclab/sink/pipeline/BatchProcessor.java) handles each record:
   - null value (tombstone): skipped and counted, never sent to the DLQ;
   - undecodable, or not a Debezium envelope: sent to `cdc.dlq`;
   - valid: flattened to the 13 Bronze columns of database.md section 3.1.
3. **Make durable.** The batch waits for every DLQ acknowledgement (`acks=all`), then writes one Parquet file and one Iceberg commit per table.
4. **Commit.** `commitSync` runs last, and only for partitions still assigned.

Any other failure (Schema Registry, catalog, object store or DLQ unavailable) commits nothing. The loop seeks back to the first offset of the batch and retries after 1 s, doubling to 30 s. Bronze may therefore hold duplicates of an event, each with the same `event_id` (`topic:partition:offset`), as database.md allows.

On SIGTERM the batch in progress is finished and its offsets are committed before the process exits with status 0. Compose allows 45 s for that. `StopSignal` catches the signal itself: a JVM shutdown hook runs at the same time as Iceberg's own hook, which closes the worker pool that the batch still needs. If the process is killed instead, the batch is replayed at the next start.

## DLQ record

Key and value are the original bytes, each cut to 64 KiB. Everything else is in headers, sanitized by `LogSanitizer`:

| Header | Content |
|---|---|
| `cdc.dlq.source.topic`, `.source.partition`, `.source.offset` | Where the record came from |
| `cdc.dlq.error.class`, `cdc.dlq.error.reason` | Category, and a reason of at most 1,024 characters |
| `cdc.dlq.correlation.id` | UUID of this failure |
| `cdc.dlq.failed.at` | ISO-8601 time |
| `cdc.dlq.payload.truncated` | `true` if the key or value was cut |
| `cdc.dlq.original.<name>` | Up to 32 original headers |

The payload itself is not redacted: it is the evidence needed to repair the producer. The control-plane indexer (M09) must store only the headers. The sink creates `cdc.dlq` at start-up if it is missing (3 partitions, RF 3, `min.insync.replicas=2`).

## Metrics and health

Port 8080, on `cdc-net` only. `/health` returns 200 while the loop is alive and has polled in the last 2 minutes; a lakehouse outage with retries in progress stays 200, because restarting would not help. `/metrics` serves:

- `cdc_sink_events_processed_total{table,op}`
- `cdc_sink_dlq_records_total{topic}` and `cdc_sink_tombstones_skipped_total{topic}`, both starting at 0
- `cdc_sink_iceberg_commit_duration_seconds{layer="bronze"}` (histogram)
- `cdc_sink_batches_committed_total`
- `jvm_memory_*` and `jvm_threads_*`

## Configuration

Only `S3_SECRET_ACCESS_KEY` has no default.

| Variable | Default |
|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | the three Compose brokers |
| `CDC_SINK_GROUP_ID`, `CDC_SINK_TOPICS` | `cdc-sink`, the five captured topics |
| `SCHEMA_REGISTRY_URL`, `ICEBERG_REST_URI`, `S3_ENDPOINT` | the Compose services |
| `S3_ACCESS_KEY_ID`, `S3_REGION` | `cdc_sink_rw`, `us-east-1` |
| `CDC_SINK_MAX_POLL_RECORDS`, `CDC_SINK_FLUSH_INTERVAL_MS` | 500, 1000 |
| `CDC_SINK_METRICS_PORT` | 8080 |
| `CDC_SINK_DLQ_REPLICATION_FACTOR`, `CDC_SINK_DLQ_MIN_INSYNC_REPLICAS` | 3, 2 |

## Design notes

- **Own Avro wire-format decoder.** The format is a magic byte, a schema ID and an Avro datum. Decoding it directly avoids the Confluent serializer jars and their separate Maven repository.
- **No topic auto-creation.** Debezium creates its topics with 3 partitions. A subscription that created them first would use the broker default, so the consumer sets `allow.auto.create.topics=false` and refreshes metadata every 5 s. Until the connector is registered, the Kafka client logs `UNKNOWN_TOPIC_OR_PARTITION` warnings; they are harmless.
- **Dependencies.** Four overrides replace versions with fixed HIGH findings; none is suppressed:
  - Parquet 1.18.2 instead of 1.17.1, because `parquet-jackson` 1.17.1 shades Jackson 2.21.3;
  - lz4-java 1.11.4 and snappy-java 1.1.10.9;
  - commons-configuration2 2.15.1, also in `infra/iceberg-rest` (a medium advisory).
- **Hadoop.** Iceberg's Parquet writer instantiates Hadoop's `Configuration`, so `hadoop-common` is on the runtime classpath without its transitive tree.

## Build and run

The image copies the packaged jar and `target/lib`, so package first:

```bash
./mvnw -B -ntp -DskipTests package
docker compose build cdc-sink
docker compose up -d --wait
```

`SinkBronzeIT` and `LakehouseBootstrapIT` build the `iceberg-rest` image themselves. Where the Docker daemon cannot resolve Maven Central, set `CDC_IT_ICEBERG_REST_IMAGE` to an image already built from `infra/iceberg-rest`. CI leaves it unset.

## Acceptance evidence (2026-12-12, Colima aarch64, full Compose stack, 16 services)

- **Live stream.** With the Debezium connector registered by hand, 6 changes over the four retail tables reached Bronze within 4 s. DuckDB 2.0.1, as `iceberg_readonly`, returned exactly those rows with correct operations, keys and `before`/`after` images. Source-to-Bronze latency was about 2.4 s. Heartbeats landed too.
- **Poison pill and tombstone.** One garbage record and one null-value record were produced to `cdc.public.orders`. `cdc.dlq` received exactly one record, for the garbage one; the tombstone counter rose to 1; later events on the topic were appended.
- **Catalog outage.** `iceberg-rest` was stopped for about 25 s while rows changed. The sink logged 5 failed attempts, stayed up, and drained to lag 0 after the restart with no row missing or duplicated.
- **Offset replay.** After a graceful stop (0.6 s), the retail offsets were reset to the beginning. Every Bronze row count doubled and the number of distinct `event_id` values did not change.
- **Memory:** 330 of 512 MiB. No OOM kill, no restart. The sink log contains no secret.
- **Health:** `stack-health.sh` passed all 7 checks.

### Tentative RCA 1: a poison pill could stall its partition

- **Symptom:** found by review before the first run. A batch whose only record for a table was a poison pill would fail, rewind and fail again forever.
- **Root cause:** the table's row list was created before the record was parsed, so a parse failure left an empty list, which the Bronze writer rejects. Confidence: high.
- **Fix and check:** parse first, then add. `BatchProcessorTest.aTableWhoseOnlyRecordIsPoisonIsNotAppendedTo` covers it.

### Tentative RCA 2: local image builds could not reach Maven Central

- **Symptom:** the `iceberg-rest` image build inside the integration tests failed after its POM changed.
- **Findings:** DNS timed out inside the Colima VM but worked on the host. The VM's resolver setting named 192.168.5.1, while Lima answered on 192.168.5.2. TCP connections worked.
- **Root cause:** a local Colima network fault, not a project defect. Confidence: high.
- **Remediation:** local builds used `--add-host` entries; the VM was not modified. CI builds the image normally.
