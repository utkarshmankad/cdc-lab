# M06: `cdc-sink` Silver path with LSN guard

M06 completes the sink. After the Bronze append, every micro-batch is applied to `retail_silver.*`: one current row per primary key, soft deletes, and no change on replay.

## How a batch reaches Silver

1. **Map.** [`SilverRowMapper`](../modules/cdc-sink/src/main/java/com/cdclab/sink/silver/SilverRowMapper.java) converts the row image (`after`, or `before` for deletes) to the column types the table has now. The schema is loaded for every batch, so a column added with `UpdateSchema` is filled without a restart. An image that does not fit goes to `cdc.dlq` and to neither layer. An unknown field usually means that the table was not expanded before the source DDL ([debugging.md, Runbook E](../debugging.md)).
2. **Coalesce.** [`BatchCoalescer`](../modules/cdc-sink/src/main/java/com/cdclab/sink/silver/BatchCoalescer.java) keeps the last event per primary key.
3. **Guard.** [`SilverLsnGuard`](../modules/cdc-sink/src/main/java/com/cdclab/sink/silver/SilverLsnGuard.java) applies a change only if it comes after the stored one ([architecture.md §4.2](../architecture.md), D16).
4. **Write.** [`IcebergSilverWriter`](../modules/cdc-sink/src/main/java/com/cdclab/sink/silver/IcebergSilverWriter.java) writes one Parquet file per partition and one position-delete file per partition with replaced rows, and commits them in one `RowDelta`. If every event is skipped, there is no commit.

Kafka offsets are still committed last. If one table fails, the whole batch is replayed, and the guard skips the tables that were already committed.

### The row index

The guard needs the stored position of each key, and the writer needs its file and row number. [`SilverIndex`](../modules/cdc-sink/src/main/java/com/cdclab/sink/silver/SilverIndex.java) keeps both in memory for each table. It is built by reading the table once at first use, and then follows the sink's own commits.

- **Other writers.** The index belongs to one snapshot. If the table has moved on, the index is rebuilt. If another writer commits between the guard and the commit, Iceberg's validation rejects the commit and the batch is retried.
- **Memory.** The location of at most 100,000 rows per table is held (`CDC_SINK_SILVER_INDEX_MAX_KEYS`), least recently used first out, plus a 16-byte fingerprint of every key. A key without a fingerprint is new and needs no lookup. A change to a row whose location was dropped is looked up in the table: slower, with the same result.
- **Compaction.** When the sink merges files, it moves the index along ([architecture.md §4.2](../architecture.md)).

## Metrics added

- `cdc_sink_silver_apply_total{table,outcome}`: `upserted`, `soft_deleted`, `skipped_duplicate_lsn`, `skipped_snapshot_behind_live` and `dlq_routed`, all starting at 0. Events replaced by a newer one in the same batch are not counted.
- `cdc_end_to_end_freshness_seconds{table}`: time from the source change to its Silver commit. Snapshot reads and replayed events are not measured. The buckets reach 1 h, because Micrometer's default limit of 30 s would hide the 300 s alert threshold.
- `cdc_sink_heartbeat_last_source_ts_seconds`: source time of the last heartbeat in Silver. It appears with the first committed heartbeat.
- `cdc_sink_iceberg_commit_duration_seconds{layer="silver"}`.

## Upgrading a local lakehouse

The Silver tables gained the required column `source_commit_lsn`. The sink refuses to start on tables created before M06 and names the missing column. `docker compose down -v` removes the old volumes, and all local data with them.

## Tests

- **Unit:** `SilverLsnGuardTest`, `BatchCoalescerTest`, `HeartbeatStalenessGaugeTest`, `SilverRowMapperTest`, and `IcebergSilverWriterTest` on an in-memory catalog. The last one covers replay, partition moves, restart, a bounded index, a new column, and commits that race with another writer.
- **Integration:** `SinkSilverIT` runs the whole sink against Kafka, Schema Registry, MinIO and the REST catalog. DuckDB 2.0.1, as the read-only account, checks every Silver row. It covers stale snapshot reads, a transaction open during a snapshot, `order_items` before `orders`, soft deletes, and a full replay that adds no Silver snapshot.

## Acceptance evidence (2026-12-12, Colima aarch64, 15 long-running Compose services)

`control-plane-api` and `oauth2-server` were not started, because another local stack could have been using their host ports. The connector was registered by hand.

- **Load with snapshots.** `pgbench` ran inserts, updates and deletes on the four retail tables at 10 transactions per second for 90 s, while three incremental snapshots of all four tables ran. Afterwards the live Silver rows equalled the source: 105 products, 800 orders, 1,600 order items and 938 price changes, with equal content hashes of the compared columns. All 414 deleted rows were kept as soft deletes. There were no duplicate keys and no DLQ records.
- **Freshness.** The mean time from the source commit to the Silver commit was about 2 s. The p95 targets are measured in M12.
- **Ordering rule.** Over 6,934 consecutive pairs of events of the same key, the commit LSN never went back.
- **Offset replay.** With all retail offsets reset to the beginning, the sink drained in about 15 s. No Silver table gained a snapshot, and the content was unchanged.
- **Catalog outage.** `iceberg-rest` was stopped for 20 s while rows changed. Iceberg's own HTTP retries bridged it, lag returned to 0, and Silver equalled the source again.
- **Resources.** 415 of 512 MiB; no restart and no OOM kill. The sink log contains no secret.
- **Image.** Trivy reports 0 fixable HIGH/CRITICAL findings.

### Tentative RCA 1: every incremental snapshot read went to the DLQ

- **Observed symptoms:** during the first load run, 4,290 records reached `cdc.dlq` with the reason "envelope source has no lsn".
- **Key findings:** all of them were `op = r` with `snapshot = incremental`. Debezium 3.7.1 leaves `source.lsn` and `source.txId` empty for these reads. `source.sequence` holds the stream position.
- **Tentative root cause:** the M05 parser required `source.lsn` for every event. Its tests used snapshot reads that had one.
- **Confidence:** high. The decoded records show it.
- **Remediation:** a snapshot read without an LSN takes it from `source.sequence`. A live event without an LSN is still a poison pill. The test fixtures now produce reads the way Debezium does.
- **Post-fix verification:** three snapshots under load, 0 DLQ records.

### Tentative RCA 2: an update committed after a snapshot read was lost in Silver

- **Observed symptoms:** Postgres had `price_cents = 8888`; Silver kept 7777.
- **How it was reproduced:** a transaction updated the row and stayed open for 20 s. An incremental snapshot read the row in the meantime. Then the transaction committed.
- **Key findings:**

  | Event, in stream order | Price | `source_lsn` | Commit LSN in `source.sequence` |
  |---|---:|---:|---:|
  | snapshot read | 7777 | 29908368 | 29908368 |
  | update | 8888 | 29907296 | 29909864 |

- **Root cause:** the pure LSN rule of D16. The update was written before the read but committed after it, so its LSN is lower although it is newer.
- **Confidence:** high. It was reproduced on demand, and Debezium's source confirms what both fields mean.
- **Remediation:** the owner approved amending D16. Live events and snapshot reads are ordered by commit LSN, stored as `source_commit_lsn`.
- **Post-fix verification:** the same experiment left the new price in Silver. `SilverLsnGuardTest` and `SinkSilverIT` contain the case.

### Tentative RCA 3: snapshot rows appeared twice in Bronze

- **Observed symptoms:** right after the connector was registered, one Bronze file held each of three events twice. Nothing had been retried.
- **Key findings:** Debezium creates its topics one by one. The consumer rebalanced between two polls of the same micro-batch, and the second poll started again from the last committed offset.
- **Root cause:** normal at-least-once delivery during a rebalance. Bronze permits duplicates, and Silver counted three `skipped_duplicate_lsn` and kept one row per key.
- **Confidence:** high. The consumer log shows the revocation and the offset reset.
- **Remediation:** none needed.

### Tentative RCA 4: Schema Registry was OOM-killed during diagnosis

- **Observed symptoms:** `schema-registry` exited with code 137, and the Debezium task failed with "Connection refused".
- **Root cause:** a console consumer was started inside the `schema-registry` container. Its second JVM exceeded the 320 MiB limit. **Confidence:** high; `OOMKilled=true`.
- **Remediation:** restart the container, then the connector task. No slot or offset was touched. Diagnostic JVMs must run in their own container.

### Tentative RCA 5: CodeQL failed the first CI run

- **Observed symptoms:** Phase 10 reported two `java/concatenated-sql-query` errors, both in `SinkSilverIT`. All other applicable phases passed, except the Phase 16 gate that depends on them.
- **Root cause:** the test concatenated the container addresses into DuckDB's `CREATE SECRET` and `ATTACH` statements. The values come from Testcontainers, so nothing was exploitable. **Confidence:** high.
- **Remediation:** the values are bound with prepared `SET VARIABLE` statements and read with `getvariable`. No alert was dismissed or suppressed.

## Known limits

- **Small files (solved).** Every batch adds files and a snapshot to each table it changes. Under 10 minutes of sustained load this led to [incident #16](https://github.com/utkarshmankad/cdc-lab/issues/16). Since then the sink compacts its tables and expires snapshots.
- **First transaction after the initial snapshot.** Debezium sends no commit LSN for it, so its own LSN is used. If it was already open while the replication slot was created and it updated a row the snapshot then read, that update could still be skipped.
