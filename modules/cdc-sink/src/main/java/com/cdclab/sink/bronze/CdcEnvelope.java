package com.cdclab.sink.bronze;

import java.util.Objects;
import java.util.Set;

/**
 * One Debezium change event, flattened to the Bronze columns of database.md section 3.1 (except
 * {@code ingest_ts}, which the writer sets per batch).
 *
 * @param eventId deterministic {@code topic:partition:offset}
 * @param recordKey primary key: the single key field's value, or the key as JSON when composite
 * @param sourceOp {@code c}, {@code u}, {@code d} or {@code r}
 * @param sourceLsn PostgreSQL WAL position ({@code source.lsn})
 * @param sourceTxId source transaction ID, or {@code null}
 * @param sourceTsMs source commit or event timestamp, epoch milliseconds
 * @param snapshot {@code true} for snapshot reads
 * @param kafkaTopic source topic
 * @param kafkaPartition source partition
 * @param kafkaOffset source offset
 * @param beforeJson the {@code before} image as JSON, or {@code null}
 * @param afterJson the {@code after} image as JSON, or {@code null}
 */
public record CdcEnvelope(
    String eventId,
    String recordKey,
    String sourceOp,
    long sourceLsn,
    Long sourceTxId,
    long sourceTsMs,
    boolean snapshot,
    String kafkaTopic,
    int kafkaPartition,
    long kafkaOffset,
    String beforeJson,
    String afterJson) {

  /** Debezium operation codes the sink accepts. */
  public static final Set<String> OPERATIONS = Set.of("c", "u", "d", "r");

  /** Validates the required components. */
  public CdcEnvelope {
    Objects.requireNonNull(eventId, "eventId");
    Objects.requireNonNull(recordKey, "recordKey");
    Objects.requireNonNull(kafkaTopic, "kafkaTopic");
    if (!OPERATIONS.contains(sourceOp)) {
      throw new IllegalArgumentException("unsupported operation: " + sourceOp);
    }
  }
}
