package com.cdclab.sink.pipeline;

import java.util.Map;
import java.util.Objects;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * What one processed micro-batch produced; metrics are recorded only after its offsets commit.
 *
 * @param offsets next offset to commit per partition
 * @param appended Bronze rows per {@code table/op}
 * @param dlqRouted poison pills confirmed in the DLQ, per source topic
 * @param tombstones tombstones skipped, per source topic
 */
public record BatchResult(
    Map<TopicPartition, OffsetAndMetadata> offsets,
    Map<TableOp, Long> appended,
    Map<String, Long> dlqRouted,
    Map<String, Long> tombstones) {

  /** Copies the maps. */
  public BatchResult {
    offsets = Map.copyOf(Objects.requireNonNull(offsets, "offsets"));
    appended = Map.copyOf(Objects.requireNonNull(appended, "appended"));
    dlqRouted = Map.copyOf(Objects.requireNonNull(dlqRouted, "dlqRouted"));
    tombstones = Map.copyOf(Objects.requireNonNull(tombstones, "tombstones"));
  }

  /**
   * A source table and operation.
   *
   * @param table source table name
   * @param op Debezium operation
   */
  public record TableOp(String table, String op) {}
}
