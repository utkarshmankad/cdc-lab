package com.cdclab.sink.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * The sink's Micrometer meters (design.md section "Metric ownership"). Prometheus names: {@code
 * cdc_sink_events_processed_total{table,op}}, {@code cdc_sink_dlq_records_total{topic}}, {@code
 * cdc_sink_tombstones_skipped_total{topic}}, {@code
 * cdc_sink_iceberg_commit_duration_seconds{layer}} and {@code cdc_sink_batches_committed_total}.
 */
public final class SinkMetrics {

  private final MeterRegistry registry;

  /**
   * Creates the metrics on a registry.
   *
   * @param registry the registry, already configured with the common tags
   */
  public SinkMetrics(MeterRegistry registry) {
    this.registry = Objects.requireNonNull(registry, "registry");
  }

  /**
   * Registers the DLQ and tombstone counters at zero, so dashboards show 0 instead of no data.
   *
   * @param topics subscribed topics
   */
  public void registerTopics(List<String> topics) {
    for (String topic : topics) {
      dlqRecords(topic, 0);
      tombstonesSkipped(topic, 0);
    }
  }

  /**
   * Counts events durably appended to Bronze.
   *
   * @param table source table name (for example {@code products})
   * @param op Debezium operation
   * @param count number of events
   */
  public void eventsProcessed(String table, String op, long count) {
    Counter.builder("cdc.sink.events.processed")
        .description("CDC events durably appended to Bronze")
        .tag("table", table)
        .tag("op", op)
        .register(registry)
        .increment(count);
  }

  /**
   * Counts poison pills confirmed in the DLQ.
   *
   * @param topic source topic
   * @param count number of records
   */
  public void dlqRecords(String topic, long count) {
    Counter.builder("cdc.sink.dlq.records")
        .description("Poison pills written to cdc.dlq")
        .tag("topic", topic)
        .register(registry)
        .increment(count);
  }

  /**
   * Counts skipped tombstones.
   *
   * @param topic source topic
   * @param count number of tombstones
   */
  public void tombstonesSkipped(String topic, long count) {
    Counter.builder("cdc.sink.tombstones.skipped")
        .description("Null-value Kafka records skipped (never sent to the DLQ)")
        .tag("topic", topic)
        .register(registry)
        .increment(count);
  }

  /**
   * Records the duration of one Iceberg write and commit.
   *
   * @param layer {@code bronze} or {@code silver}
   * @param duration elapsed time
   */
  public void icebergCommit(String layer, Duration duration) {
    Timer.builder("cdc.sink.iceberg.commit.duration")
        .description("Iceberg data-file write and commit duration")
        .tag("layer", layer)
        .publishPercentileHistogram()
        .register(registry)
        .record(duration);
  }

  /** Counts batches whose offsets were committed. */
  public void batchCommitted() {
    Counter.builder("cdc.sink.batches.committed")
        .description("Micro-batches committed to Kafka after the lakehouse commit")
        .register(registry)
        .increment();
  }
}
