package com.cdclab.sink.metrics;

import com.cdclab.sink.silver.ApplyOutcome;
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
 * cdc_sink_iceberg_commit_duration_seconds{layer}}, {@code
 * cdc_sink_silver_apply_total{table,outcome}}, {@code cdc_end_to_end_freshness_seconds{table}},
 * {@code cdc_sink_heartbeat_last_source_ts_seconds} and {@code cdc_sink_batches_committed_total}.
 */
public final class SinkMetrics {

  /**
   * Histogram range of the freshness timer: it must reach past the 300 s alert threshold, which
   * Micrometer's default upper bound of 30 s would hide.
   */
  private static final Duration MIN_FRESHNESS = Duration.ofMillis(100);

  private static final Duration MAX_FRESHNESS = Duration.ofHours(1);

  private final MeterRegistry registry;
  private final HeartbeatStalenessGauge heartbeat;

  /**
   * Creates the metrics on a registry.
   *
   * @param registry the registry, already configured with the common tags
   */
  public SinkMetrics(MeterRegistry registry) {
    this.registry = Objects.requireNonNull(registry, "registry");
    this.heartbeat = new HeartbeatStalenessGauge(registry);
  }

  /**
   * Registers the DLQ, tombstone and Silver counters at zero, so dashboards show 0 instead of no
   * data.
   *
   * @param topics subscribed topics
   */
  public void registerTopics(List<String> topics) {
    for (String topic : topics) {
      dlqRecords(topic, 0);
      tombstonesSkipped(topic, 0);
      for (ApplyOutcome outcome : ApplyOutcome.values()) {
        silverApplied(sourceTable(topic), outcome, 0);
      }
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
    silverApplied(sourceTable(topic), ApplyOutcome.DLQ_ROUTED, count);
  }

  /**
   * Counts what the LSN guard did with events of one Silver table.
   *
   * @param table source table name
   * @param outcome what happened
   * @param count number of events
   */
  public void silverApplied(String table, ApplyOutcome outcome, long count) {
    Counter.builder("cdc.sink.silver.apply")
        .description("Change events per Silver LSN-guard outcome")
        .tag("table", table)
        .tag("outcome", outcome.label())
        .register(registry)
        .increment(count);
  }

  /**
   * Records the time from a source change to its Silver commit.
   *
   * @param table source table name
   * @param freshness elapsed time; clock skew below zero counts as zero
   */
  public void freshness(String table, Duration freshness) {
    Timer.builder("cdc.end.to.end.freshness")
        .description("Time from the source change to its Silver commit")
        .tag("table", table)
        .publishPercentileHistogram()
        .minimumExpectedValue(MIN_FRESHNESS)
        .maximumExpectedValue(MAX_FRESHNESS)
        .register(registry)
        .record(freshness.isNegative() ? Duration.ZERO : freshness);
  }

  /**
   * The gauge behind the heartbeat-staleness alert.
   *
   * @return the gauge
   */
  public HeartbeatStalenessGauge heartbeat() {
    return heartbeat;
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

  private static String sourceTable(String topic) {
    return topic.substring(topic.lastIndexOf('.') + 1);
  }

  /** Counts batches whose offsets were committed. */
  public void batchCommitted() {
    Counter.builder("cdc.sink.batches.committed")
        .description("Micro-batches committed to Kafka after the lakehouse commit")
        .register(registry)
        .increment();
  }
}
