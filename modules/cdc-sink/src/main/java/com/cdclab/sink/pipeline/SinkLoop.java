package com.cdclab.sink.pipeline;

import com.cdclab.sink.metrics.SinkMetrics;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The single-threaded poll, process and commit loop (plan.md M05.1).
 *
 * <p>A micro-batch collects polls until it holds the batch size or the flush interval has passed
 * since its first records arrived, so it never exceeds the batch size by more than one poll ({@code
 * max.poll.records}). Offsets are committed with {@code commitSync} only after {@link
 * BatchProcessor} has made the batch durable, and only for partitions still assigned. On any
 * failure the loop seeks every partition of the batch back to its first offset and retries after an
 * exponential backoff (1 s doubling to 30 s), so nothing is lost and nothing is skipped. {@link
 * #stop()} ends the loop after the batch in progress, including its offset commit; records not yet
 * processed are re-delivered after restart.
 */
public final class SinkLoop implements Runnable {

  private static final Logger LOG = LoggerFactory.getLogger(SinkLoop.class);
  private static final Duration INITIAL_BACKOFF = Duration.ofSeconds(1);
  private static final Duration MAX_BACKOFF = Duration.ofSeconds(30);

  private final Consumer<byte[], byte[]> consumer;
  private final List<String> topics;
  private final BatchProcessor processor;
  private final SinkMetrics metrics;
  private final int batchSize;
  private final Duration flushInterval;
  private final Sleeper sleeper;
  private final Clock clock;
  private final Runnable maintenance;
  private volatile boolean running = true;
  private volatile Instant lastActivity;

  /**
   * Creates a loop.
   *
   * @param consumer a consumer with {@code enable.auto.commit=false}
   * @param topics the explicit topic list (never a pattern, so {@code cdc.dlq} is never read)
   * @param processor processes one batch
   * @param metrics records committed counts
   * @param batchSize records after which a micro-batch is processed without waiting longer
   * @param flushInterval longest time records wait for their micro-batch to fill
   * @param sleeper waits between retries
   * @param clock source of liveness timestamps
   * @param maintenance runs after every batch whose offsets are committed; must not throw
   */
  public SinkLoop(
      Consumer<byte[], byte[]> consumer,
      List<String> topics,
      BatchProcessor processor,
      SinkMetrics metrics,
      int batchSize,
      Duration flushInterval,
      Sleeper sleeper,
      Clock clock,
      Runnable maintenance) {
    this.consumer = Objects.requireNonNull(consumer, "consumer");
    this.topics = List.copyOf(Objects.requireNonNull(topics, "topics"));
    this.processor = Objects.requireNonNull(processor, "processor");
    this.metrics = Objects.requireNonNull(metrics, "metrics");
    if (batchSize < 1) {
      throw new IllegalArgumentException("batchSize must be positive");
    }
    this.batchSize = batchSize;
    this.flushInterval = Objects.requireNonNull(flushInterval, "flushInterval");
    this.sleeper = Objects.requireNonNull(sleeper, "sleeper");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.maintenance = Objects.requireNonNull(maintenance, "maintenance");
    this.lastActivity = clock.instant();
  }

  @Override
  public void run() {
    Duration backoff = INITIAL_BACKOFF;
    try {
      consumer.subscribe(topics);
      while (running) {
        List<ConsumerRecord<byte[], byte[]>> batch = collect();
        if (batch.isEmpty()) {
          continue;
        }
        try {
          BatchResult result = processor.process(batch);
          commit(result.offsets());
          record(result);
          backoff = INITIAL_BACKOFF;
        } catch (RuntimeException failure) {
          LOG.warn("Micro-batch failed; rewinding and retrying", failure);
          rewind(batch);
          sleeper.sleep(backoff);
          backoff =
              backoff.multipliedBy(2).compareTo(MAX_BACKOFF) > 0
                  ? MAX_BACKOFF
                  : backoff.multipliedBy(2);
          continue;
        }
        maintenance.run();
      }
    } catch (WakeupException wakeup) {
      if (running) {
        throw wakeup;
      }
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
    } finally {
      running = false;
      consumer.close();
    }
  }

  /** Stops the loop after the batch in progress and wakes a blocked poll. */
  public void stop() {
    running = false;
    consumer.wakeup();
  }

  /**
   * Whether the loop is running and has polled recently.
   *
   * @param maxSilence longest acceptable time since the last poll
   * @return {@code true} if healthy
   */
  public boolean healthy(Duration maxSilence) {
    return running && Duration.between(lastActivity, clock.instant()).compareTo(maxSilence) <= 0;
  }

  /** Polls until the batch is full, the flush interval has passed, or no more records arrive. */
  private List<ConsumerRecord<byte[], byte[]>> collect() {
    List<ConsumerRecord<byte[], byte[]>> batch = new ArrayList<>();
    poll(flushInterval).forEach(batch::add);
    Instant deadline = clock.instant().plus(flushInterval);
    while (!batch.isEmpty() && batch.size() < batchSize) {
      Duration remaining = Duration.between(clock.instant(), deadline);
      if (remaining.isNegative() || remaining.isZero()) {
        break;
      }
      ConsumerRecords<byte[], byte[]> more = poll(remaining);
      if (more.isEmpty()) {
        break;
      }
      more.forEach(batch::add);
    }
    return batch;
  }

  private ConsumerRecords<byte[], byte[]> poll(Duration timeout) {
    ConsumerRecords<byte[], byte[]> polled = consumer.poll(timeout);
    lastActivity = clock.instant();
    return polled;
  }

  /**
   * Commits the offsets of partitions still assigned; the new owner of a revoked partition replays
   * its records. {@link #stop()} may wake this commit, whose batch is already durable, so it is
   * repeated once (the wakeup is consumed by then).
   */
  private void commit(Map<TopicPartition, OffsetAndMetadata> offsets) {
    Map<TopicPartition, OffsetAndMetadata> owned = new HashMap<>(offsets);
    owned.keySet().retainAll(consumer.assignment());
    try {
      consumer.commitSync(owned);
    } catch (WakeupException stopping) {
      consumer.commitSync(owned);
    }
  }

  private void record(BatchResult result) {
    result
        .appended()
        .forEach((tableOp, count) -> metrics.eventsProcessed(tableOp.table(), tableOp.op(), count));
    result.dlqRouted().forEach(metrics::dlqRecords);
    result.tombstones().forEach(metrics::tombstonesSkipped);
    metrics.batchCommitted();
  }

  private void rewind(List<ConsumerRecord<byte[], byte[]>> batch) {
    Map<TopicPartition, Long> first = new HashMap<>();
    for (ConsumerRecord<byte[], byte[]> record : batch) {
      first.merge(
          new TopicPartition(record.topic(), record.partition()), record.offset(), Math::min);
    }
    Set<TopicPartition> assigned = consumer.assignment();
    first.forEach((partition, offset) -> {
      if (assigned.contains(partition)) {
        consumer.seek(partition, offset);
      }
    });
  }
}
