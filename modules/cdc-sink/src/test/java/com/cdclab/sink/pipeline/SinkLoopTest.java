package com.cdclab.sink.pipeline;

import static com.cdclab.sink.pipeline.PipelineFixture.PRODUCTS;
import static com.cdclab.sink.pipeline.PipelineFixture.event;
import static com.cdclab.sink.pipeline.PipelineFixture.poison;
import static com.cdclab.sink.pipeline.PipelineFixture.tombstone;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cdclab.sink.bronze.CdcEnvelope;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.junit.jupiter.api.Test;

class SinkLoopTest {

  private static final TopicPartition P0 = new TopicPartition(PRODUCTS, 0);
  private static final TopicPartition P1 = new TopicPartition(PRODUCTS, 1);
  private static final Duration FLUSH = Duration.ofSeconds(1);

  private final PipelineFixture fixture = new PipelineFixture();
  private final CommitLog consumer = new CommitLog();
  private final List<Duration> sleeps = new ArrayList<>();
  private final MutableClock clock = new MutableClock();
  private int maintained;

  @Test
  void commitsOffsetsOnlyAfterTheBatchIsDurableAndRecordsMetrics() {
    SinkLoop loop = loop(500);
    assign(P0);
    consumer.schedulePollTask(() ->
        add(
            event(PRODUCTS, 0, 0, "c"),
            poison(PRODUCTS, 0, 1),
            tombstone(PRODUCTS, 0, 2),
            event(PRODUCTS, 0, 3, "u")));
    stopWhenIdle(loop, 2);
    loop.run();

    assertThat(fixture.appendedOffsets()).containsExactly(0L, 3L);
    assertThat(consumer.commits).containsExactly(Map.of(P0, new OffsetAndMetadata(4)));
    assertThat(consumer.closed()).isTrue();
    assertThat(fixture.counter("cdc.sink.events.processed", "table", "products", "op", "c"))
        .isEqualTo(1);
    assertThat(fixture.counter("cdc.sink.dlq.records", "topic", PRODUCTS)).isEqualTo(1);
    assertThat(fixture.counter("cdc.sink.tombstones.skipped", "topic", PRODUCTS)).isEqualTo(1);
    assertThat(fixture.counter("cdc.sink.batches.committed")).isEqualTo(1);
    assertThat(maintained).isEqualTo(1);
  }

  @Test
  void collectsSeveralPollsIntoOneMicroBatchUpToTheBatchSize() {
    SinkLoop loop = loop(3);
    assign(P0);
    consumer.schedulePollTask(() -> add(event(PRODUCTS, 0, 0, "c")));
    consumer.schedulePollTask(() -> add(event(PRODUCTS, 0, 1, "c"), event(PRODUCTS, 0, 2, "c")));
    consumer.schedulePollTask(() -> add(event(PRODUCTS, 0, 3, "c")));
    stopWhenIdle(loop, 2);
    loop.run();

    assertThat(consumer.commits)
        .containsExactly(
            Map.of(P0, new OffsetAndMetadata(3)), Map.of(P0, new OffsetAndMetadata(4)));
  }

  @Test
  void theFlushIntervalEndsAMicroBatchThatNeverFills() {
    SinkLoop loop = loop(500);
    assign(P0);
    consumer.schedulePollTask(() -> add(event(PRODUCTS, 0, 0, "c")));
    consumer.schedulePollTask(() -> {
      clock.advance(FLUSH);
      add(event(PRODUCTS, 0, 1, "c"));
    });
    consumer.schedulePollTask(() -> add(event(PRODUCTS, 0, 2, "c")));
    stopWhenIdle(loop, 2);
    loop.run();

    assertThat(consumer.commits)
        .containsExactly(
            Map.of(P0, new OffsetAndMetadata(2)), Map.of(P0, new OffsetAndMetadata(3)));
  }

  @Test
  void aFailedBatchIsRewoundAndRetriedWithGrowingBackoffUntilItSucceeds() {
    fixture.failures = 7;
    SinkLoop loop = loop(500);
    assign(P0, P1);
    consumer.keepRecords = true;
    consumer.schedulePollTask(() ->
        add(event(PRODUCTS, 0, 0, "c"), event(PRODUCTS, 0, 1, "c"), event(PRODUCTS, 1, 0, "c")));
    consumer.stopAfterCommit = loop;
    loop.run();

    assertThat(sleeps)
        .extracting(Duration::toSeconds)
        .containsExactly(1L, 2L, 4L, 8L, 16L, 30L, 30L);
    assertThat(fixture.appendedOffsets()).containsExactlyInAnyOrder(0L, 1L, 0L);
    assertThat(consumer.commits)
        .containsExactly(Map.of(P0, new OffsetAndMetadata(2), P1, new OffsetAndMetadata(1)));
    assertThat(fixture.counter("cdc.sink.batches.committed")).isEqualTo(1);
  }

  @Test
  void aPartitionRevokedWhileTheBatchFillsIsNotCommitted() {
    SinkLoop loop = loop(500);
    assign(P0, P1);
    consumer.schedulePollTask(() -> add(event(PRODUCTS, 0, 0, "c"), event(PRODUCTS, 1, 0, "c")));
    consumer.schedulePollTask(() -> consumer.rebalance(List.of(P1)));
    stopWhenIdle(loop, 2);
    loop.run();

    assertThat(fixture.appendedOffsets()).containsExactlyInAnyOrder(0L, 0L);
    assertThat(consumer.commits).containsExactly(Map.of(P1, new OffsetAndMetadata(1)));
  }

  @Test
  void aPartitionRevokedBeforeARetryIsNotRewound() {
    fixture.failures = 1;
    SinkLoop loop = loop(500);
    assign(P0, P1);
    consumer.keepRecords = true;
    consumer.stopAfterCommit = loop;
    consumer.schedulePollTask(() -> add(event(PRODUCTS, 0, 0, "c"), event(PRODUCTS, 1, 0, "c")));
    consumer.schedulePollTask(() -> consumer.rebalance(List.of(P1)));
    loop.run();

    assertThat(sleeps).hasSize(1);
    assertThat(fixture.appends.getFirst().rows())
        .extracting(CdcEnvelope::kafkaPartition)
        .containsExactly(1);
    assertThat(consumer.commits).containsExactly(Map.of(P1, new OffsetAndMetadata(1)));
  }

  @Test
  void stoppingDuringTheCommitStillCommitsTheDurableBatch() {
    SinkLoop loop = loop(500);
    assign(P0);
    consumer.wakeupsDuringCommit = 1;
    consumer.stopAfterCommit = loop;
    consumer.schedulePollTask(() -> add(event(PRODUCTS, 0, 0, "c")));
    loop.run();

    assertThat(consumer.commits).containsExactly(Map.of(P0, new OffsetAndMetadata(1)));
    assertThat(loop.healthy(Duration.ofDays(1))).isFalse();
  }

  @Test
  void anUnexpectedWakeupEndsTheLoopWithAnError() {
    SinkLoop loop = loop(500);
    assign(P0);
    consumer.schedulePollTask(consumer::wakeup);
    assertThatThrownBy(loop::run).isInstanceOf(WakeupException.class);
    assertThat(consumer.closed()).isTrue();
  }

  @Test
  void interruptionDuringBackoffEndsTheLoopWithoutCommitting() {
    fixture.failures = 1;
    SinkLoop loop =
        new SinkLoop(
            consumer,
            List.of(PRODUCTS),
            fixture.processor,
            fixture.metrics,
            500,
            FLUSH,
            duration -> {
              throw new InterruptedException();
            },
            clock,
            () -> {});
    assign(P0);
    consumer.schedulePollTask(() -> add(event(PRODUCTS, 0, 0, "c")));
    loop.run();

    assertThat(Thread.interrupted()).isTrue();
    assertThat(consumer.commits).isEmpty();
  }

  @Test
  void healthTurnsDownWhenPollingStalls() {
    SinkLoop loop = loop(1);
    assertThat(loop.healthy(Duration.ofMinutes(2))).isTrue();
    clock.advance(Duration.ofMinutes(3));
    assertThat(loop.healthy(Duration.ofMinutes(2))).isFalse();
    assertThatThrownBy(() -> loop(0)).isInstanceOf(IllegalArgumentException.class);
  }

  private SinkLoop loop(int batchSize) {
    return new SinkLoop(
        consumer,
        List.of(PRODUCTS),
        fixture.processor,
        fixture.metrics,
        batchSize,
        FLUSH,
        sleeps::add,
        clock,
        () -> maintained++);
  }

  private void assign(TopicPartition... partitions) {
    consumer.schedulePollTask(() -> {
      consumer.rebalance(List.of(partitions));
      for (TopicPartition partition : partitions) {
        consumer.updateBeginningOffsets(Map.of(partition, 0L));
      }
    });
  }

  @SafeVarargs
  private void add(ConsumerRecord<byte[], byte[]>... records) {
    for (ConsumerRecord<byte[], byte[]> record : records) {
      consumer.add(record);
    }
  }

  private void stopWhenIdle(SinkLoop loop, int idlePolls) {
    for (int i = 1; i < idlePolls; i++) {
      consumer.scheduleNopPollTask();
    }
    consumer.schedulePollTask(loop::stop);
  }

  /** Records commits; can replay records after a seek and wake a commit like a real consumer. */
  private static final class CommitLog extends MockConsumer<byte[], byte[]> {

    private final List<Map<TopicPartition, OffsetAndMetadata>> commits = new ArrayList<>();
    private final List<ConsumerRecord<byte[], byte[]>> added = new ArrayList<>();
    private boolean keepRecords;
    private int wakeupsDuringCommit;
    private SinkLoop stopAfterCommit;

    CommitLog() {
      super("earliest");
    }

    void add(ConsumerRecord<byte[], byte[]> record) {
      added.add(record);
      addRecord(record);
    }

    @Override
    public synchronized void seek(TopicPartition partition, long offset) {
      super.seek(partition, offset);
      if (keepRecords) {
        schedulePollTask(() ->
            added.stream()
                .filter(r -> assignment().contains(partition))
                .filter(r -> r.partition() == partition.partition() && r.offset() >= offset)
                .forEach(this::addRecord));
      }
    }

    @Override
    public synchronized void commitSync(Map<TopicPartition, OffsetAndMetadata> offsets) {
      if (wakeupsDuringCommit > 0) {
        wakeupsDuringCommit--;
        throw new WakeupException();
      }
      super.commitSync(offsets);
      commits.add(Map.copyOf(offsets));
      if (stopAfterCommit != null) {
        stopAfterCommit.stop();
      }
    }
  }

  /** A clock the test moves. */
  private static final class MutableClock extends Clock {

    private Instant now = PipelineFixture.NOW;

    void advance(Duration duration) {
      now = now.plus(duration);
    }

    @Override
    public Instant instant() {
      return now;
    }

    @Override
    public ZoneId getZone() {
      return ZoneId.of("UTC");
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }
  }
}
