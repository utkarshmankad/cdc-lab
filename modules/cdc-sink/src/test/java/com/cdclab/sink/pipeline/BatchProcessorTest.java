package com.cdclab.sink.pipeline;

import static com.cdclab.sink.pipeline.PipelineFixture.ORDERS;
import static com.cdclab.sink.pipeline.PipelineFixture.ORDERS_RAW;
import static com.cdclab.sink.pipeline.PipelineFixture.PRODUCTS;
import static com.cdclab.sink.pipeline.PipelineFixture.PRODUCTS_RAW;
import static com.cdclab.sink.pipeline.PipelineFixture.event;
import static com.cdclab.sink.pipeline.PipelineFixture.poison;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class BatchProcessorTest {

  private final PipelineFixture fixture = new PipelineFixture();

  @Test
  void commitsOncePerTableAndReportsCountsAndNextOffsets() {
    BatchResult result =
        fixture.processor.process(
            List.of(
                event(PRODUCTS, 0, 3, "c"),
                event(PRODUCTS, 0, 4, "c"),
                event(ORDERS, 1, 9, "r"),
                event(PRODUCTS, 2, 1, "u")));

    assertThat(fixture.appends)
        .extracting(PipelineFixture.Append::table)
        .containsExactly(PRODUCTS_RAW, ORDERS_RAW);
    assertThat(fixture.appends.getFirst().rows()).hasSize(3);
    assertThat(fixture.appends)
        .allSatisfy(append ->
            assertThat(append.ingestTs()).isEqualTo(PipelineFixture.NOW.atOffset(ZoneOffset.UTC)));
    assertThat(result.appended())
        .containsOnly(
            Map.entry(new BatchResult.TableOp("products", "c"), 2L),
            Map.entry(new BatchResult.TableOp("products", "u"), 1L),
            Map.entry(new BatchResult.TableOp("orders", "r"), 1L));
    assertThat(result.offsets())
        .containsOnly(
            Map.entry(new TopicPartition(PRODUCTS, 0), new OffsetAndMetadata(5)),
            Map.entry(new TopicPartition(PRODUCTS, 2), new OffsetAndMetadata(2)),
            Map.entry(new TopicPartition(ORDERS, 1), new OffsetAndMetadata(10)));
    assertThat(
            fixture
                .registry
                .get("cdc.sink.iceberg.commit.duration")
                .tag("layer", "bronze")
                .timer()
                .count())
        .isEqualTo(2);
  }

  @Test
  void aTableWhoseOnlyRecordIsPoisonIsNotAppendedTo() {
    BatchResult result =
        fixture.processor.process(List.of(poison(PRODUCTS, 0, 1), event(ORDERS, 0, 2, "c")));

    assertThat(fixture.appends)
        .extracting(PipelineFixture.Append::table)
        .containsExactly(ORDERS_RAW);
    assertThat(result.dlqRouted()).containsExactly(Map.entry(PRODUCTS, 1L));
  }

  @Test
  void aRecordFromAnUnmappedTopicGoesToTheDlq() {
    BatchResult result = fixture.processor.process(List.of(event("cdc.public.unknown", 0, 1, "c")));

    assertThat(fixture.appends).isEmpty();
    assertThat(result.dlqRouted()).containsExactly(Map.entry("cdc.public.unknown", 1L));
    assertThat(fixture.dlqProducer.history()).hasSize(1);
  }

  @Test
  void aLakehouseFailurePropagatesSoNothingIsCommitted() {
    fixture.failures = 1;
    assertThatThrownBy(() ->
            fixture.processor.process(List.of(poison(PRODUCTS, 0, 1), event(PRODUCTS, 0, 2, "c"))))
        .isInstanceOf(IllegalStateException.class)
        .hasMessage("lakehouse unavailable");
    assertThat(fixture.appends).isEmpty();
  }

  @Test
  void appliesEveryBatchToSilverAfterBronzeAndCountsTheOutcomes() {
    fixture.processor.process(List.of(event(PRODUCTS, 0, 3, "c"), event(PRODUCTS, 0, 4, "d")));

    assertThat(fixture.silver.rows("products")).containsOnlyKeys("p-3", "p-4");
    assertThat(silverApplied("upserted")).isEqualTo(1);
    assertThat(silverApplied("soft_deleted")).isEqualTo(1);
    assertThat(commits("silver")).isEqualTo(1);
    assertThat(fixture.registry.get("cdc.end.to.end.freshness").timer().count()).isEqualTo(2);
  }

  @Test
  void aReplayIsCountedAsSkippedWithoutASilverCommitOrFreshnessSample() {
    fixture.processor.process(List.of(event(PRODUCTS, 0, 3, "u"), event(PRODUCTS, 0, 4, "r")));
    fixture.processor.process(List.of(event(PRODUCTS, 0, 3, "u"), event(PRODUCTS, 0, 4, "r")));

    assertThat(silverApplied("upserted")).isEqualTo(2);
    assertThat(silverApplied("skipped_duplicate_lsn")).isEqualTo(2);
    assertThat(commits("silver")).isEqualTo(1);
    // Snapshot reads are not source changes, so only the update was measured, once.
    assertThat(fixture.registry.get("cdc.end.to.end.freshness").timer().count()).isEqualTo(1);
  }

  @Test
  void aRowThatDoesNotFitTheSilverTableGoesToTheDlqAndReachesNeitherLayer() {
    fixture.silver.schema =
        new Schema(
            List.of(Types.NestedField.required(1, "product_id", Types.StringType.get())),
            Set.of(1));

    BatchResult result = fixture.processor.process(List.of(event(PRODUCTS, 0, 3, "c")));

    assertThat(result.dlqRouted()).containsExactly(Map.entry(PRODUCTS, 1L));
    assertThat(fixture.appends).isEmpty();
    assertThat(fixture.silver.rows("products")).isEmpty();
  }

  @Test
  void aSilverFailurePropagatesSoTheBatchIsReplayed() {
    fixture.silver.failures = 1;
    List<ConsumerRecord<byte[], byte[]>> batch = List.of(event(PRODUCTS, 0, 3, "c"));
    assertThatThrownBy(() -> fixture.processor.process(batch)).hasMessage("silver unavailable");
    fixture.processor.process(batch);

    assertThat(fixture.appendedOffsets()).containsExactly(3L, 3L);
    assertThat(fixture.silver.rows("products")).containsOnlyKeys("p-3");
  }

  private double silverApplied(String outcome) {
    return fixture.counter("cdc.sink.silver.apply", "table", "products", "outcome", outcome);
  }

  private long commits(String layer) {
    return fixture
        .registry
        .get("cdc.sink.iceberg.commit.duration")
        .tag("layer", layer)
        .timer()
        .count();
  }
}
