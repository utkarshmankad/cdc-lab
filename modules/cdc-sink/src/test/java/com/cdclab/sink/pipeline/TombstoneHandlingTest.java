package com.cdclab.sink.pipeline;

import static com.cdclab.sink.pipeline.PipelineFixture.PRODUCTS;
import static com.cdclab.sink.pipeline.PipelineFixture.event;
import static com.cdclab.sink.pipeline.PipelineFixture.tombstone;
import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

class TombstoneHandlingTest {

  private final PipelineFixture fixture = new PipelineFixture();

  @Test
  void aTombstoneAfterADeleteIsSkippedAndNeverReachesTheDlq() {
    BatchResult result =
        fixture.processor.process(List.of(event(PRODUCTS, 0, 10, "d"), tombstone(PRODUCTS, 0, 11)));

    assertThat(fixture.appendedOffsets()).containsExactly(10L);
    assertThat(result.tombstones()).containsExactly(Map.entry(PRODUCTS, 1L));
    assertThat(result.dlqRouted()).isEmpty();
    assertThat(fixture.dlqProducer.history()).isEmpty();
    assertThat(result.offsets())
        .containsExactly(Map.entry(new TopicPartition(PRODUCTS, 0), new OffsetAndMetadata(12)));
  }

  @Test
  void aBatchOfOnlyTombstonesAdvancesOffsetsWithoutAnIcebergCommit() {
    BatchResult result =
        fixture.processor.process(
            List.of(
                tombstone(PRODUCTS, 0, 1), tombstone(PRODUCTS, 1, 7), tombstone("other", 0, 3)));

    assertThat(fixture.appends).isEmpty();
    assertThat(fixture.dlqProducer.history()).isEmpty();
    assertThat(result.tombstones()).containsOnly(Map.entry(PRODUCTS, 2L), Map.entry("other", 1L));
    assertThat(result.offsets()).hasSize(3);
  }
}
