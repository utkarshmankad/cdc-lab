package com.cdclab.sink.metrics;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cdclab.sink.DebeziumAvro;
import com.cdclab.sink.SinkConfig;
import com.cdclab.sink.bronze.EnvelopeParser;
import com.cdclab.sink.decode.ConfluentAvroDecoder;
import com.cdclab.sink.dlq.DlqRouter;
import com.cdclab.sink.pipeline.BatchProcessor;
import com.cdclab.sink.silver.InMemorySilverWriter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

class HeartbeatStalenessGaugeTest {

  private static final String HEARTBEAT = "cdc.public.cdc_heartbeat";
  private static final String NAME = "cdc.sink.heartbeat.last.source.ts";

  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private final HeartbeatStalenessGauge gauge = new HeartbeatStalenessGauge(registry);

  @Test
  void isAbsentUntilTheFirstHeartbeatSoItNeverLooksDecadesStale() {
    assertThat(registry.find(NAME).gauge()).isNull();
    gauge.committed(Instant.ofEpochMilli(1_797_000_000_250L));
    assertThat(value()).isEqualTo(1_797_000_000.25);
  }

  @Test
  void neverMovesBackwards() {
    gauge.committed(Instant.ofEpochSecond(200));
    gauge.committed(Instant.ofEpochSecond(100));
    assertThat(value()).isEqualTo(200);
    gauge.committed(Instant.ofEpochSecond(300));
    assertThat(value()).isEqualTo(300);
  }

  @Test
  void movesOnlyAfterTheSilverCommitOfTheHeartbeat() {
    InMemorySilverWriter silver = new InMemorySilverWriter();
    BatchProcessor processor = processor(silver);
    List<ConsumerRecord<byte[], byte[]>> batch = List.of(event(HEARTBEAT, 1_000));
    silver.failures = 1;

    assertThatThrownBy(() -> processor.process(batch)).hasMessage("silver unavailable");
    assertThat(registry.find(NAME).gauge()).isNull();

    processor.process(batch);
    assertThat(value()).isEqualTo(1_797_000_000);
  }

  @Test
  void ignoresOtherTables() {
    processor(new InMemorySilverWriter()).process(List.of(event("cdc.public.products", 1_000)));
    assertThat(registry.find(NAME).gauge()).isNull();
  }

  @Test
  void requiresARegistry() {
    assertThatThrownBy(() -> new HeartbeatStalenessGauge(null))
        .isInstanceOf(NullPointerException.class);
  }

  private BatchProcessor processor(InMemorySilverWriter silver) {
    Map<String, TableIdentifier> tables =
        Map.of(
            HEARTBEAT,
            SinkConfig.bronzeTable(HEARTBEAT),
            "cdc.public.products",
            SinkConfig.bronzeTable("cdc.public.products"));
    return new BatchProcessor(
        new EnvelopeParser(new ConfluentAvroDecoder(DebeziumAvro.lookup())),
        (table, rows, ingestTs) -> {},
        silver,
        new DlqRouter(
            new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer()),
            Clock.systemUTC()),
        new SinkMetrics(registry),
        tables,
        Clock.systemUTC());
  }

  private static ConsumerRecord<byte[], byte[]> event(String topic, long lsn) {
    return new ConsumerRecord<>(
        topic,
        0,
        lsn,
        DebeziumAvro.wire(DebeziumAvro.KEY_ID, DebeziumAvro.key("1")),
        DebeziumAvro.wire(
            DebeziumAvro.ENVELOPE_ID,
            DebeziumAvro.envelope("u", null, DebeziumAvro.row("1", 1), lsn, "false")));
  }

  private double value() {
    return registry.get(NAME).gauge().value();
  }
}
