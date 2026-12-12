package com.cdclab.sink.pipeline;

import com.cdclab.sink.DebeziumAvro;
import com.cdclab.sink.bronze.BronzeWriter;
import com.cdclab.sink.bronze.CdcEnvelope;
import com.cdclab.sink.bronze.EnvelopeParser;
import com.cdclab.sink.decode.ConfluentAvroDecoder;
import com.cdclab.sink.dlq.DlqRouter;
import com.cdclab.sink.metrics.SinkMetrics;
import com.cdclab.sink.silver.InMemorySilverWriter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** A batch processor over in-memory Bronze and Silver writers and a mock DLQ producer. */
final class PipelineFixture implements BronzeWriter {

  static final String PRODUCTS = "cdc.public.products";
  static final String ORDERS = "cdc.public.orders";
  static final TableIdentifier PRODUCTS_RAW = TableIdentifier.of("retail_bronze", "products_raw");
  static final TableIdentifier ORDERS_RAW = TableIdentifier.of("retail_bronze", "orders_raw");
  static final String HEARTBEAT = "cdc.public.cdc_heartbeat";
  static final TableIdentifier HEARTBEAT_RAW =
      TableIdentifier.of("retail_bronze", "cdc_heartbeat_raw");
  static final Instant NOW = Instant.parse("2026-12-12T08:00:00Z");

  /** One committed Bronze append. */
  record Append(TableIdentifier table, List<CdcEnvelope> rows, OffsetDateTime ingestTs) {}

  final Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);
  final List<Append> appends = new ArrayList<>();
  final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  final SinkMetrics metrics = new SinkMetrics(registry);
  final MockProducer<byte[], byte[]> dlqProducer =
      new MockProducer<>(true, null, new ByteArraySerializer(), new ByteArraySerializer());
  final InMemorySilverWriter silver = new InMemorySilverWriter();
  final BatchProcessor processor =
      new BatchProcessor(
          new EnvelopeParser(new ConfluentAvroDecoder(DebeziumAvro.lookup())),
          this,
          silver,
          new DlqRouter(dlqProducer, clock),
          metrics,
          Map.of(PRODUCTS, PRODUCTS_RAW, ORDERS, ORDERS_RAW, HEARTBEAT, HEARTBEAT_RAW),
          clock);

  /** How many of the next appends fail. */
  int failures;

  @Override
  public void append(TableIdentifier table, List<CdcEnvelope> rows, OffsetDateTime ingestTs) {
    if (failures > 0) {
      failures--;
      throw new IllegalStateException("lakehouse unavailable");
    }
    appends.add(new Append(table, List.copyOf(rows), ingestTs));
  }

  List<Long> appendedOffsets() {
    return appends.stream().flatMap(a -> a.rows().stream()).map(CdcEnvelope::kafkaOffset).toList();
  }

  double counter(String name, String... tags) {
    var counter = registry.find(name).tags(tags).counter();
    return counter == null ? 0 : counter.count();
  }

  static ConsumerRecord<byte[], byte[]> event(String topic, int partition, long offset, String op) {
    return new ConsumerRecord<>(
        topic,
        partition,
        offset,
        DebeziumAvro.wire(DebeziumAvro.KEY_ID, DebeziumAvro.key("p-" + offset)),
        DebeziumAvro.wire(
            DebeziumAvro.ENVELOPE_ID,
            DebeziumAvro.envelope(
                op,
                "d".equals(op) ? DebeziumAvro.row("p-" + offset, 1) : null,
                "d".equals(op) ? null : DebeziumAvro.row("p-" + offset, 2),
                1_000 + offset,
                "r".equals(op) ? "incremental" : null)));
  }

  static ConsumerRecord<byte[], byte[]> tombstone(String topic, int partition, long offset) {
    return new ConsumerRecord<>(
        topic,
        partition,
        offset,
        DebeziumAvro.wire(DebeziumAvro.KEY_ID, DebeziumAvro.key("p-" + offset)),
        null);
  }

  static ConsumerRecord<byte[], byte[]> poison(String topic, int partition, long offset) {
    return new ConsumerRecord<>(
        topic, partition, offset, null, "garbage".getBytes(StandardCharsets.UTF_8));
  }
}
