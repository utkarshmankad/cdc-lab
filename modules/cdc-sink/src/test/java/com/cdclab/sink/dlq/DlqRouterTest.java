package com.cdclab.sink.dlq;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cdclab.observability.CorrelationId;
import com.cdclab.sink.DebeziumAvro;
import com.cdclab.sink.bronze.CdcEnvelope;
import com.cdclab.sink.bronze.EnvelopeParser;
import com.cdclab.sink.decode.ConfluentAvroDecoder;
import com.cdclab.sink.decode.TransientSinkException;
import com.cdclab.sink.metrics.SinkMetrics;
import com.cdclab.sink.pipeline.BatchProcessor;
import com.cdclab.sink.pipeline.BatchResult;
import com.cdclab.sink.silver.InMemorySilverWriter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;

class DlqRouterTest {

  private static final String TOPIC = "cdc.public.products";
  private static final TableIdentifier TABLE = TableIdentifier.of("retail_bronze", "products_raw");
  private static final Clock CLOCK =
      Clock.fixed(Instant.parse("2026-12-12T08:00:00Z"), ZoneOffset.UTC);

  private final MockProducer<byte[], byte[]> producer = producer(true);
  private final DlqRouter router = new DlqRouter(producer, CLOCK);

  @Test
  void corruptAvroIsIsolatedWhileItsNeighboursSucceedAndTheOffsetAdvances() {
    List<CdcEnvelope> appended = new ArrayList<>();
    BatchProcessor processor =
        new BatchProcessor(
            new EnvelopeParser(new ConfluentAvroDecoder(DebeziumAvro.lookup())),
            (table, rows, ingestTs) -> appended.addAll(rows),
            new InMemorySilverWriter(),
            router,
            new SinkMetrics(new SimpleMeterRegistry()),
            Map.of(TOPIC, TABLE),
            CLOCK);

    BatchResult result =
        processor.process(
            List.of(
                valid(5),
                record(6, bytes("k"), bytes("not avro"), Map.of()),
                record(7, null, bytes("no key"), Map.of()),
                valid(8)));

    assertThat(appended).extracting(CdcEnvelope::kafkaOffset).containsExactly(5L, 8L);
    assertThat(result.offsets())
        .containsExactly(Map.entry(new TopicPartition(TOPIC, 2), new OffsetAndMetadata(9)));
    assertThat(result.dlqRouted()).containsExactly(Map.entry(TOPIC, 2L));
    assertThat(producer.history()).hasSize(2);
    assertThat(header(producer.history().get(0), DlqRouter.HEADER_SOURCE_OFFSET)).isEqualTo("6");
    assertThat(header(producer.history().get(1), DlqRouter.HEADER_REASON))
        .isEqualTo("record has no key");
  }

  @Test
  void writesThePayloadAndSanitizedMetadata() {
    CorrelationId correlationId = CorrelationId.create();
    router.route(
        record(
            41,
            bytes("key"),
            bytes("value"),
            Map.of("authorization", "Authorization: Bearer abc.def.ghi")),
        "PoisonPill",
        "bad datum password=hunter2",
        correlationId);

    assertThat(router.flush()).isEqualTo(1);
    ProducerRecord<byte[], byte[]> sent = producer.history().getFirst();
    assertThat(sent.topic()).isEqualTo("cdc.dlq");
    assertThat(sent.key()).isEqualTo(bytes("key"));
    assertThat(sent.value()).isEqualTo(bytes("value"));
    assertThat(header(sent, DlqRouter.HEADER_SOURCE_TOPIC)).isEqualTo(TOPIC);
    assertThat(header(sent, DlqRouter.HEADER_SOURCE_PARTITION)).isEqualTo("2");
    assertThat(header(sent, DlqRouter.HEADER_SOURCE_OFFSET)).isEqualTo("41");
    assertThat(header(sent, DlqRouter.HEADER_ERROR_CLASS)).isEqualTo("PoisonPill");
    assertThat(header(sent, DlqRouter.HEADER_REASON))
        .startsWith("bad datum")
        .doesNotContain("hunter2");
    assertThat(header(sent, DlqRouter.HEADER_CORRELATION_ID))
        .isEqualTo(correlationId.value().toString());
    assertThat(header(sent, DlqRouter.HEADER_FAILED_AT)).isEqualTo("2026-12-12T08:00:00Z");
    assertThat(header(sent, DlqRouter.HEADER_TRUNCATED)).isEqualTo("false");
    assertThat(header(sent, DlqRouter.ORIGINAL_HEADER_PREFIX + "authorization"))
        .doesNotContain("abc.def.ghi");
  }

  @Test
  void boundsPayloadTextAndHeaderCount() {
    ConsumerRecord<byte[], byte[]> record =
        record(1, new byte[DlqRouter.MAX_PAYLOAD_BYTES + 1], new byte[200_000], Map.of());
    for (int i = 0; i < 100; i++) {
      record.headers().add("h" + i, i == 0 ? null : bytes("x ".repeat(2_000)));
    }
    router.route(record, "PoisonPill", "r ".repeat(5_000), CorrelationId.create());

    ProducerRecord<byte[], byte[]> sent = producer.history().getFirst();
    assertThat(sent.key()).hasSize(DlqRouter.MAX_PAYLOAD_BYTES);
    assertThat(sent.value()).hasSize(DlqRouter.MAX_PAYLOAD_BYTES);
    assertThat(header(sent, DlqRouter.HEADER_TRUNCATED)).isEqualTo("true");
    assertThat(header(sent, DlqRouter.HEADER_REASON)).hasSize(DlqRouter.MAX_TEXT_CHARS);
    assertThat(header(sent, DlqRouter.ORIGINAL_HEADER_PREFIX + "h0")).isEmpty();
    assertThat(sent.headers().toArray()).hasSize(8 + DlqRouter.MAX_FORWARDED_HEADERS);
  }

  @Test
  void aFailedSendIsTransientAndLeavesNothingQueued() {
    MockProducer<byte[], byte[]> failing = producer(false);
    DlqRouter failingRouter = new DlqRouter(failing, CLOCK);
    failingRouter.route(
        record(1, null, bytes("v"), Map.of()), "PoisonPill", "reason", CorrelationId.create());
    failing.errorNext(new IllegalStateException("broker gone"));

    assertThatThrownBy(failingRouter::flush)
        .isInstanceOf(TransientSinkException.class)
        .hasMessage("DLQ write failed");
    assertThat(failingRouter.flush()).isZero();
  }

  @Test
  void discardForgetsQueuedSendsAndInterruptionIsReported() {
    router.route(
        record(1, null, bytes("v"), Map.of()), "PoisonPill", "reason", CorrelationId.create());
    router.discard();
    assertThat(router.flush()).isZero();

    router.route(
        record(2, null, bytes("v"), Map.of()), "PoisonPill", "reason", CorrelationId.create());
    Thread.currentThread().interrupt();
    try {
      assertThatThrownBy(router::flush)
          .isInstanceOf(TransientSinkException.class)
          .hasMessageContaining("interrupted");
    } finally {
      assertThat(Thread.interrupted()).isTrue();
    }
  }

  private static MockProducer<byte[], byte[]> producer(boolean autoComplete) {
    return new MockProducer<>(
        autoComplete, null, new ByteArraySerializer(), new ByteArraySerializer()) {
      @Override
      public synchronized void flush() {
        // Leaves incomplete sends to the test (errorNext) instead of completing them.
      }
    };
  }

  private static ConsumerRecord<byte[], byte[]> valid(long offset) {
    return record(
        offset,
        DebeziumAvro.wire(DebeziumAvro.KEY_ID, DebeziumAvro.key("p-1")),
        DebeziumAvro.wire(
            DebeziumAvro.ENVELOPE_ID,
            DebeziumAvro.envelope("c", null, DebeziumAvro.row("p-1", 100), offset, null)),
        Map.of());
  }

  private static ConsumerRecord<byte[], byte[]> record(
      long offset, byte[] key, byte[] value, Map<String, String> headers) {
    ConsumerRecord<byte[], byte[]> record = new ConsumerRecord<>(TOPIC, 2, offset, key, value);
    headers.forEach((name, text) -> record.headers().add(name, bytes(text)));
    return record;
  }

  private static String header(ProducerRecord<byte[], byte[]> sent, String name) {
    return new String(sent.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
  }

  private static byte[] bytes(String text) {
    return text.getBytes(StandardCharsets.UTF_8);
  }
}
