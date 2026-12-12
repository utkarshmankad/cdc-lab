package com.cdclab.sink;

import static org.assertj.core.api.Assertions.assertThat;

import com.cdclab.sink.dlq.DlqRouter;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.avro.generic.GenericRecord;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.Record;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Runs the whole sink against Kafka, Schema Registry, MinIO and the Iceberg REST catalog at the
 * versions docker-compose.yml pins (plan.md M05.5): Bronze append, poison-pill isolation, tombstone
 * skipping, offset commits, graceful restart and at-least-once replay.
 */
class SinkBronzeIT {

  private static final String TOPIC = SinkConfig.TOPIC_PREFIX + "products";
  private static final List<String> TOPICS = List.of(TOPIC);
  private static final TableIdentifier BRONZE = TableIdentifier.of("retail_bronze", "products_raw");

  private static SinkStack stack;
  private static int keyId;
  private static int envelopeId;

  @BeforeAll
  static void startStack() throws Exception {
    stack = SinkStack.start(TOPICS);
    keyId = stack.register(TOPIC + "-key", DebeziumAvro.PRODUCT_KEY);
    envelopeId = stack.register(TOPIC + "-value", DebeziumAvro.PRODUCT_ENVELOPE);
  }

  @AfterAll
  static void stopStack() {
    if (stack != null) {
      stack.close();
    }
  }

  @Test
  void landsEventsInBronzeIsolatesPoisonSkipsTombstonesAndReplaysAsDuplicates() throws Exception {
    byte[] key = DebeziumAvro.wire(keyId, DebeziumAvro.key("p-1"));
    byte[] poison = "definitely not avro".getBytes(StandardCharsets.UTF_8);
    stack.produce(TOPIC, key, event("c", null, DebeziumAvro.row("p-1", 100), 1_000));
    stack.produce(
        TOPIC, key, event("u", DebeziumAvro.row("p-1", 100), DebeziumAvro.row("p-1", 120), 1_010));
    stack.produce(TOPIC, key, poison);
    stack.produce(TOPIC, key, event("d", DebeziumAvro.row("p-1", 120), null, 1_020));
    stack.produce(TOPIC, key, null);
    stack.produce(TOPIC, key, event("r", null, DebeziumAvro.row("p-2", 5), 1_030));

    SinkConfig config = stack.config(TOPICS);
    Instant before = Instant.now();
    try (CdcSinkApplication sink = CdcSinkApplication.start(config, "it-1")) {
      SinkStack.await("offset 6 committed", () -> stack.committed(TOPIC) == 6);
      String metrics = stack.get("http://localhost:" + sink.metricsPort() + "/metrics");
      assertThat(metrics)
          .containsPattern("cdc_sink_events_processed_total\\{[^}]*op=\"c\"[^}]*} 1\\.0")
          .containsPattern(
              "cdc_sink_dlq_records_total\\{[^}]*topic=\"cdc.public.products\"[^}]*} 1\\.0")
          .containsPattern(
              "cdc_sink_tombstones_skipped_total\\{[^}]*topic=\"cdc.public.products\"[^}]*} 1\\.0")
          .contains("cdc_sink_iceberg_commit_duration_seconds_bucket")
          .contains("jvm_memory_used_bytes")
          .contains("application=\"cdc-sink\"");
      assertThat(stack.get("http://localhost:" + sink.metricsPort() + "/health")).isEqualTo("UP\n");
    }

    Map<String, Record> first = byEventId(stack.rows(BRONZE));
    assertThat(first)
        .containsOnlyKeys(TOPIC + ":0:0", TOPIC + ":0:1", TOPIC + ":0:3", TOPIC + ":0:5");
    Record update = first.get(TOPIC + ":0:1");
    assertThat(update.getField("record_key")).isEqualTo("p-1");
    assertThat(update.getField("source_op")).isEqualTo("u");
    assertThat(update.getField("source_lsn")).isEqualTo(1_010L);
    assertThat(update.getField("source_tx_id")).isEqualTo(754L);
    assertThat(update.getField("source_ts_ms")).isEqualTo(1_797_000_000_000L);
    assertThat(update.getField("is_snapshot")).isEqualTo(false);
    assertThat(update.getField("kafka_topic")).isEqualTo(TOPIC);
    assertThat(update.getField("kafka_partition")).isEqualTo(0);
    assertThat(update.getField("kafka_offset")).isEqualTo(1L);
    assertThat((String) update.getField("before_json")).contains("\"price_cents\":100");
    assertThat((String) update.getField("after_json")).contains("\"price_cents\":120");
    assertThat(((java.time.OffsetDateTime) update.getField("ingest_ts")).toInstant())
        .isBetween(before, Instant.now());
    Record delete = first.get(TOPIC + ":0:3");
    assertThat(delete.getField("after_json")).isNull();
    assertThat(delete.getField("before_json")).isNotNull();
    assertThat(first.get(TOPIC + ":0:5").getField("is_snapshot")).isEqualTo(true);

    List<ConsumerRecord<byte[], byte[]>> dead = stack.read(DlqRouter.DLQ_TOPIC, 1);
    assertThat(dead).hasSize(1);
    assertThat(dead.getFirst().value()).isEqualTo(poison);
    assertThat(header(dead.getFirst(), DlqRouter.HEADER_SOURCE_TOPIC)).isEqualTo(TOPIC);
    assertThat(header(dead.getFirst(), DlqRouter.HEADER_SOURCE_OFFSET)).isEqualTo("2");
    assertThat(header(dead.getFirst(), DlqRouter.HEADER_REASON)).contains("magic byte");
    assertThat(UUID.fromString(header(dead.getFirst(), DlqRouter.HEADER_CORRELATION_ID)))
        .isNotNull();

    // Offset replay (plan.md M05, Done when): Bronze only gains duplicates of the same events.
    stack.rewind(TOPICS);
    assertThat(stack.committed(TOPIC)).isZero();
    try (CdcSinkApplication sink = CdcSinkApplication.start(config, "it-2")) {
      SinkStack.await("offset 6 committed again", () -> stack.committed(TOPIC) == 6);
      assertThat(sink.awaitTermination(Duration.ofMillis(1))).isFalse();
    }
    List<Record> replayed = stack.rows(BRONZE);
    assertThat(replayed).hasSize(8);
    assertThat(byEventId(replayed)).containsOnlyKeys(first.keySet());
    assertThat(stack.read(DlqRouter.DLQ_TOPIC, 2)).hasSize(2);
  }

  private static byte[] event(String op, GenericRecord before, GenericRecord after, long lsn) {
    return DebeziumAvro.wire(
        envelopeId,
        DebeziumAvro.envelope(op, before, after, lsn, "r".equals(op) ? "incremental" : "false"));
  }

  private static Map<String, Record> byEventId(List<Record> rows) {
    Map<String, Record> byId = new HashMap<>();
    rows.forEach(row -> byId.put((String) row.getField("event_id"), row));
    return byId;
  }

  private static String header(ConsumerRecord<byte[], byte[]> record, String name) {
    return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
  }
}
