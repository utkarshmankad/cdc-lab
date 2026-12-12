package com.cdclab.sink;

import static org.assertj.core.api.Assertions.assertThat;

import com.cdclab.sink.dlq.DlqRouter;
import com.cdclab.sink.lakehouse.LakehouseBootstrapMain;
import com.cdclab.sink.lakehouse.StorageTier;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Runs the whole sink against Kafka, Schema Registry, MinIO and the Iceberg REST catalog at the
 * versions docker-compose.yml pins (plan.md M05.5): Bronze append, poison-pill isolation, tombstone
 * skipping, offset commits, graceful restart and at-least-once replay.
 */
class SinkBronzeIT {

  private static final String TOPIC = SinkConfig.TOPIC_PREFIX + "products";
  private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
  private static final TableIdentifier BRONZE = TableIdentifier.of("retail_bronze", "products_raw");
  private static final String GROUP = "cdc-sink";
  private static final Duration DEADLINE = Duration.ofSeconds(60);

  private static final HttpClient HTTP = HttpClient.newHttpClient();

  private static StorageTier storage;
  private static ConfluentKafkaContainer kafka;
  private static GenericContainer<?> registry;
  private static URI registryUri;
  private static int keyId;
  private static int envelopeId;

  @BeforeAll
  static void startStack() throws Exception {
    storage = StorageTier.start();
    String compose = StorageTier.compose();
    kafka =
        new ConfluentKafkaContainer(
            DockerImageName.parse(StorageTier.image(compose, "x-kafka"))
                .asCompatibleSubstituteFor("confluentinc/cp-kafka"));
    kafka.start();
    String broker = kafka.getContainerInfo().getConfig().getHostName();
    registry =
        new GenericContainer<>(DockerImageName.parse(StorageTier.image(compose, "schema-registry")))
            .withExtraHost(broker, StorageTier.ip(kafka))
            .withEnv("SCHEMA_REGISTRY_HOST_NAME", "localhost")
            .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
            .withEnv(
                "SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://" + broker + ":9093")
            .withEnv("SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR", "1")
            .withExposedPorts(8081)
            .waitingFor(
                Wait.forHttp("/subjects").forPort(8081).withStartupTimeout(Duration.ofMinutes(3)));
    registry.start();
    registryUri = URI.create("http://" + registry.getHost() + ":" + registry.getMappedPort(8081));
    keyId = register(TOPIC + "-key", DebeziumAvro.PRODUCT_KEY);
    envelopeId = register(TOPIC + "-value", DebeziumAvro.PRODUCT_ENVELOPE);
    try (Admin admin = admin()) {
      admin
          .createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1)))
          .all()
          .get(30, TimeUnit.SECONDS);
    }
  }

  @AfterAll
  static void stopStack() {
    HTTP.close();
    for (AutoCloseable part : new AutoCloseable[] {registry, kafka, storage}) {
      if (part != null) {
        try {
          part.close();
        } catch (Exception failure) {
          throw new IllegalStateException(failure);
        }
      }
    }
  }

  @Test
  void landsEventsInBronzeIsolatesPoisonSkipsTombstonesAndReplaysAsDuplicates() throws Exception {
    byte[] key = DebeziumAvro.wire(keyId, DebeziumAvro.key("p-1"));
    byte[] poison = "definitely not avro".getBytes(StandardCharsets.UTF_8);
    produce(key, event("c", null, DebeziumAvro.row("p-1", 100), 1_000));
    produce(key, event("u", DebeziumAvro.row("p-1", 100), DebeziumAvro.row("p-1", 120), 1_010));
    produce(key, poison);
    produce(key, event("d", DebeziumAvro.row("p-1", 120), null, 1_020));
    produce(key, null);
    produce(key, event("r", null, DebeziumAvro.row("p-2", 5), 1_030));

    SinkConfig config = config();
    Instant before = Instant.now();
    try (CdcSinkApplication sink = CdcSinkApplication.start(config, "it-1")) {
      await("offset 6 committed", () -> committed() == 6);
      String metrics = get("http://localhost:" + sink.metricsPort() + "/metrics");
      assertThat(metrics)
          .containsPattern("cdc_sink_events_processed_total\\{[^}]*op=\"c\"[^}]*} 1\\.0")
          .containsPattern(
              "cdc_sink_dlq_records_total\\{[^}]*topic=\"cdc.public.products\"[^}]*} 1\\.0")
          .containsPattern(
              "cdc_sink_tombstones_skipped_total\\{[^}]*topic=\"cdc.public.products\"[^}]*} 1\\.0")
          .contains("cdc_sink_iceberg_commit_duration_seconds_bucket")
          .contains("jvm_memory_used_bytes")
          .contains("application=\"cdc-sink\"");
      assertThat(get("http://localhost:" + sink.metricsPort() + "/health")).isEqualTo("UP\n");
    }

    Map<String, Record> first = byEventId(bronze());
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

    List<ConsumerRecord<byte[], byte[]>> dead = deadLetters(1);
    assertThat(dead).hasSize(1);
    assertThat(dead.getFirst().value()).isEqualTo(poison);
    assertThat(header(dead.getFirst(), DlqRouter.HEADER_SOURCE_TOPIC)).isEqualTo(TOPIC);
    assertThat(header(dead.getFirst(), DlqRouter.HEADER_SOURCE_OFFSET)).isEqualTo("2");
    assertThat(header(dead.getFirst(), DlqRouter.HEADER_REASON)).contains("magic byte");
    assertThat(UUID.fromString(header(dead.getFirst(), DlqRouter.HEADER_CORRELATION_ID)))
        .isNotNull();

    // Offset replay (plan.md M05, Done when): Bronze only gains duplicates of the same events.
    try (Admin admin = admin()) {
      admin
          .alterConsumerGroupOffsets(GROUP, Map.of(PARTITION, new OffsetAndMetadata(0)))
          .all()
          .get(30, TimeUnit.SECONDS);
    }
    assertThat(committed()).isZero();
    try (CdcSinkApplication sink = CdcSinkApplication.start(config, "it-2")) {
      await("offset 6 committed again", () -> committed() == 6);
      assertThat(sink.awaitTermination(Duration.ofMillis(1))).isFalse();
    }
    List<Record> replayed = bronze();
    assertThat(replayed).hasSize(8);
    assertThat(byEventId(replayed)).containsOnlyKeys(first.keySet());
    assertThat(deadLetters(2)).hasSize(2);
  }

  private static SinkConfig config() throws IOException {
    Map<String, String> env = new HashMap<>();
    env.put("KAFKA_BOOTSTRAP_SERVERS", kafka.getBootstrapServers());
    env.put("CDC_SINK_TOPICS", TOPIC);
    env.put("SCHEMA_REGISTRY_URL", registryUri.toString());
    env.put("ICEBERG_REST_URI", storage.restUri().toString());
    env.put("S3_ENDPOINT", storage.s3Endpoint().toString());
    env.put("S3_SECRET_ACCESS_KEY", StorageTier.SINK_S3_SECRET);
    env.put("CDC_SINK_DLQ_REPLICATION_FACTOR", "1");
    env.put("CDC_SINK_DLQ_MIN_INSYNC_REPLICAS", "1");
    try (java.net.ServerSocket free = new java.net.ServerSocket(0)) {
      env.put("CDC_SINK_METRICS_PORT", Integer.toString(free.getLocalPort()));
    }
    return SinkConfig.fromEnv(env);
  }

  private static byte[] event(String op, GenericRecord before, GenericRecord after, long lsn) {
    return DebeziumAvro.wire(
        envelopeId,
        DebeziumAvro.envelope(op, before, after, lsn, "r".equals(op) ? "incremental" : "false"));
  }

  private static void produce(byte[] key, byte[] value) throws Exception {
    try (KafkaProducer<byte[], byte[]> producer =
        new KafkaProducer<>(
            Map.of("bootstrap.servers", kafka.getBootstrapServers()),
            new ByteArraySerializer(),
            new ByteArraySerializer())) {
      producer.send(new ProducerRecord<>(TOPIC, key, value)).get(30, TimeUnit.SECONDS);
    }
  }

  private static int register(String subject, Schema schema)
      throws IOException, InterruptedException {
    String body =
        "{\"schema\":\"" + schema.toString().replace("\\", "\\\\").replace("\"", "\\\"") + "\"}";
    HttpResponse<String> response =
        HTTP.send(
            HttpRequest.newBuilder(registryUri.resolve("/subjects/" + subject + "/versions"))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    Matcher id = Pattern.compile("\"id\":(\\d+)").matcher(response.body());
    assertThat(id.find()).as("registry answer %s", response.body()).isTrue();
    return Integer.parseInt(id.group(1));
  }

  private static String get(String uri) throws IOException, InterruptedException {
    HttpResponse<String> response =
        HTTP.send(
            HttpRequest.newBuilder(URI.create(uri)).build(), HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).isEqualTo(200);
    return response.body();
  }

  private static Admin admin() {
    return Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
  }

  private static long committed() throws Exception {
    try (Admin admin = admin()) {
      OffsetAndMetadata offset =
          admin
              .listConsumerGroupOffsets(GROUP)
              .partitionsToOffsetAndMetadata()
              .get(30, TimeUnit.SECONDS)
              .get(PARTITION);
      return offset == null ? -1 : offset.offset();
    }
  }

  private static List<Record> bronze() throws IOException {
    Map<String, String> properties = new HashMap<>(CdcSinkApplication.catalogProperties(config()));
    try (RESTCatalog catalog = LakehouseBootstrapMain.restCatalog(properties)) {
      Table table = catalog.loadTable(BRONZE);
      List<Record> rows = new ArrayList<>();
      try (CloseableIterable<Record> scan = IcebergGenerics.read(table).build()) {
        scan.forEach(rows::add);
      }
      return rows;
    }
  }

  private static Map<String, Record> byEventId(List<Record> rows) {
    Map<String, Record> byId = new HashMap<>();
    rows.forEach(row -> byId.put((String) row.getField("event_id"), row));
    return byId;
  }

  /** Reads {@code cdc.dlq} until the expected count arrived and one more poll finds nothing. */
  private static List<ConsumerRecord<byte[], byte[]>> deadLetters(int expected) {
    List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
    try (KafkaConsumer<byte[], byte[]> consumer =
        new KafkaConsumer<>(
            Map.of("bootstrap.servers", kafka.getBootstrapServers()),
            new ByteArrayDeserializer(),
            new ByteArrayDeserializer())) {
      List<TopicPartition> partitions =
          consumer.partitionsFor(DlqRouter.DLQ_TOPIC).stream()
              .map(info -> new TopicPartition(info.topic(), info.partition()))
              .toList();
      consumer.assign(partitions);
      consumer.seekToBeginning(partitions);
      long deadline = System.nanoTime() + DEADLINE.toNanos();
      while (records.size() < expected && System.nanoTime() < deadline) {
        consumer.poll(Duration.ofSeconds(1)).forEach(records::add);
      }
      consumer.poll(Duration.ofSeconds(2)).forEach(records::add);
    }
    return records;
  }

  private static String header(ConsumerRecord<byte[], byte[]> record, String name) {
    return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
  }

  private static void await(String what, Callable<Boolean> condition) throws Exception {
    long deadline = System.nanoTime() + DEADLINE.toNanos();
    while (!condition.call()) {
      assertThat(System.nanoTime()).as("timed out waiting for: " + what).isLessThan(deadline);
      Thread.sleep(250);
    }
  }
}
