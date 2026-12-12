package com.cdclab.sink;

import static org.assertj.core.api.Assertions.assertThat;

import com.cdclab.sink.lakehouse.LakehouseBootstrapMain;
import com.cdclab.sink.lakehouse.StorageTier;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.avro.Schema;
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
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Kafka, Schema Registry and the storage tier at the versions docker-compose.yml pins, with the
 * helpers the sink's integration tests share. Topics have one partition.
 */
final class SinkStack implements AutoCloseable {

  static final String GROUP = "cdc-sink";
  private static final Duration DEADLINE = Duration.ofSeconds(60);

  private final HttpClient http = HttpClient.newHttpClient();
  private StorageTier storage;
  private ConfluentKafkaContainer kafka;
  private GenericContainer<?> registry;
  private URI registryUri;

  static SinkStack start(List<String> topics) throws Exception {
    SinkStack stack = new SinkStack();
    try {
      stack.startContainers(topics);
      return stack;
    } catch (Exception failure) {
      stack.close();
      throw failure;
    }
  }

  private void startContainers(List<String> topics) throws Exception {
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
    try (Admin admin = admin()) {
      admin
          .createTopics(topics.stream().map(topic -> new NewTopic(topic, 1, (short) 1)).toList())
          .all()
          .get(30, TimeUnit.SECONDS);
    }
  }

  @Override
  public void close() {
    http.close();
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

  StorageTier storage() {
    return storage;
  }

  SinkConfig config(List<String> topics) throws IOException {
    return config(topics, Map.of());
  }

  SinkConfig config(List<String> topics, Map<String, String> settings) throws IOException {
    Map<String, String> env = new HashMap<>(settings);
    env.put("KAFKA_BOOTSTRAP_SERVERS", kafka.getBootstrapServers());
    env.put("CDC_SINK_TOPICS", String.join(",", topics));
    env.put("SCHEMA_REGISTRY_URL", registryUri.toString());
    env.put("ICEBERG_REST_URI", storage.restUri().toString());
    env.put("S3_ENDPOINT", storage.s3Endpoint().toString());
    env.put("S3_SECRET_ACCESS_KEY", StorageTier.SINK_S3_SECRET);
    env.put("CDC_SINK_DLQ_REPLICATION_FACTOR", "1");
    env.put("CDC_SINK_DLQ_MIN_INSYNC_REPLICAS", "1");
    try (ServerSocket free = new ServerSocket(0)) {
      env.put("CDC_SINK_METRICS_PORT", Integer.toString(free.getLocalPort()));
    }
    return SinkConfig.fromEnv(env);
  }

  int register(String subject, Schema schema) throws IOException, InterruptedException {
    String body =
        "{\"schema\":\"" + schema.toString().replace("\\", "\\\\").replace("\"", "\\\"") + "\"}";
    HttpResponse<String> response =
        http.send(
            HttpRequest.newBuilder(registryUri.resolve("/subjects/" + subject + "/versions"))
                .header("Content-Type", "application/vnd.schemaregistry.v1+json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build(),
            HttpResponse.BodyHandlers.ofString());
    Matcher id = Pattern.compile("\"id\":(\\d+)").matcher(response.body());
    assertThat(id.find()).as("registry answer %s", response.body()).isTrue();
    return Integer.parseInt(id.group(1));
  }

  void produce(String topic, byte[] key, byte[] value) throws Exception {
    try (KafkaProducer<byte[], byte[]> producer =
        new KafkaProducer<>(
            Map.of("bootstrap.servers", kafka.getBootstrapServers()),
            new ByteArraySerializer(),
            new ByteArraySerializer())) {
      producer.send(new ProducerRecord<>(topic, key, value)).get(30, TimeUnit.SECONDS);
    }
  }

  /** The sink's committed offset of a topic, or -1. */
  long committed(String topic) throws Exception {
    try (Admin admin = admin()) {
      OffsetAndMetadata offset =
          admin
              .listConsumerGroupOffsets(GROUP)
              .partitionsToOffsetAndMetadata()
              .get(30, TimeUnit.SECONDS)
              .get(new TopicPartition(topic, 0));
      return offset == null ? -1 : offset.offset();
    }
  }

  /** Moves the stopped sink back to the first record of every topic. */
  void rewind(List<String> topics) throws Exception {
    Map<TopicPartition, OffsetAndMetadata> first = new HashMap<>();
    topics.forEach(topic -> first.put(new TopicPartition(topic, 0), new OffsetAndMetadata(0)));
    try (Admin admin = admin()) {
      admin.alterConsumerGroupOffsets(GROUP, first).all().get(30, TimeUnit.SECONDS);
    }
  }

  /** Reads records of a topic until the expected count arrived and one more poll finds nothing. */
  List<ConsumerRecord<byte[], byte[]>> read(String topic, int expected) {
    List<ConsumerRecord<byte[], byte[]>> records = new ArrayList<>();
    try (KafkaConsumer<byte[], byte[]> consumer =
        new KafkaConsumer<>(
            Map.of("bootstrap.servers", kafka.getBootstrapServers()),
            new ByteArrayDeserializer(),
            new ByteArrayDeserializer())) {
      List<TopicPartition> partitions =
          consumer.partitionsFor(topic).stream()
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

  List<Record> rows(TableIdentifier table) throws IOException {
    try (RESTCatalog catalog = catalog();
        CloseableIterable<Record> scan = IcebergGenerics.read(catalog.loadTable(table)).build()) {
      List<Record> rows = new ArrayList<>();
      scan.forEach(rows::add);
      return rows;
    }
  }

  RESTCatalog catalog() throws IOException {
    return LakehouseBootstrapMain.restCatalog(
        CdcSinkApplication.catalogProperties(config(List.of(SinkConfig.TOPIC_PREFIX + "orders"))));
  }

  String get(String uri) throws IOException, InterruptedException {
    HttpResponse<String> response =
        http.send(
            HttpRequest.newBuilder(URI.create(uri)).build(), HttpResponse.BodyHandlers.ofString());
    assertThat(response.statusCode()).isEqualTo(200);
    return response.body();
  }

  static void await(String what, Callable<Boolean> condition) throws Exception {
    long deadline = System.nanoTime() + DEADLINE.toNanos();
    while (!condition.call()) {
      assertThat(System.nanoTime()).as("timed out waiting for: " + what).isLessThan(deadline);
      Thread.sleep(250);
    }
  }

  private Admin admin() {
    return Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
  }
}
