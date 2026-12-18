package com.cdclab.sink;

import com.cdclab.observability.KafkaClientSecurity;
import com.cdclab.sink.lakehouse.LakehouseTables;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.iceberg.catalog.TableIdentifier;

/**
 * Sink configuration from the environment. Defaults address the Compose network; only the object
 * store secret has no default.
 *
 * @param bootstrapServers Kafka bootstrap servers ({@code KAFKA_BOOTSTRAP_SERVERS})
 * @param groupId consumer group ({@code CDC_SINK_GROUP_ID}, default {@code cdc-sink})
 * @param topics explicit topic list ({@code CDC_SINK_TOPICS}, comma-separated)
 * @param schemaRegistry Schema Registry base URI ({@code SCHEMA_REGISTRY_URL})
 * @param icebergRestUri Iceberg REST catalog URI ({@code ICEBERG_REST_URI})
 * @param s3Endpoint object store endpoint ({@code S3_ENDPOINT})
 * @param s3AccessKeyId object store account ({@code S3_ACCESS_KEY_ID}, default {@code cdc_sink_rw})
 * @param s3SecretAccessKey object store secret ({@code S3_SECRET_ACCESS_KEY}, required)
 * @param s3Region signing region ({@code S3_REGION})
 * @param metricsPort HTTP port of {@code /metrics} and {@code /health} ({@code
 *     CDC_SINK_METRICS_PORT})
 * @param maxPollRecords micro-batch size limit ({@code CDC_SINK_MAX_POLL_RECORDS})
 * @param flushInterval micro-batch flush interval ({@code CDC_SINK_FLUSH_INTERVAL_MS})
 * @param dlqReplicationFactor replication factor if {@code cdc.dlq} must be created ({@code
 *     CDC_SINK_DLQ_REPLICATION_FACTOR}, default 3)
 * @param dlqMinInsyncReplicas {@code min.insync.replicas} of a created {@code cdc.dlq} ({@code
 *     CDC_SINK_DLQ_MIN_INSYNC_REPLICAS}, default 2)
 * @param silverIndexMaxKeys most rows per Silver table whose location is kept in memory ({@code
 *     CDC_SINK_SILVER_INDEX_MAX_KEYS})
 * @param compactionMinFiles new data and delete files after which a table is compacted ({@code
 *     CDC_SINK_COMPACTION_MIN_FILES})
 * @param snapshotMaxAge age at which Iceberg snapshots are dropped ({@code
 *     CDC_SINK_SNAPSHOT_MAX_AGE_MS})
 * @param kafkaSecurity client properties of the SCRAM account ({@code KAFKA_SASL_USERNAME}, {@code
 *     KAFKA_SASL_PASSWORD}); empty without one
 */
public record SinkConfig(
    String bootstrapServers,
    String groupId,
    List<String> topics,
    URI schemaRegistry,
    URI icebergRestUri,
    URI s3Endpoint,
    String s3AccessKeyId,
    String s3SecretAccessKey,
    String s3Region,
    int metricsPort,
    int maxPollRecords,
    Duration flushInterval,
    int dlqReplicationFactor,
    int dlqMinInsyncReplicas,
    int silverIndexMaxKeys,
    int compactionMinFiles,
    Duration snapshotMaxAge,
    Map<String, String> kafkaSecurity) {

  /** Topic prefix of Debezium change topics ({@code topic.prefix=cdc}, schema {@code public}). */
  public static final String TOPIC_PREFIX = "cdc.public.";

  /** Validates the configuration. */
  public SinkConfig {
    requireText(bootstrapServers, "KAFKA_BOOTSTRAP_SERVERS");
    requireText(groupId, "CDC_SINK_GROUP_ID");
    topics = List.copyOf(Objects.requireNonNull(topics, "topics"));
    if (topics.isEmpty()) {
      throw new IllegalArgumentException("CDC_SINK_TOPICS must name at least one topic");
    }
    topics.forEach(SinkConfig::bronzeTable);
    Objects.requireNonNull(schemaRegistry, "schemaRegistry");
    Objects.requireNonNull(icebergRestUri, "icebergRestUri");
    Objects.requireNonNull(s3Endpoint, "s3Endpoint");
    requireText(s3AccessKeyId, "S3_ACCESS_KEY_ID");
    requireText(s3SecretAccessKey, "S3_SECRET_ACCESS_KEY");
    requireText(s3Region, "S3_REGION");
    if (metricsPort < 1 || metricsPort > 65535) {
      throw new IllegalArgumentException("CDC_SINK_METRICS_PORT must be 1-65535");
    }
    if (maxPollRecords < 1) {
      throw new IllegalArgumentException("CDC_SINK_MAX_POLL_RECORDS must be positive");
    }
    if (flushInterval.isNegative() || flushInterval.isZero()) {
      throw new IllegalArgumentException("CDC_SINK_FLUSH_INTERVAL_MS must be positive");
    }
    if (dlqReplicationFactor < 1 || dlqReplicationFactor > Short.MAX_VALUE) {
      throw new IllegalArgumentException("CDC_SINK_DLQ_REPLICATION_FACTOR must be positive");
    }
    if (dlqMinInsyncReplicas < 1 || dlqMinInsyncReplicas > dlqReplicationFactor) {
      throw new IllegalArgumentException(
          "CDC_SINK_DLQ_MIN_INSYNC_REPLICAS must be between 1 and the replication factor");
    }
    if (silverIndexMaxKeys < 1) {
      throw new IllegalArgumentException("CDC_SINK_SILVER_INDEX_MAX_KEYS must be positive");
    }
    if (compactionMinFiles < 2) {
      throw new IllegalArgumentException("CDC_SINK_COMPACTION_MIN_FILES must be at least 2");
    }
    if (snapshotMaxAge.isNegative() || snapshotMaxAge.isZero()) {
      throw new IllegalArgumentException("CDC_SINK_SNAPSHOT_MAX_AGE_MS must be positive");
    }
    kafkaSecurity = Map.copyOf(kafkaSecurity);
  }

  /**
   * Reads the configuration.
   *
   * @param env environment variables
   * @return the validated configuration
   * @throws IllegalArgumentException if a value is missing or invalid
   */
  public static SinkConfig fromEnv(Map<String, String> env) {
    String topics =
        env.getOrDefault(
            "CDC_SINK_TOPICS",
            String.join(
                ",", LakehouseTables.SOURCE_TABLES.stream().map(t -> TOPIC_PREFIX + t).toList()));
    return new SinkConfig(
        env.getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092"),
        env.getOrDefault("CDC_SINK_GROUP_ID", "cdc-sink"),
        Arrays.stream(topics.split(",")).map(String::trim).filter(t -> !t.isEmpty()).toList(),
        httpUri(
            env.getOrDefault("SCHEMA_REGISTRY_URL", "http://schema-registry:8081"),
            "SCHEMA_REGISTRY_URL"),
        httpUri(
            env.getOrDefault("ICEBERG_REST_URI", "http://iceberg-rest:8181"), "ICEBERG_REST_URI"),
        httpUri(env.getOrDefault("S3_ENDPOINT", "http://minio:9000"), "S3_ENDPOINT"),
        env.getOrDefault("S3_ACCESS_KEY_ID", "cdc_sink_rw"),
        env.get("S3_SECRET_ACCESS_KEY"),
        env.getOrDefault("S3_REGION", "us-east-1"),
        integer(env, "CDC_SINK_METRICS_PORT", 8080),
        integer(env, "CDC_SINK_MAX_POLL_RECORDS", 500),
        Duration.ofMillis(integer(env, "CDC_SINK_FLUSH_INTERVAL_MS", 1000)),
        integer(env, "CDC_SINK_DLQ_REPLICATION_FACTOR", 3),
        integer(env, "CDC_SINK_DLQ_MIN_INSYNC_REPLICAS", 2),
        integer(env, "CDC_SINK_SILVER_INDEX_MAX_KEYS", 100_000),
        integer(env, "CDC_SINK_COMPACTION_MIN_FILES", 100),
        Duration.ofMillis(integer(env, "CDC_SINK_SNAPSHOT_MAX_AGE_MS", 300_000)),
        KafkaClientSecurity.clientProperties(
            env.get("KAFKA_SASL_USERNAME"), env.get("KAFKA_SASL_PASSWORD")));
  }

  /**
   * The Bronze table of every configured topic, in topic order.
   *
   * @return topic to table
   */
  public Map<String, TableIdentifier> topicTables() {
    Map<String, TableIdentifier> tables = new LinkedHashMap<>();
    topics.forEach(topic -> tables.put(topic, bronzeTable(topic)));
    return tables;
  }

  /**
   * Maps a Debezium topic to its Bronze table ({@code cdc.public.products} to {@code
   * retail_bronze.products_raw}).
   *
   * @param topic the topic
   * @return the table
   * @throws IllegalArgumentException if the topic is not a captured source table
   */
  public static TableIdentifier bronzeTable(String topic) {
    if (topic == null || !topic.startsWith(TOPIC_PREFIX)) {
      throw new IllegalArgumentException("not a Debezium change topic: " + topic);
    }
    String table = topic.substring(TOPIC_PREFIX.length());
    if (!LakehouseTables.SOURCE_TABLES.contains(table)) {
      throw new IllegalArgumentException("not a captured source table: " + topic);
    }
    return TableIdentifier.of(LakehouseTables.BRONZE, table + "_raw");
  }

  /** Never prints the object store secret or the Kafka password. */
  @Override
  public String toString() {
    return "SinkConfig[bootstrapServers="
        + bootstrapServers
        + ", groupId="
        + groupId
        + ", topics="
        + topics
        + ", schemaRegistry="
        + schemaRegistry
        + ", icebergRestUri="
        + icebergRestUri
        + ", s3Endpoint="
        + s3Endpoint
        + ", s3AccessKeyId="
        + s3AccessKeyId
        + ", s3SecretAccessKey=[REDACTED], s3Region="
        + s3Region
        + ", metricsPort="
        + metricsPort
        + ", maxPollRecords="
        + maxPollRecords
        + ", flushInterval="
        + flushInterval
        + ", dlqReplicationFactor="
        + dlqReplicationFactor
        + ", dlqMinInsyncReplicas="
        + dlqMinInsyncReplicas
        + ", silverIndexMaxKeys="
        + silverIndexMaxKeys
        + ", compactionMinFiles="
        + compactionMinFiles
        + ", snapshotMaxAge="
        + snapshotMaxAge
        + ", kafkaSecurity="
        + (kafkaSecurity.isEmpty() ? "none" : "[REDACTED]")
        + "]";
  }

  private static void requireText(String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " must be set");
    }
  }

  private static int integer(Map<String, String> env, String name, int fallback) {
    String value = env.get(name);
    if (value == null) {
      return fallback;
    }
    try {
      return Integer.parseInt(value.trim());
    } catch (NumberFormatException invalid) {
      throw new IllegalArgumentException(name + " must be an integer", invalid);
    }
  }

  private static URI httpUri(String value, String name) {
    try {
      URI uri = new URI(value);
      if (!"http".equals(uri.getScheme()) && !"https".equals(uri.getScheme())
          || uri.getHost() == null) {
        throw new IllegalArgumentException(name + " must be an http(s) URL with a host");
      }
      return uri;
    } catch (URISyntaxException invalid) {
      throw new IllegalArgumentException(name + " is not a valid URI", invalid);
    }
  }
}
