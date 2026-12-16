package com.cdclab.sink;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cdclab.sink.lakehouse.LakehouseTables;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class SinkConfigTest {

  private static final Map<String, String> SECRET_ONLY =
      Map.of("S3_SECRET_ACCESS_KEY", "unit-test-secret");

  @Test
  void defaultsAddressTheComposeNetworkAndTheFiveCapturedTopics() {
    SinkConfig config = SinkConfig.fromEnv(SECRET_ONLY);

    assertThat(config.bootstrapServers()).isEqualTo("kafka-1:9092,kafka-2:9092,kafka-3:9092");
    assertThat(config.groupId()).isEqualTo("cdc-sink");
    assertThat(config.topics())
        .hasSize(LakehouseTables.SOURCE_TABLES.size())
        .contains("cdc.public.products", "cdc.public.cdc_heartbeat")
        .doesNotContain("cdc.dlq");
    assertThat(config.topicTables())
        .containsEntry(
            "cdc.public.order_items", TableIdentifier.of("retail_bronze", "order_items_raw"));
    assertThat(config.maxPollRecords()).isEqualTo(500);
    assertThat(config.flushInterval()).isEqualTo(Duration.ofSeconds(1));
    assertThat(config.dlqReplicationFactor()).isEqualTo(3);
    assertThat(config.dlqMinInsyncReplicas()).isEqualTo(2);
    assertThat(config.silverIndexMaxKeys()).isEqualTo(100_000);
  }

  @Test
  void neverPrintsTheObjectStoreSecret() {
    assertThat(SinkConfig.fromEnv(SECRET_ONLY).toString())
        .contains("[REDACTED]")
        .doesNotContain("unit-test-secret");
  }

  @ParameterizedTest
  @CsvSource({
    "S3_SECRET_ACCESS_KEY, ''",
    "S3_ACCESS_KEY_ID, ' '",
    "S3_REGION, ''",
    "KAFKA_BOOTSTRAP_SERVERS, ''",
    "CDC_SINK_GROUP_ID, ''",
    "CDC_SINK_TOPICS, ' , '",
    "CDC_SINK_TOPICS, cdc.dlq",
    "CDC_SINK_TOPICS, cdc.public.wal_ballast",
    "SCHEMA_REGISTRY_URL, ftp://schema-registry",
    "ICEBERG_REST_URI, 'http://'",
    "ICEBERG_REST_URI, 'http:///path'",
    "S3_ENDPOINT, minio:9000",
    "CDC_SINK_METRICS_PORT, 0",
    "CDC_SINK_METRICS_PORT, 70000",
    "CDC_SINK_METRICS_PORT, http",
    "CDC_SINK_MAX_POLL_RECORDS, 0",
    "CDC_SINK_FLUSH_INTERVAL_MS, 0",
    "CDC_SINK_FLUSH_INTERVAL_MS, -5",
    "CDC_SINK_DLQ_REPLICATION_FACTOR, 0",
    "CDC_SINK_DLQ_REPLICATION_FACTOR, 40000",
    "CDC_SINK_DLQ_MIN_INSYNC_REPLICAS, 0",
    "CDC_SINK_DLQ_MIN_INSYNC_REPLICAS, 4",
    "CDC_SINK_SILVER_INDEX_MAX_KEYS, 0",
    "CDC_SINK_COMPACTION_MIN_FILES, 1",
    "CDC_SINK_SNAPSHOT_MAX_AGE_MS, 0",
    "CDC_SINK_SNAPSHOT_MAX_AGE_MS, -1",
  })
  void rejectsInvalidValues(String name, String value) {
    Map<String, String> env = new HashMap<>(SECRET_ONLY);
    env.put(name, value);
    assertThatThrownBy(() -> SinkConfig.fromEnv(env)).isInstanceOf(IllegalArgumentException.class);
  }

  @Test
  void requiresTheObjectStoreSecret() {
    assertThatThrownBy(() -> SinkConfig.fromEnv(Map.of()))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessage("S3_SECRET_ACCESS_KEY must be set");
  }

  @Test
  void theConsumerNeverAutoCommitsOrCreatesTopicsAndTheDlqProducerIsIdempotent() {
    SinkConfig config = SinkConfig.fromEnv(SECRET_ONLY);
    Properties consumer = CdcSinkApplication.consumerProperties(config);
    assertThat(consumer)
        .containsEntry("enable.auto.commit", "false")
        .containsEntry("allow.auto.create.topics", "false")
        .containsEntry("auto.offset.reset", "earliest")
        .containsEntry("max.poll.records", "500")
        .containsEntry("group.id", "cdc-sink");
    assertThat(CdcSinkApplication.producerProperties(config))
        .containsEntry("acks", "all")
        .containsEntry("enable.idempotence", "true");
    assertThat(CdcSinkApplication.catalogProperties(config))
        .containsEntry("uri", "http://iceberg-rest:8181")
        .containsEntry("s3.access-key-id", "cdc_sink_rw")
        .containsEntry("s3.path-style-access", "true");
  }

  @Test
  void everyKafkaClientUsesTheScramAccountAndItsPasswordIsNeverPrinted() {
    Map<String, String> env = new HashMap<>(SECRET_ONLY);
    env.put("KAFKA_SASL_USERNAME", "cdc-sink");
    env.put("KAFKA_SASL_PASSWORD", "unit-test-kafka");
    SinkConfig config = SinkConfig.fromEnv(env);
    assertThat(CdcSinkApplication.consumerProperties(config))
        .containsEntry("security.protocol", "SASL_SSL")
        .containsKey("sasl.jaas.config");
    assertThat(CdcSinkApplication.producerProperties(config))
        .containsEntry("sasl.mechanism", "SCRAM-SHA-512");
    assertThat(config.toString()).doesNotContain("unit-test-kafka");
    assertThat(CdcSinkApplication.consumerProperties(SinkConfig.fromEnv(SECRET_ONLY)))
        .doesNotContainKey("security.protocol");
  }
}
