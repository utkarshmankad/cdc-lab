package com.cdclab.controlplane;

import com.cdclab.observability.KafkaClientSecurity;
import com.cdclab.observability.LogSanitizer;
import jakarta.annotation.PreDestroy;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

@Component
final class DlqIndexer {
  private final JdbcClient db;
  private final String brokers;
  private final Map<String, String> security;
  private KafkaConsumer<byte[], byte[]> consumer;

  DlqIndexer(
      JdbcClient db,
      @Value("${cdc.brokers:kafka-1:9092,kafka-2:9092,kafka-3:9092}") String brokers,
      @Value("${KAFKA_SASL_USERNAME:}") String username,
      @Value("${KAFKA_SASL_PASSWORD:}") String password) {
    this.db = db;
    this.brokers = brokers;
    this.security = KafkaClientSecurity.clientProperties(username, password);
  }

  @org.springframework.scheduling.annotation.Scheduled(fixedDelay = 500)
  synchronized void poll() {
    try {
      if (consumer == null) {
        Map<String, Object> properties = new HashMap<>(security);
        properties.putAll(
            Map.of(
                "bootstrap.servers",
                brokers,
                "group.id",
                "control-plane-dlq-indexer",
                "enable.auto.commit",
                false,
                "auto.offset.reset",
                "earliest",
                "allow.auto.create.topics",
                false,
                "max.poll.records",
                50,
                "fetch.max.bytes",
                1048576,
                "default.api.timeout.ms",
                10000,
                "request.timeout.ms",
                9000));
        consumer =
            new KafkaConsumer<>(
                properties, new ByteArrayDeserializer(), new ByteArrayDeserializer());
        consumer.subscribe(List.of("cdc.dlq"));
      }
      var batch = consumer.poll(Duration.ofMillis(500));
      if (batch.isEmpty()) {
        return;
      }
      for (var row : batch) {
        index(row);
      }
      consumer.commitSync();
    } catch (RuntimeException failure) {
      org.slf4j.LoggerFactory.getLogger(DlqIndexer.class)
          .warn("DLQ batch failed, resuming from committed offsets");
      close();
    }
  }

  @PreDestroy
  synchronized void close() {
    if (consumer != null) {
      var current = consumer;
      consumer = null;
      current.close();
    }
  }

  private static String header(ConsumerRecord<byte[], byte[]> row, String field) {
    var h = row.headers().lastHeader("cdc.dlq." + field);
    if (h == null || h.value() == null) {
      throw new IllegalArgumentException("Incomplete DLQ metadata");
    }
    return new String(h.value(), StandardCharsets.UTF_8);
  }

  void index(ConsumerRecord<byte[], byte[]> row) {
    db.sql(
            """
            INSERT INTO dlq_events(kafka_topic,kafka_partition,kafka_offset,source_topic,source_partition,source_offset,error_class,sanitized_reason,correlation_id,failed_at)
            VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(kafka_topic,kafka_partition,kafka_offset) DO NOTHING
            """)
        .params(
            row.topic(),
            row.partition(),
            row.offset(),
            LogSanitizer.sanitize(header(row, "source.topic")),
            Integer.parseInt(header(row, "source.partition")),
            Long.parseLong(header(row, "source.offset")),
            LogSanitizer.sanitize(header(row, "error.class")),
            LogSanitizer.sanitize(header(row, "error.reason")),
            LogSanitizer.sanitize(header(row, "correlation.id")),
            Timestamp.from(Instant.parse(header(row, "failed.at"))))
        .update();
  }
}
