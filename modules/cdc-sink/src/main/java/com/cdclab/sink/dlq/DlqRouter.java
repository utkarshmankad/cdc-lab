package com.cdclab.sink.dlq;

import com.cdclab.observability.CorrelationId;
import com.cdclab.observability.LogSanitizer;
import com.cdclab.sink.decode.TransientSinkException;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;

/**
 * Sends poison pills to {@code cdc.dlq} (specs.md section 3, security.md section 6.2).
 *
 * <p>The DLQ record keeps the original key and value bytes, each truncated to 64 KiB, and carries
 * its metadata in headers: source topic, partition and offset, error class, a sanitized reason, a
 * correlation ID, the failure time, and whether the payload was truncated. Original headers are
 * forwarded (at most 32) under {@code cdc.dlq.original.} with sanitized values. Sends are collected
 * and {@link #flush()} waits for every acknowledgement, so offsets are committed only after the DLQ
 * write is durable.
 */
public final class DlqRouter {

  /** Topic every poison pill goes to. */
  public static final String DLQ_TOPIC = "cdc.dlq";

  /** Upper bound for the key and value bytes copied into a DLQ record. */
  public static final int MAX_PAYLOAD_BYTES = 64 * 1024;

  /** Upper bound for the sanitized reason and forwarded header values. */
  public static final int MAX_TEXT_CHARS = 1024;

  /** Most original headers forwarded, so a DLQ record always fits the broker's size limit. */
  public static final int MAX_FORWARDED_HEADERS = 32;

  /** Header names (the control-plane DLQ indexer reads these, api.md section 3.10). */
  public static final String HEADER_SOURCE_TOPIC = "cdc.dlq.source.topic";

  /** Source partition header. */
  public static final String HEADER_SOURCE_PARTITION = "cdc.dlq.source.partition";

  /** Source offset header. */
  public static final String HEADER_SOURCE_OFFSET = "cdc.dlq.source.offset";

  /** Error class header. */
  public static final String HEADER_ERROR_CLASS = "cdc.dlq.error.class";

  /** Sanitized reason header. */
  public static final String HEADER_REASON = "cdc.dlq.error.reason";

  /** Correlation ID header. */
  public static final String HEADER_CORRELATION_ID = "cdc.dlq.correlation.id";

  /** Failure time header (ISO-8601 instant). */
  public static final String HEADER_FAILED_AT = "cdc.dlq.failed.at";

  /** Whether the copied payload was truncated. */
  public static final String HEADER_TRUNCATED = "cdc.dlq.payload.truncated";

  /** Prefix of forwarded original headers. */
  public static final String ORIGINAL_HEADER_PREFIX = "cdc.dlq.original.";

  private static final Duration SEND_TIMEOUT = Duration.ofSeconds(30);

  private final Producer<byte[], byte[]> producer;
  private final Clock clock;
  private final List<Future<RecordMetadata>> pending = new ArrayList<>();

  /**
   * Creates a router.
   *
   * @param producer an idempotent {@code acks=all} producer
   * @param clock the source of failure timestamps
   */
  public DlqRouter(Producer<byte[], byte[]> producer, Clock clock) {
    this.producer = Objects.requireNonNull(producer, "producer");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /**
   * Queues one poison pill.
   *
   * @param record the record that cannot be processed
   * @param errorClass short error category (for example the exception class name)
   * @param reason human-readable reason; sanitized before it is written
   * @param correlationId correlation ID for tracing the failure
   */
  public void route(
      ConsumerRecord<byte[], byte[]> record,
      String errorClass,
      String reason,
      CorrelationId correlationId) {
    Objects.requireNonNull(record, "record");
    Objects.requireNonNull(correlationId, "correlationId");
    byte[] key = truncate(record.key());
    byte[] value = truncate(record.value());
    boolean truncated =
        record.key() != null && record.key().length > MAX_PAYLOAD_BYTES
            || record.value() != null && record.value().length > MAX_PAYLOAD_BYTES;

    RecordHeaders headers = new RecordHeaders();
    add(headers, HEADER_SOURCE_TOPIC, record.topic());
    add(headers, HEADER_SOURCE_PARTITION, Integer.toString(record.partition()));
    add(headers, HEADER_SOURCE_OFFSET, Long.toString(record.offset()));
    add(headers, HEADER_ERROR_CLASS, bounded(LogSanitizer.sanitize(String.valueOf(errorClass))));
    add(headers, HEADER_REASON, bounded(LogSanitizer.sanitize(String.valueOf(reason))));
    add(headers, HEADER_CORRELATION_ID, correlationId.value().toString());
    add(headers, HEADER_FAILED_AT, clock.instant().toString());
    add(headers, HEADER_TRUNCATED, Boolean.toString(truncated));
    int forwarded = 0;
    for (Header original : record.headers()) {
      if (forwarded++ == MAX_FORWARDED_HEADERS) {
        break;
      }
      String text =
          original.value() == null ? "" : new String(original.value(), StandardCharsets.UTF_8);
      add(
          headers,
          ORIGINAL_HEADER_PREFIX + bounded(original.key()),
          bounded(LogSanitizer.sanitize(text)));
    }
    pending.add(producer.send(new ProducerRecord<>(DLQ_TOPIC, null, null, key, value, headers)));
  }

  /**
   * Waits until every queued poison pill is acknowledged.
   *
   * @return how many records were confirmed
   * @throws TransientSinkException if any send failed; the caller must not commit offsets
   */
  public int flush() {
    producer.flush();
    int confirmed = 0;
    try {
      for (Future<RecordMetadata> send : pending) {
        send.get(SEND_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        confirmed++;
      }
      return confirmed;
    } catch (ExecutionException | TimeoutException failed) {
      throw new TransientSinkException("DLQ write failed", failed);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new TransientSinkException("interrupted while writing to the DLQ", interrupted);
    } finally {
      pending.clear();
    }
  }

  /** Forgets queued sends after a failed batch (they may still arrive; the batch is retried). */
  public void discard() {
    pending.clear();
  }

  private static byte[] truncate(byte[] bytes) {
    if (bytes == null || bytes.length <= MAX_PAYLOAD_BYTES) {
      return bytes;
    }
    return Arrays.copyOf(bytes, MAX_PAYLOAD_BYTES);
  }

  private static String bounded(String text) {
    return text.length() <= MAX_TEXT_CHARS ? text : text.substring(0, MAX_TEXT_CHARS);
  }

  private static void add(RecordHeaders headers, String name, String value) {
    headers.add(name, value.getBytes(StandardCharsets.UTF_8));
  }
}
