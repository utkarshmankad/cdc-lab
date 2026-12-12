package com.cdclab.sink.pipeline;

import com.cdclab.observability.CorrelationId;
import com.cdclab.sink.bronze.BronzeWriter;
import com.cdclab.sink.bronze.CdcEnvelope;
import com.cdclab.sink.bronze.ChangeEvent;
import com.cdclab.sink.bronze.EnvelopeParser;
import com.cdclab.sink.decode.PoisonPillException;
import com.cdclab.sink.dlq.DlqRouter;
import com.cdclab.sink.lakehouse.LakehouseTables;
import com.cdclab.sink.metrics.SinkMetrics;
import com.cdclab.sink.silver.SilverChange;
import com.cdclab.sink.silver.SilverResult;
import com.cdclab.sink.silver.SilverRowMapper;
import com.cdclab.sink.silver.SilverWriter;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;

/**
 * Processes one micro-batch (architecture.md section 4.2).
 *
 * <ol>
 *   <li>Null-value records (tombstones) are skipped and counted; never sent to the DLQ.
 *   <li>Records that cannot be decoded into a Debezium envelope, or whose row does not fit the
 *       Silver table, go to {@code cdc.dlq}; the batch waits for the DLQ acknowledgement.
 *   <li>Valid envelopes are appended to their Bronze table, one Iceberg commit per table.
 *   <li>The same events are applied to their Silver table under the LSN guard, again in one commit
 *       per table.
 *   <li>The result carries the next offset of every partition in the batch, to be committed only
 *       now that the lakehouse commit and DLQ writes are durable.
 * </ol>
 *
 * <p>Any failure other than a poison pill is thrown before anything is committed to Kafka, so the
 * batch is replayed; Bronze tolerates the resulting duplicates by design and the LSN guard makes
 * the replay a no-op for Silver tables that were already committed.
 */
public final class BatchProcessor {

  private final EnvelopeParser parser;
  private final BronzeWriter writer;
  private final SilverWriter silver;
  private final DlqRouter dlq;
  private final SinkMetrics metrics;
  private final Map<String, TableIdentifier> topicTables;
  private final Clock clock;

  /**
   * Creates a processor.
   *
   * @param parser decodes records into envelopes
   * @param writer appends to Bronze
   * @param silver applies changes to Silver
   * @param dlq routes poison pills
   * @param metrics records Iceberg commits, Silver outcomes and freshness
   * @param topicTables Bronze table of every subscribed topic
   * @param clock source of {@code ingest_ts} and {@code silver_updated_at}
   */
  public BatchProcessor(
      EnvelopeParser parser,
      BronzeWriter writer,
      SilverWriter silver,
      DlqRouter dlq,
      SinkMetrics metrics,
      Map<String, TableIdentifier> topicTables,
      Clock clock) {
    this.parser = Objects.requireNonNull(parser, "parser");
    this.writer = Objects.requireNonNull(writer, "writer");
    this.silver = Objects.requireNonNull(silver, "silver");
    this.dlq = Objects.requireNonNull(dlq, "dlq");
    this.metrics = Objects.requireNonNull(metrics, "metrics");
    this.topicTables = Map.copyOf(Objects.requireNonNull(topicTables, "topicTables"));
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  /**
   * Processes the records of one poll.
   *
   * @param records polled records, in partition order
   * @return the offsets to commit and the counts to record
   * @throws RuntimeException on any transient failure; nothing may be committed then
   */
  public BatchResult process(List<ConsumerRecord<byte[], byte[]>> records) {
    Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
    Map<TableIdentifier, List<CdcEnvelope>> rows = new LinkedHashMap<>();
    Map<TableIdentifier, List<SilverChange>> changes = new LinkedHashMap<>();
    // Reloaded for every batch, so a column added to the table is known before its first event.
    Map<TableIdentifier, SilverRowMapper> mappers = new HashMap<>();
    Map<String, Long> tombstones = new HashMap<>();
    Map<String, Long> poisoned = new HashMap<>();
    boolean durable = false;
    try {
      for (ConsumerRecord<byte[], byte[]> record : records) {
        offsets.merge(
            new TopicPartition(record.topic(), record.partition()),
            new OffsetAndMetadata(record.offset() + 1),
            (a, b) -> a.offset() >= b.offset() ? a : b);
        TableIdentifier table = topicTables.get(record.topic());
        if (record.value() == null) {
          tombstones.merge(record.topic(), 1L, Long::sum);
        } else if (table == null) {
          dlq.route(
              record,
              "UnexpectedTopic",
              "topic is not mapped to a Bronze table",
              CorrelationId.create());
          poisoned.merge(record.topic(), 1L, Long::sum);
        } else {
          try {
            // Parse first: a poison pill must not leave an empty row list for its table.
            ChangeEvent event = parser.parse(record);
            TableIdentifier silverTable = silverTable(table);
            SilverChange change =
                mappers
                    .computeIfAbsent(silverTable, id -> new SilverRowMapper(id, silver.schema(id)))
                    .map(event);
            rows.computeIfAbsent(table, t -> new ArrayList<>()).add(event.envelope());
            changes.computeIfAbsent(silverTable, t -> new ArrayList<>()).add(change);
          } catch (PoisonPillException poison) {
            dlq.route(record, errorClass(poison), reason(poison), CorrelationId.create());
            poisoned.merge(record.topic(), 1L, Long::sum);
          }
        }
      }
      if (!poisoned.isEmpty()) {
        dlq.flush();
      }
      OffsetDateTime ingestTs = OffsetDateTime.now(clock).withOffsetSameInstant(ZoneOffset.UTC);
      Map<BatchResult.TableOp, Long> appended = new HashMap<>();
      for (Map.Entry<TableIdentifier, List<CdcEnvelope>> entry : rows.entrySet()) {
        long started = System.nanoTime();
        writer.append(entry.getKey(), entry.getValue(), ingestTs);
        metrics.icebergCommit("bronze", Duration.ofNanos(System.nanoTime() - started));
        String sourceTable = sourceTable(entry.getKey());
        for (CdcEnvelope row : entry.getValue()) {
          appended.merge(new BatchResult.TableOp(sourceTable, row.sourceOp()), 1L, Long::sum);
        }
      }
      changes.forEach(this::applyToSilver);
      durable = true;
      return new BatchResult(offsets, appended, poisoned, tombstones);
    } finally {
      if (!durable) {
        dlq.discard();
      }
    }
  }

  private void applyToSilver(TableIdentifier table, List<SilverChange> changes) {
    long started = System.nanoTime();
    OffsetDateTime updatedAt = OffsetDateTime.now(clock).withOffsetSameInstant(ZoneOffset.UTC);
    SilverResult result = silver.apply(table, changes, updatedAt);
    // The commit is durable: record it now, because a replay would only see skipped events.
    if (result.committed()) {
      metrics.icebergCommit("silver", Duration.ofNanos(System.nanoTime() - started));
    }
    result
        .outcomes()
        .forEach((outcome, count) -> metrics.silverApplied(table.name(), outcome, count));
    Instant committedAt = clock.instant();
    for (SilverChange change : changes) {
      // A snapshot read is not a source change, and a skipped event was already measured.
      if (!change.state().snapshotRead() && result.appliedKeys().contains(change.key())) {
        Instant changedAt = Instant.ofEpochMilli(change.sourceTsMs());
        metrics.freshness(table.name(), Duration.between(changedAt, committedAt));
        if (LakehouseTables.HEARTBEAT.equals(table.name())) {
          metrics.heartbeat().committed(changedAt);
        }
      }
    }
  }

  private static TableIdentifier silverTable(TableIdentifier bronzeTable) {
    return TableIdentifier.of(LakehouseTables.SILVER, sourceTable(bronzeTable));
  }

  private static String sourceTable(TableIdentifier bronzeTable) {
    String name = bronzeTable.name();
    return name.endsWith("_raw") ? name.substring(0, name.length() - 4) : name;
  }

  private static String errorClass(PoisonPillException poison) {
    Throwable cause = poison.getCause();
    return cause == null ? "PoisonPill" : "PoisonPill/" + cause.getClass().getSimpleName();
  }

  private static String reason(PoisonPillException poison) {
    return poison.getMessage() == null ? "unprocessable record" : poison.getMessage();
  }
}
