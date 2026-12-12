package com.cdclab.sink.bronze;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.parquet.Parquet;

/**
 * Writes one Parquet data file per table and batch and appends it in one Iceberg commit. Every row
 * of a batch shares {@code ingest_ts}, so a batch falls into exactly one {@code day(ingest_ts)}
 * partition.
 */
public final class IcebergBronzeWriter implements BronzeWriter {

  private final Catalog catalog;
  private final int partitionId;
  private final AtomicLong taskIds = new AtomicLong();

  /**
   * Creates a writer.
   *
   * @param catalog the lakehouse catalog; its FileIO must be able to write data files
   * @param partitionId distinguishes data-file names of concurrent writer processes
   */
  public IcebergBronzeWriter(Catalog catalog, int partitionId) {
    this.catalog = Objects.requireNonNull(catalog, "catalog");
    this.partitionId = partitionId;
  }

  @Override
  public void append(TableIdentifier tableId, List<CdcEnvelope> rows, OffsetDateTime ingestTs) {
    Objects.requireNonNull(ingestTs, "ingestTs");
    if (rows == null || rows.isEmpty()) {
      throw new IllegalArgumentException("nothing to append to " + tableId);
    }
    Table table = catalog.loadTable(tableId);
    Schema schema = table.schema();
    GenericRecord template = GenericRecord.create(schema);
    PartitionKey partition = new PartitionKey(table.spec(), schema);
    OutputFileFactory files =
        OutputFileFactory.builderFor(table, partitionId, taskIds.incrementAndGet())
            .format(FileFormat.PARQUET)
            .build();

    Record first = toRecord(template, rows.getFirst(), ingestTs);
    // Partition transforms expect Iceberg's internal values (micros for timestamps).
    partition.partition(new InternalRecordWrapper(schema.asStruct()).wrap(first));
    EncryptedOutputFile output = files.newOutputFile(table.spec(), partition);
    DataWriter<Record> writer;
    try {
      writer =
          Parquet.writeData(output)
              .schema(schema)
              .createWriterFunc(GenericParquetWriter::create)
              .withSpec(table.spec())
              .withPartition(partition)
              .overwrite()
              .build();
      try (writer) {
        writer.write(first);
        for (CdcEnvelope row : rows.subList(1, rows.size())) {
          writer.write(toRecord(template, row, ingestTs));
        }
      }
    } catch (IOException writeFailure) {
      throw new UncheckedIOException("writing a Bronze data file for " + tableId, writeFailure);
    }
    DataFile file = writer.toDataFile();
    table.newAppend().appendFile(file).commit();
  }

  static Record toRecord(GenericRecord template, CdcEnvelope row, OffsetDateTime ingestTs) {
    Record record = template.copy();
    record.setField("event_id", row.eventId());
    record.setField("record_key", row.recordKey());
    record.setField("source_op", row.sourceOp());
    record.setField("source_lsn", row.sourceLsn());
    record.setField("source_tx_id", row.sourceTxId());
    record.setField("source_ts_ms", row.sourceTsMs());
    record.setField("is_snapshot", row.snapshot());
    record.setField("kafka_topic", row.kafkaTopic());
    record.setField("kafka_partition", row.kafkaPartition());
    record.setField("kafka_offset", row.kafkaOffset());
    record.setField("before_json", row.beforeJson());
    record.setField("after_json", row.afterJson());
    record.setField("ingest_ts", ingestTs);
    return record;
  }
}
