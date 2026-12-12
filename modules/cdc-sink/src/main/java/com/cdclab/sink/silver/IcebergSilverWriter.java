package com.cdclab.sink.silver;

import com.cdclab.sink.maintenance.RowRelocation;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RowDelta;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.encryption.EncryptedOutputFile;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.util.PartitionMap;

/**
 * Merge-on-read writer of the Silver tables (architecture.md section 4.2): every applied change
 * writes the new row version and a position delete of the old one, all in one {@code RowDelta}.
 *
 * <p>The guard compares against a {@link SilverIndex} built from exactly the snapshot the commit is
 * validated from. If anything else commits to the table in between, the commit fails, the index is
 * dropped, and the replayed batch is guarded against the new state. Not thread-safe: the sink loop
 * is its only caller.
 */
public final class IcebergSilverWriter implements SilverWriter {

  private static final String COMMIT_ID = "cdc-sink.commit-id";

  private final Catalog catalog;
  private final int partitionId;
  private final int maxIndexedKeys;
  private final Map<TableIdentifier, SilverIndex> indexes = new HashMap<>();
  private final AtomicLong taskIds = new AtomicLong();

  /**
   * Creates a writer.
   *
   * @param catalog the lakehouse catalog; its FileIO must be able to read and write data files
   * @param partitionId distinguishes file names of concurrent writer processes
   * @param maxIndexedKeys most rows per table whose location is kept in memory
   */
  public IcebergSilverWriter(Catalog catalog, int partitionId, int maxIndexedKeys) {
    this.catalog = Objects.requireNonNull(catalog, "catalog");
    this.partitionId = partitionId;
    if (maxIndexedKeys < 1) {
      throw new IllegalArgumentException("maxIndexedKeys must be positive");
    }
    this.maxIndexedKeys = maxIndexedKeys;
  }

  @Override
  public Schema schema(TableIdentifier table) {
    return catalog.loadTable(table).schema();
  }

  @Override
  public SilverResult apply(
      TableIdentifier tableId, List<SilverChange> changes, OffsetDateTime updatedAt) {
    Objects.requireNonNull(updatedAt, "updatedAt");
    BatchCoalescer.Coalesced batch = BatchCoalescer.coalesce(changes);
    Table table = catalog.loadTable(tableId);
    // Put back only on success: after any failure the next attempt reads the table again.
    SilverIndex index = indexes.remove(tableId);
    if (index == null || !index.describes(table)) {
      index = SilverIndex.load(table, maxIndexedKeys);
    }
    Map<Object, RowLocation> existing =
        index.find(table, batch.survivors().stream().map(SilverChange::key).toList());

    Map<ApplyOutcome, Long> outcomes = new EnumMap<>(ApplyOutcome.class);
    outcomes.putAll(batch.skipped());
    List<SilverChange> accepted = new ArrayList<>();
    List<RowLocation> replaced = new ArrayList<>();
    for (SilverChange change : batch.survivors()) {
      RowLocation old = existing.get(change.key());
      ApplyOutcome outcome = SilverLsnGuard.decide(change, old == null ? null : old.state());
      outcomes.merge(outcome, 1L, Long::sum);
      if (outcome.applied()) {
        accepted.add(change);
        if (old != null) {
          replaced.add(old);
        }
      }
    }
    Map<Object, RowLocation> written = new HashMap<>();
    if (!accepted.isEmpty()) {
      List<DeleteFile> deletes;
      try {
        writeRows(table, accepted, updatedAt, written);
        deletes = writeDeletes(table, replaced);
      } catch (IOException failure) {
        throw new UncheckedIOException("writing Silver files for " + tableId, failure);
      }
      if (!commit(table, index, written, replaced, deletes)) {
        // Committed, but another writer followed at once: let the next batch reload the index.
        return new SilverResult(outcomes, written.keySet());
      }
    }
    indexes.put(tableId, index);
    return new SilverResult(outcomes, written.keySet());
  }

  @Override
  public RowRelocation relocation(TableIdentifier tableId, Table table) {
    // Without a commit the index stays valid. If the outcome is unknown, the snapshot ID of the
    // table differs from the index, and the next batch reads the table again.
    SilverIndex index = indexes.get(tableId);
    if (index == null || !index.describes(table)) {
      return RowRelocation.NONE;
    }
    String keyName = SilverRowMapper.keyField(table.schema()).name();
    Map<Object, RowLocation> moved = new HashMap<>();
    Map<Object, NewPosition> open = new HashMap<>();
    return new RowRelocation() {
      @Override
      public void wrote(Record row, long position) {
        Object key = row.getField(keyName);
        if (index.holds(key)) {
          open.put(key, new NewPosition(SilverIndex.state(row), position));
        }
      }

      @Override
      public void closed(DataFile file) {
        DataFile slim = file.copyWithoutStats();
        open.forEach((key, to) -> moved.put(key, new RowLocation(to.state(), slim, to.position())));
        open.clear();
      }

      @Override
      public void committed(long snapshotId) {
        index.relocate(snapshotId, moved);
      }
    };
  }

  /** Where a row went in a file that is still being written. */
  private record NewPosition(SilverState state, long position) {}

  /** Writes one data file per partition and records where each row went. */
  private void writeRows(
      Table table,
      List<SilverChange> accepted,
      OffsetDateTime updatedAt,
      Map<Object, RowLocation> written)
      throws IOException {
    Schema schema = table.schema();
    PartitionSpec spec = table.spec();
    GenericRecord template = GenericRecord.create(schema);
    // Partition transforms expect Iceberg's internal values (micros for timestamps).
    InternalRecordWrapper internal = new InternalRecordWrapper(schema.asStruct());
    PartitionKey partition = new PartitionKey(spec, schema);
    Map<PartitionKey, List<NewRow>> partitions = new LinkedHashMap<>();
    for (SilverChange change : accepted) {
      Record row = toRecord(template, change, updatedAt);
      partition.partition(internal.wrap(row));
      // The key is reused for every row, so the map must hold a copy.
      partitions
          .computeIfAbsent(partition.copy(), p -> new ArrayList<>())
          .add(new NewRow(change, row));
    }
    GenericFileWriterFactory writers = writers(table);
    OutputFileFactory files = files(table, "data");
    for (Map.Entry<PartitionKey, List<NewRow>> entry : partitions.entrySet()) {
      DataWriter<Record> writer =
          writers.newDataWriter(newFile(files, spec, entry.getKey()), spec, entry.getKey());
      try {
        entry.getValue().forEach(row -> writer.write(row.record()));
      } finally {
        writer.close();
      }
      DataFile file = writer.toDataFile();
      long position = 0;
      for (NewRow row : entry.getValue()) {
        SilverChange change = row.change();
        written.put(change.key(), new RowLocation(change.state(), file, position++));
      }
    }
  }

  /** Writes one position delete file per partition that holds replaced rows. */
  private List<DeleteFile> writeDeletes(Table table, List<RowLocation> replaced)
      throws IOException {
    PartitionMap<List<RowLocation>> partitions = PartitionMap.create(table.specs());
    for (RowLocation old : replaced) {
      partitions
          .computeIfAbsent(old.file().specId(), old.file().partition(), ArrayList::new)
          .add(old);
    }
    GenericFileWriterFactory writers = writers(table);
    OutputFileFactory files = files(table, "deletes");
    List<DeleteFile> deletes = new ArrayList<>();
    for (List<RowLocation> rows : partitions.values()) {
      // The table format requires position deletes sorted by file, then position.
      rows.sort(
          Comparator.comparing((RowLocation row) -> row.file().location())
              .thenComparingLong(RowLocation::position));
      DataFile first = rows.getFirst().file();
      PartitionSpec spec = table.specs().get(first.specId());
      PositionDeleteWriter<Record> writer =
          writers.newPositionDeleteWriter(
              newFile(files, spec, first.partition()), spec, first.partition());
      PositionDelete<Record> delete = PositionDelete.create();
      try {
        for (RowLocation row : rows) {
          writer.write(delete.set(row.file().location(), row.position()));
        }
      } finally {
        writer.close();
      }
      deletes.add(writer.toDeleteFile());
    }
    return deletes;
  }

  /**
   * Commits atomically, provided that nothing has changed the table since the index snapshot.
   *
   * @return whether the index now describes the table
   */
  private static boolean commit(
      Table table,
      SilverIndex index,
      Map<Object, RowLocation> written,
      List<RowLocation> replaced,
      List<DeleteFile> deletes) {
    String commitId = UUID.randomUUID().toString();
    RowDelta delta =
        table
            .newRowDelta()
            .conflictDetectionFilter(Expressions.alwaysTrue())
            .validateNoConflictingDataFiles()
            .validateNoConflictingDeleteFiles()
            .validateDeletedFiles()
            .validateDataFilesExist(
                replaced.stream().map(row -> row.file().location()).distinct().toList())
            .set(COMMIT_ID, commitId);
    Long base = SilverIndex.currentSnapshotId(table);
    if (base != null) {
      delta.validateFromSnapshot(base);
    }
    written.values().stream().map(RowLocation::file).distinct().forEach(delta::addRows);
    deletes.forEach(delta::addDeletes);
    delta.commit();

    Snapshot committed = table.currentSnapshot();
    if (!commitId.equals(committed.summary().get(COMMIT_ID))) {
      return false;
    }
    Map<Object, RowLocation> slim = new HashMap<>();
    Map<DataFile, DataFile> slimFiles = new HashMap<>();
    written.forEach((key, row) ->
        slim.put(
            key,
            new RowLocation(
                row.state(),
                slimFiles.computeIfAbsent(row.file(), DataFile::copyWithoutStats),
                row.position())));
    index.advance(committed.snapshotId(), slim);
    return true;
  }

  private static Record toRecord(
      GenericRecord template, SilverChange change, OffsetDateTime updatedAt) {
    Record row = template.copy();
    change.domain().forEach(row::setField);
    row.setField("source_lsn", change.sourceLsn());
    row.setField("source_commit_lsn", change.commitLsn());
    row.setField("source_op", change.sourceOp());
    row.setField("source_ts_ms", change.sourceTsMs());
    row.setField("is_snapshot", change.state().snapshotRead());
    row.setField("is_deleted", change.delete());
    row.setField(
        "deleted_at",
        change.delete()
            ? Instant.ofEpochMilli(change.sourceTsMs()).atOffset(ZoneOffset.UTC)
            : null);
    row.setField("silver_updated_at", updatedAt);
    return row;
  }

  /** A change and the Iceberg row it becomes. */
  private record NewRow(SilverChange change, Record record) {}

  private static GenericFileWriterFactory writers(Table table) {
    return new GenericFileWriterFactory.Builder(table)
        .dataFileFormat(FileFormat.PARQUET)
        .dataSchema(table.schema())
        .deleteFileFormat(FileFormat.PARQUET)
        .build();
  }

  private OutputFileFactory files(Table table, String suffix) {
    return OutputFileFactory.builderFor(table, partitionId, taskIds.incrementAndGet())
        .format(FileFormat.PARQUET)
        .suffix(suffix)
        .build();
  }

  private static EncryptedOutputFile newFile(
      OutputFileFactory files, PartitionSpec spec, StructLike partition) {
    // An unpartitioned table has no partition directory; naming one would yield "data//file".
    return spec.isUnpartitioned() ? files.newOutputFile() : files.newOutputFile(spec, partition);
  }
}
