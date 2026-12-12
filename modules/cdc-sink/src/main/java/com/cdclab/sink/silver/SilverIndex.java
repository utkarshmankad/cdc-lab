package com.cdclab.sink.silver;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiPredicate;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;

/**
 * The location and guard state of the rows of one Silver table at one snapshot, so that the LSN
 * guard needs no table scan per batch.
 *
 * <p>The index holds at most {@code maxKeys} rows, dropping the least recently used. While it holds
 * every row, an unknown key is known to be new. Once it has dropped rows it looks unknown keys up
 * in the table, which is slower but gives the same answer.
 */
final class SilverIndex {

  private final int maxKeys;
  private final Map<Object, RowLocation> rows = new LinkedHashMap<>(16, 0.75f, true);
  private Long snapshotId;
  private boolean complete = true;

  private SilverIndex(int maxKeys, Long snapshotId) {
    this.maxKeys = maxKeys;
    this.snapshotId = snapshotId;
  }

  /**
   * Reads the rows of the table's current snapshot.
   *
   * @param table the freshly loaded table
   * @param maxKeys most rows to hold
   * @return the index
   */
  static SilverIndex load(Table table, int maxKeys) {
    SilverIndex index = new SilverIndex(maxKeys, currentSnapshotId(table));
    index.scan(
        table,
        Expressions.alwaysTrue(),
        (key, location) -> {
          index.put(key, location);
          return index.complete;
        });
    return index;
  }

  /**
   * The table's current snapshot.
   *
   * @param table the table
   * @return its ID, or {@code null} for a table without snapshots
   */
  static Long currentSnapshotId(Table table) {
    Snapshot snapshot = table.currentSnapshot();
    return snapshot == null ? null : snapshot.snapshotId();
  }

  /**
   * Whether the index describes the table as it is now.
   *
   * @param table the freshly loaded table
   * @return {@code false} if another writer has committed
   */
  boolean describes(Table table) {
    return Objects.equals(snapshotId, currentSnapshotId(table));
  }

  /**
   * Finds rows by primary key.
   *
   * @param table the table at the snapshot this index describes
   * @param keys the keys
   * @return the location of every key that exists
   */
  Map<Object, RowLocation> find(Table table, Collection<Object> keys) {
    Map<Object, RowLocation> found = new HashMap<>();
    Set<Object> unknown = new HashSet<>();
    for (Object key : keys) {
      RowLocation location = rows.get(key);
      if (location == null) {
        unknown.add(key);
      } else {
        found.put(key, location);
      }
    }
    if (!complete && !unknown.isEmpty()) {
      Expression filter =
          Expressions.in(
              SilverRowMapper.keyField(table.schema()).name(), unknown.toArray(new Object[0]));
      scan(
          table,
          filter,
          (key, location) -> {
            found.put(key, location);
            return true;
          });
    }
    return found;
  }

  /**
   * Moves the index to the snapshot that wrote the given rows.
   *
   * @param committedSnapshotId the new snapshot
   * @param written the rows it wrote
   */
  void advance(long committedSnapshotId, Map<Object, RowLocation> written) {
    written.forEach(this::put);
    snapshotId = committedSnapshotId;
  }

  private void put(Object key, RowLocation location) {
    rows.put(key, location);
    if (rows.size() > maxKeys) {
      rows.remove(rows.keySet().iterator().next());
      complete = false;
    }
  }

  /** Passes every matching row to the consumer until it returns {@code false}. */
  private void scan(Table table, Expression filter, BiPredicate<Object, RowLocation> consumer) {
    if (snapshotId == null) {
      return;
    }
    Schema schema = table.schema();
    String keyName = SilverRowMapper.keyField(schema).name();
    Schema projection =
        new Schema(
            List.of(
                schema.findField(keyName),
                schema.findField("source_lsn"),
                schema.findField("source_commit_lsn"),
                schema.findField("source_op"),
                MetadataColumns.FILE_PATH,
                MetadataColumns.ROW_POSITION));
    Map<String, DataFile> files = new HashMap<>();
    try (CloseableIterable<FileScanTask> tasks =
            table.newScan().useSnapshot(snapshotId).filter(filter).planFiles();
        CloseableIterable<Record> records =
            IcebergGenerics.read(table)
                .useSnapshot(snapshotId)
                .where(filter)
                .project(projection)
                .build()) {
      tasks.forEach(task -> files.put(task.file().location(), task.file().copyWithoutStats()));
      for (Record row : records) {
        SilverState state =
            new SilverState(
                (Long) row.getField("source_lsn"),
                (Long) row.getField("source_commit_lsn"),
                ((String) row.getField("source_op")).intern());
        DataFile file = files.get(row.getField(MetadataColumns.FILE_PATH.name()).toString());
        long position = (Long) row.getField(MetadataColumns.ROW_POSITION.name());
        if (!consumer.test(row.getField(keyName), new RowLocation(state, file, position))) {
          return;
        }
      }
    } catch (IOException failure) {
      throw new UncheckedIOException("reading the Silver rows of " + table.name(), failure);
    }
  }
}
