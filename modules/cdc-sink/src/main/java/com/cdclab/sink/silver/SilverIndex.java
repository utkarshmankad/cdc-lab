package com.cdclab.sink.silver;

import com.cdclab.sink.lakehouse.LiveRows;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BiPredicate;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;

/**
 * The location and guard state of the rows of one Silver table at one snapshot, so that the LSN
 * guard needs no table scan per batch.
 *
 * <p>The index holds the location of at most {@code maxKeys} rows, dropping the least recently
 * used, and a small fingerprint of every key. A key without a fingerprint is certainly new, so
 * inserts never touch the table. Only a change to a row whose location was dropped is looked up in
 * the table, which is slower but gives the same answer.
 */
final class SilverIndex {

  private final int maxKeys;
  private final Map<Object, RowLocation> rows = new LinkedHashMap<>(16, 0.75f, true);
  private final KeyFingerprints known = new KeyFingerprints();
  private Long snapshotId;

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
          return true;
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
      if (location != null) {
        found.put(key, location);
      } else if (known.mayContain(key)) {
        unknown.add(key);
      }
    }
    if (!unknown.isEmpty()) {
      Expression filter =
          Expressions.in(
              SilverRowMapper.keyField(table.schema()).name(), unknown.toArray(new Object[0]));
      scan(
          table,
          filter,
          (key, location) -> {
            // The filter only skips row groups.
            if (unknown.remove(key)) {
              found.put(key, location);
            }
            return !unknown.isEmpty();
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

  /**
   * Whether the location of a row is held in memory.
   *
   * @param key the primary key
   * @return {@code false} if it was dropped or never existed
   */
  boolean holds(Object key) {
    return rows.containsKey(key);
  }

  /**
   * Moves the index to a snapshot that stores the same rows in other files.
   *
   * @param committedSnapshotId the new snapshot
   * @param moved the new location of every moved row this index {@link #holds}
   */
  void relocate(long committedSnapshotId, Map<Object, RowLocation> moved) {
    rows.replaceAll((key, old) -> moved.getOrDefault(key, old));
    snapshotId = committedSnapshotId;
  }

  private void put(Object key, RowLocation location) {
    known.add(key);
    rows.put(key, location);
    if (rows.size() > maxKeys) {
      rows.remove(rows.keySet().iterator().next());
    }
  }

  /** Passes every matching row to the consumer until it returns {@code false}. */
  private void scan(Table table, Expression filter, BiPredicate<Object, RowLocation> consumer) {
    if (snapshotId == null) {
      return;
    }
    Schema schema = table.schema();
    String keyName = SilverRowMapper.keyField(schema).name();
    Schema projection = schema.select(keyName, "source_lsn", "source_commit_lsn", "source_op");
    List<FileScanTask> tasks = new ArrayList<>();
    try (CloseableIterable<FileScanTask> planned =
        table.newScan().useSnapshot(snapshotId).filter(filter).planFiles()) {
      planned.forEach(tasks::add);
    } catch (IOException failure) {
      throw new UncheckedIOException("planning a scan of " + table.name(), failure);
    }
    Map<DataFile, DataFile> slim = new IdentityHashMap<>();
    LiveRows.read(
        table,
        tasks,
        projection,
        filter,
        (file, position, row) ->
            consumer.test(
                row.getField(keyName),
                new RowLocation(
                    state(row), slim.computeIfAbsent(file, DataFile::copyWithoutStats), position)));
  }

  /**
   * The guard columns of a stored row.
   *
   * @param row a row with at least the guard columns
   * @return its state
   */
  static SilverState state(Record row) {
    return new SilverState(
        (Long) row.getField("source_lsn"),
        (Long) row.getField("source_commit_lsn"),
        ((String) row.getField("source_op")).intern());
  }
}
