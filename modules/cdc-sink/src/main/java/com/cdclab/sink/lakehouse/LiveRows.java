package com.cdclab.sink.lakehouse;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.MetadataColumns;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.deletes.Deletes;
import org.apache.iceberg.deletes.PositionDeleteIndex;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.util.CharSequenceMap;

/**
 * Reads the live rows of a table and opens every file exactly once.
 *
 * <p>Iceberg's generic reader opens, for each data file, every delete file that may apply to it.
 * With many small files that product explodes: in incident #16 a table of 4,000 rows took 157,764
 * reads. Here the position deletes are read first, each file once, and then each data file once.
 */
public final class LiveRows {

  /** Receives the live rows. */
  @FunctionalInterface
  public interface Visitor {

    /**
     * Handles one row.
     *
     * @param file the data file that holds the row
     * @param position the row's ordinal in the file
     * @param row the projected columns
     * @return {@code false} to stop reading
     */
    boolean visit(DataFile file, long position, Record row);
  }

  private static final Schema DELETE_SCHEMA =
      new Schema(MetadataColumns.DELETE_FILE_PATH, MetadataColumns.DELETE_FILE_POS);

  private LiveRows() {}

  /**
   * Reads the live rows of the given files.
   *
   * @param table the table, for its FileIO
   * @param tasks whole-file scan tasks with their position deletes
   * @param columns the columns to read
   * @param filter skips row groups that cannot match; rows that do not match may still be visited
   * @param visitor receives the rows
   */
  public static void read(
      Table table,
      Collection<FileScanTask> tasks,
      Schema columns,
      Expression filter,
      Visitor visitor) {
    CharSequenceMap<PositionDeleteIndex> deleted = positionDeletes(table, tasks);
    List<org.apache.iceberg.types.Types.NestedField> fields = new ArrayList<>(columns.columns());
    fields.add(MetadataColumns.ROW_POSITION);
    Schema projection = new Schema(fields);
    for (FileScanTask task : tasks) {
      DataFile file = task.file();
      PositionDeleteIndex gone = deleted.get(file.location());
      try (CloseableIterable<Record> rows = open(table, file.location(), projection, filter)) {
        for (Record row : rows) {
          long position = (Long) row.getField(MetadataColumns.ROW_POSITION.name());
          if ((gone == null || !gone.isDeleted(position)) && !visitor.visit(file, position, row)) {
            return;
          }
        }
      } catch (IOException failure) {
        throw new UncheckedIOException("reading a data file of " + table.name(), failure);
      }
    }
  }

  /**
   * The distinct delete files of some tasks.
   *
   * @param tasks scan tasks
   * @return each delete file once
   */
  public static Collection<DeleteFile> deleteFiles(Collection<FileScanTask> tasks) {
    Map<String, DeleteFile> distinct = new LinkedHashMap<>();
    for (FileScanTask task : tasks) {
      for (DeleteFile delete : task.deletes()) {
        if (delete.content() != FileContent.POSITION_DELETES) {
          throw new IllegalStateException("unexpected delete file type " + delete.content());
        }
        distinct.putIfAbsent(delete.location(), delete);
      }
    }
    return distinct.values();
  }

  private static CharSequenceMap<PositionDeleteIndex> positionDeletes(
      Table table, Collection<FileScanTask> tasks) {
    CharSequenceMap<PositionDeleteIndex> all = CharSequenceMap.create();
    for (DeleteFile delete : deleteFiles(tasks)) {
      // toPositionIndexes closes the file.
      CharSequenceMap<PositionDeleteIndex> one =
          Deletes.toPositionIndexes(
              open(
                  table,
                  delete.location(),
                  DELETE_SCHEMA,
                  org.apache.iceberg.expressions.Expressions.alwaysTrue()));
      one.forEach((path, positions) -> {
        PositionDeleteIndex known = all.get(path);
        if (known == null) {
          all.put(path, positions);
        } else {
          known.merge(positions);
        }
      });
    }
    return all;
  }

  private static CloseableIterable<Record> open(
      Table table, String location, Schema projection, Expression filter) {
    return Parquet.read(table.io().newInputFile(location))
        .project(projection)
        .filter(filter)
        .createReaderFunc(fileSchema -> GenericParquetReaders.buildReader(projection, fileSchema))
        .build();
  }
}
