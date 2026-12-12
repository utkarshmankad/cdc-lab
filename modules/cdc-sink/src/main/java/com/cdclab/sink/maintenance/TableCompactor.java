package com.cdclab.sink.maintenance;

import com.cdclab.sink.lakehouse.LiveRows;
import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.RewriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.util.PartitionMap;

/**
 * Merges the small files of a table and applies its position deletes, in one {@code RewriteFiles}
 * commit. Rows are copied unchanged, soft-deleted ones included, so readers see the same table.
 *
 * <p>A file with deletes is always rewritten. Clean files are merged in two tiers: the small ones
 * every time, and the medium ones they become only when enough of them have piled up. A growing
 * append-only table is therefore not copied again and again.
 */
final class TableCompactor {

  private static final String REWRITE_ID = "cdc-sink.rewrite-id";

  /** Clean files below this fraction of the target size are small. */
  private static final int SMALL_FRACTION = 16;

  /** Clean medium files of a partition that are worth merging. */
  private static final int MEDIUM_FILES = 16;

  private final int partitionId;
  private final long targetBytes;
  private final AtomicLong taskIds = new AtomicLong();

  /**
   * Creates a compactor.
   *
   * @param partitionId distinguishes file names of concurrent writer processes
   * @param targetBytes size at which an output file is closed; smaller files count as small
   */
  TableCompactor(int partitionId, long targetBytes) {
    this.partitionId = partitionId;
    this.targetBytes = targetBytes;
  }

  /**
   * Compacts every partition that gains from it.
   *
   * @param table the freshly loaded table
   * @param relocation is told where the rows went
   * @return whether anything was rewritten
   */
  boolean compact(Table table, RowRelocation relocation) {
    Snapshot base = table.currentSnapshot();
    if (base == null) {
      return false;
    }
    PartitionMap<List<FileScanTask>> partitions = PartitionMap.create(table.specs());
    try (CloseableIterable<FileScanTask> tasks =
        table.newScan().useSnapshot(base.snapshotId()).planFiles()) {
      for (FileScanTask task : tasks) {
        partitions
            .computeIfAbsent(task.file().specId(), task.file().partition(), ArrayList::new)
            .add(task);
      }
    } catch (IOException failure) {
      throw new UncheckedIOException("planning the compaction of " + table.name(), failure);
    }

    Set<DataFile> oldData = new HashSet<>();
    Set<DeleteFile> oldDeletes = new HashSet<>();
    List<DataFile> written = new ArrayList<>();
    try {
      for (List<FileScanTask> partition : partitions.values()) {
        List<FileScanTask> tasks = candidates(partition);
        Collection<DeleteFile> deletes = LiveRows.deleteFiles(tasks);
        if (tasks.size() + deletes.size() < 2) {
          continue;
        }
        rewrite(table, tasks, relocation, written);
        tasks.forEach(task -> oldData.add(task.file()));
        oldDeletes.addAll(deletes);
      }
      if (oldData.isEmpty()) {
        return false;
      }
      String rewriteId = UUID.randomUUID().toString();
      RewriteFiles rewrite =
          table.newRewrite().validateFromSnapshot(base.snapshotId()).set(REWRITE_ID, rewriteId);
      oldData.forEach(rewrite::deleteFile);
      oldDeletes.forEach(rewrite::deleteFile);
      written.forEach(rewrite::addFile);
      rewrite.commit();
      Snapshot committed = table.currentSnapshot();
      if (Objects.equals(rewriteId, committed.summary().get(REWRITE_ID))) {
        relocation.committed(committed.snapshotId());
      }
      return true;
    } catch (RuntimeException failure) {
      // After an unknown outcome the new files may be part of the table.
      if (!(failure instanceof CommitStateUnknownException)) {
        written.stream().map(ContentFile::location).forEach(path -> discard(table, path, failure));
      }
      throw new IllegalStateException("cannot compact " + table.name(), failure);
    }
  }

  private List<FileScanTask> candidates(List<FileScanTask> partition) {
    List<FileScanTask> rewritten = new ArrayList<>();
    List<FileScanTask> medium = new ArrayList<>();
    for (FileScanTask task : partition) {
      long size = task.file().fileSizeInBytes();
      if (!task.deletes().isEmpty() || size < targetBytes / SMALL_FRACTION) {
        rewritten.add(task);
      } else if (size < targetBytes) {
        medium.add(task);
      }
    }
    if (medium.size() >= MEDIUM_FILES) {
      rewritten.addAll(medium);
    }
    return rewritten;
  }

  private void rewrite(
      Table table, List<FileScanTask> tasks, RowRelocation relocation, List<DataFile> written) {
    Schema schema = table.schema();
    DataFile first = tasks.getFirst().file();
    PartitionSpec spec = table.specs().get(first.specId());
    GenericFileWriterFactory writers =
        new GenericFileWriterFactory.Builder(table)
            .dataFileFormat(FileFormat.PARQUET)
            .dataSchema(schema)
            .build();
    OutputFileFactory files =
        OutputFileFactory.builderFor(table, partitionId, taskIds.incrementAndGet())
            .format(FileFormat.PARQUET)
            .suffix("compacted")
            .build();
    try (Output output = new Output(writers, files, spec, first.partition(), relocation, written)) {
      LiveRows.read(
          table,
          tasks,
          schema,
          Expressions.alwaysTrue(),
          (file, position, row) -> {
            output.write(row);
            return true;
          });
    } catch (IOException failure) {
      throw new UncheckedIOException("compacting " + table.name(), failure);
    }
  }

  private static void discard(Table table, String path, RuntimeException failure) {
    try {
      table.io().deleteFile(path);
    } catch (RuntimeException secondary) {
      failure.addSuppressed(secondary);
    }
  }

  /** Writes rows to files of about the target size. */
  private final class Output implements Closeable {

    private final GenericFileWriterFactory writers;
    private final OutputFileFactory files;
    private final PartitionSpec spec;
    private final StructLike partition;
    private final RowRelocation relocation;
    private final List<DataFile> written;
    private DataWriter<Record> writer;
    private long position;

    Output(
        GenericFileWriterFactory writers,
        OutputFileFactory files,
        PartitionSpec spec,
        StructLike partition,
        RowRelocation relocation,
        List<DataFile> written) {
      this.writers = writers;
      this.files = files;
      this.spec = spec;
      this.partition = partition;
      this.relocation = relocation;
      this.written = written;
    }

    void write(Record row) {
      if (writer == null) {
        writer =
            writers.newDataWriter(
                spec.isUnpartitioned()
                    ? files.newOutputFile()
                    : files.newOutputFile(spec, partition),
                spec,
                partition);
        position = 0;
      }
      writer.write(row);
      relocation.wrote(row, position++);
      if (position % 1_000 == 0 && writer.length() >= targetBytes) {
        try {
          close();
        } catch (IOException failure) {
          throw new UncheckedIOException("closing a compacted file", failure);
        }
      }
    }

    @Override
    public void close() throws IOException {
      if (writer != null) {
        DataWriter<Record> done = writer;
        writer = null;
        done.close();
        DataFile file = done.toDataFile();
        written.add(file);
        relocation.closed(file);
      }
    }
  }
}
