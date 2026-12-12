package com.cdclab.sink.maintenance;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.data.Record;

/** Follows the rows that a compaction moves, for whoever remembers where they were. */
public interface RowRelocation {

  /** For tables whose row locations nobody remembers. */
  RowRelocation NONE =
      new RowRelocation() {
        @Override
        public void wrote(Record row, long position) {}

        @Override
        public void closed(DataFile file) {}

        @Override
        public void committed(long snapshotId) {}
      };

  /**
   * A row was written to the file that is currently open.
   *
   * @param row all columns of the row; the instance may be reused afterwards
   * @param position its ordinal in that file
   */
  void wrote(Record row, long position);

  /**
   * The open file is complete.
   *
   * @param file the new data file
   */
  void closed(DataFile file);

  /**
   * The table now consists of the new files.
   *
   * @param snapshotId the snapshot the rewrite created
   */
  void committed(long snapshotId);
}
