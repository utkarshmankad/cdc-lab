package com.cdclab.sink.silver;

import java.util.Objects;
import org.apache.iceberg.DataFile;

/**
 * Where the current version of a Silver row is stored, with its guard state.
 *
 * @param state the row's guard columns
 * @param file the data file, without column statistics
 * @param position the row's ordinal in the file
 */
record RowLocation(SilverState state, DataFile file, long position) {

  RowLocation {
    Objects.requireNonNull(state, "state");
    Objects.requireNonNull(file, "file");
  }
}
