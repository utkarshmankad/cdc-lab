package com.cdclab.sink.silver;

import java.util.Objects;

/**
 * The guard columns of a row: where its last applied event stands in the change stream.
 *
 * @param sourceLsn WAL position of the event
 * @param commitLsn end of the last transaction that was streamed before the event
 * @param sourceOp operation of the event
 */
public record SilverState(long sourceLsn, long commitLsn, String sourceOp) {

  /** Validates the components. */
  public SilverState {
    Objects.requireNonNull(sourceOp, "sourceOp");
  }

  /**
   * Whether the event is a snapshot read.
   *
   * @return {@code true} for {@code r}
   */
  public boolean snapshotRead() {
    return SilverLsnGuard.SNAPSHOT_READ.equals(sourceOp);
  }
}
