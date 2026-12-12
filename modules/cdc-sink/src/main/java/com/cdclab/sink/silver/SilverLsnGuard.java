package com.cdclab.sink.silver;

import java.util.Objects;

/**
 * The LSN guard of architecture.md section 4.2: an event is applied only when it comes after the
 * stored one in the change stream, so replays, duplicates and stale snapshot reads change nothing.
 *
 * <p>Two live events of a row, or two snapshot reads, are ordered by {@code source_lsn}. That does
 * not work between a live event and a snapshot read: a transaction that is open while a snapshot
 * reads the row has written at a lower LSN, but commits, and is streamed, after the read. These two
 * are therefore ordered by commit LSN (Decision D16, amended in M06). Debezium streams transactions
 * in commit order, so everything streamed after a snapshot read carries at least its commit LSN,
 * and everything streamed before it a lower one.
 */
public final class SilverLsnGuard {

  static final String DELETE = "d";
  static final String SNAPSHOT_READ = "r";

  private SilverLsnGuard() {}

  /**
   * Decides what to do with a change.
   *
   * @param incoming the change
   * @param existing the guard state of the row in Silver, or {@code null} if the key is new
   * @return the outcome; never {@link ApplyOutcome#DLQ_ROUTED}
   */
  public static ApplyOutcome decide(SilverChange incoming, SilverState existing) {
    Objects.requireNonNull(incoming, "incoming");
    if (existing == null || isAfter(incoming.state(), existing)) {
      return incoming.delete() ? ApplyOutcome.SOFT_DELETED : ApplyOutcome.UPSERTED;
    }
    return incoming.state().snapshotRead() && !existing.snapshotRead()
        ? ApplyOutcome.SKIPPED_SNAPSHOT_BEHIND_LIVE
        : ApplyOutcome.SKIPPED_DUPLICATE_LSN;
  }

  private static boolean isAfter(SilverState incoming, SilverState existing) {
    if (incoming.snapshotRead() == existing.snapshotRead()) {
      return incoming.sourceLsn() > existing.sourceLsn();
    }
    // Equal commit LSNs: the live event is in the next transaction, after the read.
    return existing.snapshotRead()
        ? incoming.commitLsn() >= existing.commitLsn()
        : incoming.commitLsn() > existing.commitLsn();
  }
}
