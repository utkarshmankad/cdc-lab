package com.cdclab.sink.silver;

import java.util.Locale;

/** What happened to a change event at the Silver layer (design.md, "Silver LSN Guard Outcomes"). */
public enum ApplyOutcome {
  /** The row was written with {@code is_deleted = false}. */
  UPSERTED,
  /** The row was written with {@code is_deleted = true}. */
  SOFT_DELETED,
  /** Silver already covers this LSN: a replayed, duplicate or older event. */
  SKIPPED_DUPLICATE_LSN,
  /** A snapshot read at or below the LSN of a live write (Decision D16). */
  SKIPPED_SNAPSHOT_BEHIND_LIVE,
  /** The event was a poison pill and went to {@code cdc.dlq}. */
  DLQ_ROUTED;

  /**
   * The {@code outcome} label value.
   *
   * @return the lower-case name
   */
  public String label() {
    return name().toLowerCase(Locale.ROOT);
  }

  /**
   * Whether the event changed Silver.
   *
   * @return {@code true} for upserts and soft deletes
   */
  public boolean applied() {
    return this == UPSERTED || this == SOFT_DELETED;
  }
}
