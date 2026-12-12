package com.cdclab.sink.silver;

import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Reduces the events of one table in a micro-batch to the last event per primary key (architecture
 * section 4.2, rule 1). Events are compared by {@link SilverLsnGuard}, so a batch leaves the same
 * row as its events would one by one.
 */
public final class BatchCoalescer {

  private BatchCoalescer() {}

  /**
   * Coalesces events in arrival order.
   *
   * @param changes events of one table
   * @return the surviving change per key, and the events that were stale on arrival
   */
  public static Coalesced coalesce(List<SilverChange> changes) {
    Map<Object, SilverChange> latest = new LinkedHashMap<>();
    Map<ApplyOutcome, Long> skipped = new EnumMap<>(ApplyOutcome.class);
    for (SilverChange change : changes) {
      SilverChange current = latest.get(change.key());
      ApplyOutcome outcome =
          SilverLsnGuard.decide(change, current == null ? null : current.state());
      if (outcome.applied()) {
        latest.put(change.key(), change);
      } else {
        skipped.merge(outcome, 1L, Long::sum);
      }
    }
    return new Coalesced(List.copyOf(latest.values()), skipped);
  }

  /**
   * The result of coalescing.
   *
   * @param survivors one change per primary key
   * @param skipped events dropped as duplicates or stale snapshot reads, per outcome; events
   *     replaced by a newer one in the same batch are not counted
   */
  public record Coalesced(List<SilverChange> survivors, Map<ApplyOutcome, Long> skipped) {

    /** Copies the collections. */
    public Coalesced {
      survivors = List.copyOf(Objects.requireNonNull(survivors, "survivors"));
      skipped = Map.copyOf(Objects.requireNonNull(skipped, "skipped"));
    }
  }
}
