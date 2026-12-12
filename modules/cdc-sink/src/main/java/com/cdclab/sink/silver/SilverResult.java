package com.cdclab.sink.silver;

import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * The outcome of applying one micro-batch to one Silver table.
 *
 * @param outcomes events per outcome; events replaced by a newer one in the same batch are not
 *     counted
 * @param appliedKeys primary keys whose row was written
 */
public record SilverResult(Map<ApplyOutcome, Long> outcomes, Set<Object> appliedKeys) {

  /** Copies the collections. */
  public SilverResult {
    outcomes = Map.copyOf(Objects.requireNonNull(outcomes, "outcomes"));
    appliedKeys = Set.copyOf(Objects.requireNonNull(appliedKeys, "appliedKeys"));
  }

  /**
   * Whether the batch changed the table.
   *
   * @return {@code true} if a snapshot was committed
   */
  public boolean committed() {
    return !appliedKeys.isEmpty();
  }
}
