package com.cdclab.sink.lakehouse;

import java.util.List;
import java.util.Objects;
import org.apache.iceberg.catalog.TableIdentifier;

/**
 * Result of one bootstrap run.
 *
 * @param outcomes one outcome per table, in definition order
 */
public record BootstrapReport(List<TableOutcome> outcomes) {

  /** Copies the outcomes. */
  public BootstrapReport {
    outcomes = List.copyOf(Objects.requireNonNull(outcomes, "outcomes"));
  }

  /**
   * Tables this run created.
   *
   * @return their identifiers, in definition order
   */
  public List<TableIdentifier> created() {
    return outcomes.stream()
        .filter(TableOutcome.Created.class::isInstance)
        .map(TableOutcome::identifier)
        .toList();
  }

  /**
   * Tables that already existed and were verified.
   *
   * @return their identifiers, in definition order
   */
  public List<TableIdentifier> alreadyPresent() {
    return outcomes.stream()
        .filter(TableOutcome.AlreadyPresent.class::isInstance)
        .map(TableOutcome::identifier)
        .toList();
  }
}
