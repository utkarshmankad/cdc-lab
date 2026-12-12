package com.cdclab.sink.lakehouse;

import java.util.List;
import java.util.Objects;

/** An existing lakehouse table differs from its definition in {@link LakehouseTables}. */
public final class LakehouseLayoutException extends IllegalStateException {

  private static final long serialVersionUID = 1L;

  /** The differences found, as an array so the exception stays serializable. */
  private final String[] problems;

  /**
   * Creates the exception.
   *
   * @param problems every difference found, at least one
   */
  public LakehouseLayoutException(List<String> problems) {
    super(message(problems));
    this.problems = problems.toArray(String[]::new);
  }

  /**
   * The differences found.
   *
   * @return an unmodifiable list
   */
  public List<String> problems() {
    return List.of(problems);
  }

  private static String message(List<String> problems) {
    Objects.requireNonNull(problems, "problems");
    if (problems.isEmpty()) {
      throw new IllegalArgumentException("a layout exception needs at least one problem");
    }
    return "lakehouse layout drift: " + String.join("; ", problems);
  }
}
