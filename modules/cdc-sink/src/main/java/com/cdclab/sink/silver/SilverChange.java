package com.cdclab.sink.silver;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * One change event mapped to the types of its Silver table.
 *
 * @param key primary-key value
 * @param sourceLsn WAL position of the event
 * @param commitLsn end of the last transaction that was streamed before the event
 * @param sourceOp {@code c}, {@code u}, {@code d} or {@code r}
 * @param sourceTsMs source timestamp, epoch milliseconds
 * @param domain domain column values by name, including the primary key
 */
public record SilverChange(
    Object key,
    long sourceLsn,
    long commitLsn,
    String sourceOp,
    long sourceTsMs,
    Map<String, Object> domain) {

  /** Validates the components and copies the values (which may be {@code null}). */
  public SilverChange {
    Objects.requireNonNull(key, "key");
    Objects.requireNonNull(sourceOp, "sourceOp");
    domain = Collections.unmodifiableMap(new LinkedHashMap<>(domain));
  }

  /**
   * Whether the event deletes the row.
   *
   * @return {@code true} for {@code d}
   */
  public boolean delete() {
    return SilverLsnGuard.DELETE.equals(sourceOp);
  }

  /**
   * The guard state Silver holds once this change is applied.
   *
   * @return LSNs and operation
   */
  public SilverState state() {
    return new SilverState(sourceLsn, commitLsn, sourceOp);
  }
}
