package com.cdclab.sink.silver;

import com.cdclab.sink.lakehouse.LakehouseTables;
import com.cdclab.sink.maintenance.RowRelocation;
import java.time.OffsetDateTime;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;

/** The LSN guard over maps. Every table has the products schema unless a test changes it. */
public final class InMemorySilverWriter implements SilverWriter {

  private final Map<String, Map<Object, SilverChange>> tables = new HashMap<>();

  /** The schema of every table. */
  public Schema schema =
      LakehouseTables.get(TableIdentifier.of(LakehouseTables.SILVER, "products")).schema();

  /** How many of the next calls to {@link #apply} fail. */
  public int failures;

  /**
   * The current rows of a table.
   *
   * @param table source table name
   * @return last applied change per key
   */
  public Map<Object, SilverChange> rows(String table) {
    return tables.getOrDefault(table, Map.of());
  }

  @Override
  public Schema schema(TableIdentifier table) {
    return schema;
  }

  @Override
  public SilverResult apply(
      TableIdentifier table, List<SilverChange> changes, OffsetDateTime updatedAt) {
    if (failures > 0) {
      failures--;
      throw new IllegalStateException("silver unavailable");
    }
    Map<Object, SilverChange> rows = tables.computeIfAbsent(table.name(), t -> new HashMap<>());
    BatchCoalescer.Coalesced batch = BatchCoalescer.coalesce(changes);
    Map<ApplyOutcome, Long> outcomes = new EnumMap<>(ApplyOutcome.class);
    outcomes.putAll(batch.skipped());
    Set<Object> applied = new HashSet<>();
    for (SilverChange change : batch.survivors()) {
      SilverChange old = rows.get(change.key());
      ApplyOutcome outcome = SilverLsnGuard.decide(change, old == null ? null : old.state());
      outcomes.merge(outcome, 1L, Long::sum);
      if (outcome.applied()) {
        rows.put(change.key(), change);
        applied.add(change.key());
      }
    }
    return new SilverResult(outcomes, applied);
  }

  @Override
  public RowRelocation relocation(TableIdentifier tableId, Table table) {
    return RowRelocation.NONE;
  }
}
