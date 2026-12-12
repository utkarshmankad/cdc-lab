package com.cdclab.sink.silver;

import com.cdclab.sink.maintenance.RowRelocation;
import java.time.OffsetDateTime;
import java.util.List;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;

/** Applies change events to Silver tables under the LSN guard. */
public interface SilverWriter {

  /**
   * The schema a table has now, so that columns added by {@code UpdateSchema} are picked up without
   * a restart.
   *
   * @param table the Silver table
   * @return its current schema
   */
  Schema schema(TableIdentifier table);

  /**
   * Applies the events of one micro-batch in a single Iceberg commit; without any applicable event
   * nothing is committed. On return the changes are durable.
   *
   * @param table the Silver table
   * @param changes events in arrival order
   * @param updatedAt value of {@code silver_updated_at}
   * @return what happened to the events
   * @throws RuntimeException if nothing was committed, or if the outcome of the commit is unknown;
   *     applying the same events again is safe in both cases
   */
  SilverResult apply(TableIdentifier table, List<SilverChange> changes, OffsetDateTime updatedAt);

  /**
   * Prepares for a rewrite that moves rows to other files without changing them.
   *
   * @param tableId the Silver table
   * @param table the table at the snapshot that is about to be rewritten
   * @return must be told about every row the rewrite moves, and about its commit
   */
  RowRelocation relocation(TableIdentifier tableId, Table table);
}
