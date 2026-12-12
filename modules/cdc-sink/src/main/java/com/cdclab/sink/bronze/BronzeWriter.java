package com.cdclab.sink.bronze;

import java.time.OffsetDateTime;
import java.util.List;
import org.apache.iceberg.catalog.TableIdentifier;

/** Appends envelopes to one Bronze table in a single Iceberg commit. */
@FunctionalInterface
public interface BronzeWriter {

  /**
   * Appends the rows and commits; on return the rows are durable in the table.
   *
   * @param table the Bronze table
   * @param rows rows to append, at least one
   * @param ingestTs the batch ingestion time written to every row
   * @throws RuntimeException if the data files cannot be written or the commit fails; nothing is
   *     committed in that case
   */
  void append(TableIdentifier table, List<CdcEnvelope> rows, OffsetDateTime ingestTs);
}
