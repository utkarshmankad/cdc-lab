package com.cdclab.sink.lakehouse;

import java.util.Objects;
import org.apache.iceberg.catalog.TableIdentifier;

/** What the bootstrap did with one table. */
public sealed interface TableOutcome {

  /**
   * The table concerned.
   *
   * @return its identifier
   */
  TableIdentifier identifier();

  /**
   * The table did not exist and was created.
   *
   * @param identifier the table
   */
  record Created(TableIdentifier identifier) implements TableOutcome {
    /** Rejects a null identifier. */
    public Created {
      Objects.requireNonNull(identifier, "identifier");
    }
  }

  /**
   * The table already existed and matched its definition.
   *
   * @param identifier the table
   */
  record AlreadyPresent(TableIdentifier identifier) implements TableOutcome {
    /** Rejects a null identifier. */
    public AlreadyPresent {
      Objects.requireNonNull(identifier, "identifier");
    }
  }
}
