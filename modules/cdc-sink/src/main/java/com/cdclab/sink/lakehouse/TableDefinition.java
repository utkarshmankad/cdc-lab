package com.cdclab.sink.lakehouse;

import java.util.Map;
import java.util.Objects;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;

/**
 * One lakehouse table as the bootstrap creates it.
 *
 * @param identifier namespace-qualified table name
 * @param schema schema with explicit field IDs and, for Silver, the primary-key identifier field
 * @param spec partition spec bound to {@code schema}
 * @param properties table properties set at creation
 */
public record TableDefinition(
    TableIdentifier identifier, Schema schema, PartitionSpec spec, Map<String, String> properties) {

  /** Validates the components and copies the properties. */
  public TableDefinition {
    Objects.requireNonNull(identifier, "identifier");
    Objects.requireNonNull(schema, "schema");
    Objects.requireNonNull(spec, "spec");
    properties = Map.copyOf(Objects.requireNonNull(properties, "properties"));
  }
}
