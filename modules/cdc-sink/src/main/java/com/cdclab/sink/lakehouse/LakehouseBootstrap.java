package com.cdclab.sink.lakehouse;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.types.Types;

/**
 * Idempotently creates the lakehouse namespaces and tables of {@link LakehouseTables} (plan.md
 * M04.3).
 *
 * <p>Missing namespaces and tables are created. Existing tables are verified instead of changed:
 * every expected column must still exist with the same field ID, name, type and nullability; the
 * identifier fields, partition spec, format version and table properties must match. Additional
 * columns (added later through {@code UpdateSchema}, expand-and-contract) are allowed. Any other
 * difference fails with {@link LakehouseLayoutException}, because silently writing to a drifted
 * table would corrupt the LSN guard's assumptions.
 */
public final class LakehouseBootstrap {

  private final List<TableDefinition> definitions;

  /** Bootstraps the full layout of {@link LakehouseTables#all()}. */
  public LakehouseBootstrap() {
    this(LakehouseTables.all());
  }

  /**
   * Bootstraps the given definitions.
   *
   * @param definitions tables to create or verify, in order
   */
  public LakehouseBootstrap(List<TableDefinition> definitions) {
    this.definitions = List.copyOf(Objects.requireNonNull(definitions, "definitions"));
  }

  /**
   * Creates what is missing and verifies what exists.
   *
   * @param catalog an Iceberg catalog that also manages namespaces (for example the REST catalog)
   * @param <C> catalog type
   * @return one outcome per table, in definition order
   * @throws LakehouseLayoutException if an existing table differs from its definition
   */
  public <C extends Catalog & SupportsNamespaces> BootstrapReport bootstrap(C catalog) {
    Objects.requireNonNull(catalog, "catalog");
    definitions.stream()
        .map(definition -> definition.identifier().namespace())
        .distinct()
        .forEach(namespace -> ensureNamespace(catalog, namespace));

    List<TableOutcome> outcomes = new ArrayList<>();
    List<String> problems = new ArrayList<>();
    for (TableDefinition definition : definitions) {
      TableOutcome outcome = ensureTable(catalog, definition);
      outcomes.add(outcome);
      if (outcome instanceof TableOutcome.AlreadyPresent) {
        Table table = catalog.loadTable(definition.identifier());
        boundMetadata(table);
        problems.addAll(verify(table, definition));
      }
    }
    if (!problems.isEmpty()) {
      throw new LakehouseLayoutException(problems);
    }
    return new BootstrapReport(outcomes);
  }

  private static void ensureNamespace(SupportsNamespaces catalog, Namespace namespace) {
    if (catalog.namespaceExists(namespace)) {
      return;
    }
    try {
      catalog.createNamespace(namespace);
    } catch (AlreadyExistsException raced) {
      // Created concurrently by another bootstrap: the namespace exists, which is the goal.
    }
  }

  private static TableOutcome ensureTable(Catalog catalog, TableDefinition definition) {
    TableIdentifier identifier = definition.identifier();
    if (catalog.tableExists(identifier)) {
      return new TableOutcome.AlreadyPresent(identifier);
    }
    try {
      catalog.createTable(
          identifier, definition.schema(), definition.spec(), definition.properties());
      return new TableOutcome.Created(identifier);
    } catch (AlreadyExistsException raced) {
      // Created concurrently by another bootstrap: verify it like any existing table.
      return new TableOutcome.AlreadyPresent(identifier);
    }
  }

  /** Sets the metadata properties on a table that was created before they were introduced. */
  private static void boundMetadata(Table table) {
    Map<String, String> wanted = LakehouseTables.METADATA_PROPERTIES;
    if (!table.properties().entrySet().containsAll(wanted.entrySet())) {
      var update = table.updateProperties();
      wanted.forEach(update::set);
      update.commit();
    }
  }

  /**
   * Lists every difference between an existing table and its definition.
   *
   * @param table the table as loaded from the catalog
   * @param definition the expected layout
   * @return human-readable problems; empty when the table matches
   */
  static List<String> verify(Table table, TableDefinition definition) {
    String name = definition.identifier().toString();
    List<String> problems = new ArrayList<>();
    Schema actual = table.schema();
    for (Types.NestedField expected : definition.schema().columns()) {
      Types.NestedField found = actual.findField(expected.fieldId());
      if (found == null) {
        problems.add(name + ": column " + describe(expected) + " is missing");
      } else if (!found.name().equals(expected.name())
          || !found.type().equals(expected.type())
          || found.isOptional() != expected.isOptional()) {
        problems.add(name + ": column " + describe(expected) + " is " + describe(found));
      }
    }
    Set<Integer> expectedIdentifiers = definition.schema().identifierFieldIds();
    if (!actual.identifierFieldIds().equals(expectedIdentifiers)) {
      problems.add(
          name
              + ": identifier field IDs are "
              + actual.identifierFieldIds()
              + ", expected "
              + expectedIdentifiers);
    }
    PartitionSpec spec = table.spec();
    if (!spec.compatibleWith(definition.spec())) {
      problems.add(name + ": partition spec is " + spec + ", expected " + definition.spec());
    }
    if (table instanceof HasTableOperations withOperations) {
      int version = withOperations.operations().current().formatVersion();
      if (version != 2) {
        problems.add(name + ": format version is " + version + ", expected 2");
      }
    }
    for (Map.Entry<String, String> property : definition.properties().entrySet()) {
      if ("format-version".equals(property.getKey())) {
        continue;
      }
      String value = table.properties().get(property.getKey());
      if (!property.getValue().equals(value)) {
        problems.add(
            name
                + ": property "
                + property.getKey()
                + " is "
                + value
                + ", expected "
                + property.getValue());
      }
    }
    return problems;
  }

  private static String describe(Types.NestedField field) {
    return field.fieldId()
        + ":"
        + field.name()
        + " "
        + field.type()
        + (field.isOptional() ? " optional" : " required");
  }
}
