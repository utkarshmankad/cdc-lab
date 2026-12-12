package com.cdclab.sink.lakehouse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class LakehouseBootstrapTest {

  private static final TableIdentifier PRODUCTS =
      TableIdentifier.of(LakehouseTables.SILVER, "products");

  private InMemoryCatalog catalog;

  @BeforeEach
  void openCatalog() {
    catalog = new InMemoryCatalog();
    catalog.initialize("test", Map.of());
  }

  @AfterEach
  void closeCatalog() throws IOException {
    catalog.close();
  }

  @Test
  void firstRunCreatesEveryTableWithItsExactLayout() {
    BootstrapReport report = new LakehouseBootstrap().bootstrap(catalog);

    assertThat(report.created()).hasSize(10);
    assertThat(report.alreadyPresent()).isEmpty();
    assertThat(catalog.listNamespaces())
        .containsExactlyInAnyOrder(LakehouseTables.BRONZE, LakehouseTables.SILVER);
    for (TableDefinition definition : LakehouseTables.all()) {
      Table table = catalog.loadTable(definition.identifier());
      assertThat(table.schema().sameSchema(definition.schema()))
          .as(definition.identifier().toString())
          .isTrue();
      assertThat(table.spec().compatibleWith(definition.spec())).isTrue();
      assertThat(LakehouseBootstrap.verify(table, definition)).isEmpty();
    }
  }

  @Test
  void tablesFromBeforeTheMetadataLimitGetIt() {
    new LakehouseBootstrap().bootstrap(catalog);
    TableIdentifier id = LakehouseTables.all().getFirst().identifier();
    var update = catalog.loadTable(id).updateProperties();
    LakehouseTables.METADATA_PROPERTIES.keySet().forEach(update::remove);
    update.commit();

    new LakehouseBootstrap().bootstrap(catalog);

    assertThat(catalog.loadTable(id).properties())
        .containsAllEntriesOf(LakehouseTables.METADATA_PROPERTIES);
  }

  @Test
  void secondRunIsANoOpThatVerifiesEveryTable() {
    new LakehouseBootstrap().bootstrap(catalog);
    Map<TableIdentifier, String> metadataBefore = metadataLocations();

    BootstrapReport report = new LakehouseBootstrap().bootstrap(catalog);

    assertThat(report.created()).isEmpty();
    assertThat(report.alreadyPresent()).hasSize(10);
    assertThat(metadataLocations()).isEqualTo(metadataBefore);
  }

  @Test
  void additiveSchemaEvolutionIsAccepted() {
    new LakehouseBootstrap().bootstrap(catalog);
    catalog
        .loadTable(PRODUCTS)
        .updateSchema()
        .addColumn("category", Types.StringType.get())
        .commit();

    BootstrapReport report = new LakehouseBootstrap().bootstrap(catalog);

    assertThat(report.alreadyPresent()).contains(PRODUCTS);
    assertThat(catalog.loadTable(PRODUCTS).schema().findField("category").fieldId())
        .isEqualTo(LakehouseTables.get(PRODUCTS).schema().highestFieldId() + 1);
  }

  @Test
  void driftedColumnsAreReported() {
    TableDefinition expected = LakehouseTables.get(PRODUCTS);
    new LakehouseBootstrap(List.of(expected)).bootstrap(catalog);
    catalog
        .loadTable(PRODUCTS)
        .updateSchema()
        .deleteColumn("description")
        .renameColumn("sku", "stock_keeping_unit")
        .updateColumn("stock_qty", Types.LongType.get())
        .makeColumnOptional("source_lsn")
        .commit();

    assertThatThrownBy(() -> new LakehouseBootstrap(List.of(expected)).bootstrap(catalog))
        .isInstanceOfSatisfying(
            LakehouseLayoutException.class,
            drift ->
                assertThat(drift.problems())
                    .containsExactlyInAnyOrder(
                        "retail_silver.products: column 4:description string optional is missing",
                        "retail_silver.products: column 2:sku string optional is"
                            + " 2:stock_keeping_unit string optional",
                        "retail_silver.products: column 7:stock_qty int optional is"
                            + " 7:stock_qty long optional",
                        "retail_silver.products: column 11:source_lsn long required is"
                            + " 11:source_lsn long optional"))
        .hasMessageStartingWith("lakehouse layout drift: retail_silver.products: column");
  }

  @Test
  void identifierPartitionPropertyAndFormatDriftAreReported() {
    TableDefinition expected = LakehouseTables.get(PRODUCTS);
    Schema withoutIdentifier = new Schema(expected.schema().columns());
    Map<String, String> properties = new HashMap<>(expected.properties());
    properties.put("format-version", "1");
    properties.put("write.parquet.compression-codec", "snappy");
    properties.remove("write.merge.mode");
    catalog.createNamespace(LakehouseTables.SILVER);
    catalog.createTable(
        PRODUCTS,
        withoutIdentifier,
        PartitionSpec.builderFor(withoutIdentifier).bucket("product_id", 16).build(),
        properties);

    assertThatThrownBy(() -> new LakehouseBootstrap(List.of(expected)).bootstrap(catalog))
        .isInstanceOfSatisfying(
            LakehouseLayoutException.class,
            drift -> {
              assertThat(drift.problems()).hasSize(5);
              assertThat(drift.problems())
                  .anyMatch(p -> p.contains("identifier field IDs are [], expected [1]"))
                  .anyMatch(p -> p.contains("partition spec is"))
                  .anyMatch(p -> p.contains("format version is 1, expected 2"))
                  .anyMatch(p ->
                      p.contains(
                          "property write.parquet.compression-codec is snappy, expected zstd"))
                  .anyMatch(
                      p -> p.contains("property write.merge.mode is null, expected merge-on-read"));
            });
  }

  @Test
  void aTableWithoutOperationsIsVerifiedWithoutTheFormatCheck() {
    TableDefinition expected = LakehouseTables.get(PRODUCTS);
    new LakehouseBootstrap(List.of(expected)).bootstrap(catalog);
    Table real = catalog.loadTable(PRODUCTS);
    Table plain =
        (Table)
            Proxy.newProxyInstance(
                Table.class.getClassLoader(),
                new Class<?>[] {Table.class},
                (proxy, method, args) -> method.invoke(real, args));

    assertThat(LakehouseBootstrap.verify(plain, expected)).isEmpty();
  }

  @Test
  void concurrentlyCreatedNamespacesAndTablesAreVerifiedNotFailed() {
    new LakehouseBootstrap().bootstrap(catalog);
    AtomicBoolean pretendMissing = new AtomicBoolean(true);
    RacingCatalog racing = new RacingCatalog(catalog, pretendMissing);

    BootstrapReport report = new LakehouseBootstrap().bootstrap(racing);

    assertThat(report.created()).isEmpty();
    assertThat(report.alreadyPresent()).hasSize(10);
    assertThat(racing.createNamespaceCalls).isEqualTo(2);
    assertThat(racing.createTableCalls).isEqualTo(10);
  }

  @Test
  void reportAndOutcomesRejectNullsAndAreImmutable() {
    TableIdentifier table = TableIdentifier.of(Namespace.of("ns"), "t");
    BootstrapReport report =
        new BootstrapReport(
            List.of(new TableOutcome.Created(table), new TableOutcome.AlreadyPresent(table)));
    assertThat(report.created()).containsExactly(table);
    assertThat(report.alreadyPresent()).containsExactly(table);
    assertThatThrownBy(() -> report.outcomes().clear())
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> new BootstrapReport(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new TableOutcome.Created(null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new TableOutcome.AlreadyPresent(null))
        .isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new LakehouseBootstrap(null)).isInstanceOf(NullPointerException.class);
    assertThatThrownBy(() -> new LakehouseBootstrap().bootstrap((InMemoryCatalog) null))
        .isInstanceOf(NullPointerException.class);
  }

  @Test
  void aLayoutExceptionNeedsAtLeastOneProblem() {
    assertThatThrownBy(() -> new LakehouseLayoutException(List.of()))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new LakehouseLayoutException(null))
        .isInstanceOf(NullPointerException.class);
    LakehouseLayoutException drift = new LakehouseLayoutException(List.of("a", "b"));
    assertThat(drift).hasMessage("lakehouse layout drift: a; b");
    assertThat(drift.problems()).containsExactly("a", "b");
  }

  private Map<TableIdentifier, String> metadataLocations() {
    Map<TableIdentifier, String> locations = new HashMap<>();
    for (TableDefinition definition : LakehouseTables.all()) {
      Table table = catalog.loadTable(definition.identifier());
      locations.put(
          definition.identifier(),
          ((org.apache.iceberg.HasTableOperations) table)
              .operations()
              .current()
              .metadataFileLocation());
    }
    return locations;
  }

  /**
   * Answers "missing" for namespaces and tables that exist, the way a concurrent bootstrap looks
   * between the existence check and the create call.
   */
  private static final class RacingCatalog extends InMemoryCatalog {
    private final InMemoryCatalog delegate;
    private final AtomicBoolean pretendMissing;
    private int createNamespaceCalls;
    private int createTableCalls;

    RacingCatalog(InMemoryCatalog delegate, AtomicBoolean pretendMissing) {
      this.delegate = delegate;
      this.pretendMissing = pretendMissing;
    }

    @Override
    public boolean namespaceExists(Namespace namespace) {
      return !pretendMissing.get() && delegate.namespaceExists(namespace);
    }

    @Override
    public void createNamespace(Namespace namespace, Map<String, String> metadata) {
      createNamespaceCalls++;
      delegate.createNamespace(namespace, metadata);
    }

    @Override
    public boolean tableExists(TableIdentifier identifier) {
      return !pretendMissing.get() && delegate.tableExists(identifier);
    }

    @Override
    public Table createTable(
        TableIdentifier identifier,
        Schema schema,
        PartitionSpec spec,
        Map<String, String> properties) {
      createTableCalls++;
      return delegate.createTable(identifier, schema, spec, properties);
    }

    @Override
    public Table loadTable(TableIdentifier identifier) {
      return delegate.loadTable(identifier);
    }
  }
}
