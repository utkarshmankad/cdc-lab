package com.cdclab.sink.lakehouse;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;

/**
 * The Iceberg v2 lakehouse layout of database.md section 3: five append-only Bronze tables and five
 * LSN-guarded Silver tables.
 *
 * <p>Field IDs are assigned explicitly and sequentially (1..n in declaration order), which is the
 * order Iceberg itself assigns on table creation, so the IDs below are the IDs the catalog stores.
 * Later columns (for example {@code products.category} in Schema Evolution Experiment #3) are added
 * with {@code UpdateSchema} and receive the next free ID; existing IDs never change.
 */
public final class LakehouseTables {

  /** Bronze namespace: raw, append-only CDC envelopes. */
  public static final Namespace BRONZE = Namespace.of("retail_bronze");

  /** Silver namespace: deduplicated current state, LSN-guarded, soft deletes. */
  public static final Namespace SILVER = Namespace.of("retail_silver");

  /**
   * Properties that bound the table metadata: the catalog deletes all but the newest metadata
   * files. Iceberg keeps every one by default. They do not change the layout, so the bootstrap sets
   * them on existing tables.
   */
  public static final Map<String, String> METADATA_PROPERTIES =
      Map.of(
          "write.metadata.delete-after-commit.enabled", "true",
          "write.metadata.previous-versions-max", "20");

  /** Properties every lakehouse table carries (database.md section 3). */
  public static final Map<String, String> COMMON_PROPERTIES =
      Map.of(
          "format-version",
          "2",
          "write.format.default",
          "parquet",
          "write.parquet.compression-codec",
          "zstd",
          "write.metadata.delete-after-commit.enabled",
          METADATA_PROPERTIES.get("write.metadata.delete-after-commit.enabled"),
          "write.metadata.previous-versions-max",
          METADATA_PROPERTIES.get("write.metadata.previous-versions-max"));

  /** Additional Silver properties: Iceberg v2 merge-on-read row-level changes. */
  public static final Map<String, String> SILVER_PROPERTIES =
      Map.of(
          "write.delete.mode", "merge-on-read",
          "write.update.mode", "merge-on-read",
          "write.merge.mode", "merge-on-read");

  /** The operational table whose events measure liveness. */
  public static final String HEARTBEAT = "cdc_heartbeat";

  /** Source tables captured by Debezium, in their Bronze and Silver order. */
  public static final List<String> SOURCE_TABLES =
      List.of("products", "orders", "order_items", "price_changes", HEARTBEAT);

  /** CDC guard and soft-delete columns of every Silver table, set by the sink. */
  public static final Set<String> GUARD_COLUMNS =
      Set.of(
          "source_lsn",
          "source_commit_lsn",
          "source_op",
          "source_ts_ms",
          "is_snapshot",
          "is_deleted",
          "deleted_at",
          "silver_updated_at");

  private static final List<TableDefinition> ALL = buildAll();

  private LakehouseTables() {}

  /**
   * Every lakehouse table: Bronze then Silver, each in {@link #SOURCE_TABLES} order.
   *
   * @return an immutable list of ten table definitions
   */
  public static List<TableDefinition> all() {
    return List.copyOf(ALL);
  }

  /**
   * Looks a table up by its identifier.
   *
   * @param identifier namespace-qualified table name
   * @return the definition
   * @throws IllegalArgumentException if the table is not part of the lakehouse layout
   */
  public static TableDefinition get(TableIdentifier identifier) {
    Objects.requireNonNull(identifier, "identifier");
    return ALL.stream()
        .filter(definition -> definition.identifier().equals(identifier))
        .findFirst()
        .orElseThrow(() -> new IllegalArgumentException("not a lakehouse table: " + identifier));
  }

  private static List<TableDefinition> buildAll() {
    List<TableDefinition> tables = new ArrayList<>();
    for (String source : SOURCE_TABLES) {
      tables.add(bronze(source));
    }
    tables.add(silverProducts());
    tables.add(silverOrders());
    tables.add(silverOrderItems());
    tables.add(silverPriceChanges());
    tables.add(silverHeartbeat());
    return List.copyOf(tables);
  }

  private static TableDefinition bronze(String source) {
    Schema schema =
        new Columns()
            .required("event_id", Types.StringType.get())
            .required("record_key", Types.StringType.get())
            .required("source_op", Types.StringType.get())
            .required("source_lsn", Types.LongType.get())
            .optional("source_tx_id", Types.LongType.get())
            .required("source_ts_ms", Types.LongType.get())
            .required("is_snapshot", Types.BooleanType.get())
            .required("kafka_topic", Types.StringType.get())
            .required("kafka_partition", Types.IntegerType.get())
            .required("kafka_offset", Types.LongType.get())
            .optional("before_json", Types.StringType.get())
            .optional("after_json", Types.StringType.get())
            .required("ingest_ts", Types.TimestampType.withZone())
            .schema(null);
    PartitionSpec spec = PartitionSpec.builderFor(schema).day("ingest_ts").build();
    return new TableDefinition(
        TableIdentifier.of(BRONZE, source + "_raw"), schema, spec, COMMON_PROPERTIES);
  }

  private static TableDefinition silverProducts() {
    Schema schema =
        withGuardColumns(
                new Columns()
                    .required("product_id", Types.StringType.get())
                    .optional("sku", Types.StringType.get())
                    .optional("name", Types.StringType.get())
                    .optional("description", Types.StringType.get())
                    .optional("price_cents", Types.LongType.get())
                    .optional("currency", Types.StringType.get())
                    .optional("stock_qty", Types.IntegerType.get())
                    .optional("is_active", Types.BooleanType.get())
                    .optional("created_at", Types.TimestampType.withZone())
                    .optional("updated_at", Types.TimestampType.withZone()))
            .schema("product_id");
    return silver("products", schema, PartitionSpec.builderFor(schema).bucket("product_id", 4));
  }

  private static TableDefinition silverOrders() {
    Schema schema =
        withGuardColumns(
                new Columns()
                    .required("order_id", Types.StringType.get())
                    .optional("customer_ref", Types.StringType.get())
                    .optional("status", Types.StringType.get())
                    .optional("total_cents", Types.LongType.get())
                    .optional("currency", Types.StringType.get())
                    .optional("created_at", Types.TimestampType.withZone())
                    .optional("updated_at", Types.TimestampType.withZone()))
            .schema("order_id");
    return silver("orders", schema, PartitionSpec.builderFor(schema).day("created_at"));
  }

  private static TableDefinition silverOrderItems() {
    Schema schema =
        withGuardColumns(
                new Columns()
                    .required("order_item_id", Types.StringType.get())
                    .optional("order_id", Types.StringType.get())
                    .optional("product_id", Types.StringType.get())
                    .optional("quantity", Types.IntegerType.get())
                    .optional("unit_price_cents", Types.LongType.get())
                    .optional("created_at", Types.TimestampType.withZone())
                    .optional("updated_at", Types.TimestampType.withZone()))
            .schema("order_item_id");
    return silver("order_items", schema, PartitionSpec.builderFor(schema).bucket("order_id", 8));
  }

  private static TableDefinition silverPriceChanges() {
    Schema schema =
        withGuardColumns(
                new Columns()
                    .required("price_change_id", Types.StringType.get())
                    .optional("product_id", Types.StringType.get())
                    .optional("old_price_cents", Types.LongType.get())
                    .optional("new_price_cents", Types.LongType.get())
                    .optional("reason", Types.StringType.get())
                    .optional("changed_by", Types.StringType.get())
                    .optional("changed_at", Types.TimestampType.withZone()))
            .schema("price_change_id");
    return silver("price_changes", schema, PartitionSpec.builderFor(schema).day("changed_at"));
  }

  private static TableDefinition silverHeartbeat() {
    Schema schema =
        withGuardColumns(
                new Columns()
                    .required("id", Types.IntegerType.get())
                    .optional("ts", Types.TimestampType.withZone())
                    .optional("seq", Types.LongType.get()))
            .schema("id");
    return silver(HEARTBEAT, schema, PartitionSpec.builderFor(schema));
  }

  /** Common CDC guard and soft-delete columns of every Silver table (database.md section 3.2). */
  private static Columns withGuardColumns(Columns columns) {
    return columns
        .required("source_lsn", Types.LongType.get())
        .required("source_commit_lsn", Types.LongType.get())
        .required("source_op", Types.StringType.get())
        .required("source_ts_ms", Types.LongType.get())
        .required("is_snapshot", Types.BooleanType.get())
        .required("is_deleted", Types.BooleanType.get())
        .optional("deleted_at", Types.TimestampType.withZone())
        .required("silver_updated_at", Types.TimestampType.withZone());
  }

  private static TableDefinition silver(
      String name, Schema schema, PartitionSpec.Builder partitioning) {
    Map<String, String> properties = new java.util.HashMap<>(COMMON_PROPERTIES);
    properties.putAll(SILVER_PROPERTIES);
    return new TableDefinition(
        TableIdentifier.of(SILVER, name), schema, partitioning.build(), Map.copyOf(properties));
  }

  /** Collects columns with sequential field IDs starting at 1. */
  private static final class Columns {
    private final List<Types.NestedField> fields = new ArrayList<>();

    Columns required(String name, Type type) {
      fields.add(Types.NestedField.required(fields.size() + 1, name, type));
      return this;
    }

    Columns optional(String name, Type type) {
      fields.add(Types.NestedField.optional(fields.size() + 1, name, type));
      return this;
    }

    Schema schema(String identifierColumn) {
      if (identifierColumn == null) {
        return new Schema(fields);
      }
      int identifierId =
          fields.stream()
              .filter(field -> field.name().equals(identifierColumn))
              .findFirst()
              .orElseThrow()
              .fieldId();
      return new Schema(fields, Set.of(identifierId));
    }
  }
}
