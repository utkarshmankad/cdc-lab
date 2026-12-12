package com.cdclab.sink.lakehouse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

class LakehouseTablesTest {

  private static final List<String> GUARD_COLUMNS =
      List.of(
          "source_lsn",
          "source_commit_lsn",
          "source_op",
          "source_ts_ms",
          "is_snapshot",
          "is_deleted",
          "deleted_at",
          "silver_updated_at");

  @Test
  void layoutHasFiveBronzeAndFiveSilverTablesInSourceOrder() {
    assertThat(LakehouseTables.all())
        .extracting(definition -> definition.identifier().toString())
        .containsExactly(
            "retail_bronze.products_raw",
            "retail_bronze.orders_raw",
            "retail_bronze.order_items_raw",
            "retail_bronze.price_changes_raw",
            "retail_bronze.cdc_heartbeat_raw",
            "retail_silver.products",
            "retail_silver.orders",
            "retail_silver.order_items",
            "retail_silver.price_changes",
            "retail_silver.cdc_heartbeat");
  }

  @Test
  void fieldIdsAreSequentialFromOneSoTheCatalogKeepsThem() {
    for (TableDefinition definition : LakehouseTables.all()) {
      List<Integer> ids =
          definition.schema().columns().stream().map(Types.NestedField::fieldId).toList();
      assertThat(ids)
          .as(definition.identifier().toString())
          .containsExactlyElementsOf(IntStream.rangeClosed(1, ids.size()).boxed().toList());
    }
  }

  @Test
  void everyTableIsFormatVersionTwoParquetZstd() {
    for (TableDefinition definition : LakehouseTables.all()) {
      assertThat(definition.properties())
          .as(definition.identifier().toString())
          .containsEntry("format-version", "2")
          .containsEntry("write.format.default", "parquet")
          .containsEntry("write.parquet.compression-codec", "zstd");
    }
  }

  @Test
  void bronzeTablesHoldTheRawEnvelopePartitionedByIngestDay() {
    Schema expected =
        new Schema(
            Types.NestedField.required(1, "event_id", Types.StringType.get()),
            Types.NestedField.required(2, "record_key", Types.StringType.get()),
            Types.NestedField.required(3, "source_op", Types.StringType.get()),
            Types.NestedField.required(4, "source_lsn", Types.LongType.get()),
            Types.NestedField.optional(5, "source_tx_id", Types.LongType.get()),
            Types.NestedField.required(6, "source_ts_ms", Types.LongType.get()),
            Types.NestedField.required(7, "is_snapshot", Types.BooleanType.get()),
            Types.NestedField.required(8, "kafka_topic", Types.StringType.get()),
            Types.NestedField.required(9, "kafka_partition", Types.IntegerType.get()),
            Types.NestedField.required(10, "kafka_offset", Types.LongType.get()),
            Types.NestedField.optional(11, "before_json", Types.StringType.get()),
            Types.NestedField.optional(12, "after_json", Types.StringType.get()),
            Types.NestedField.required(13, "ingest_ts", Types.TimestampType.withZone()));
    for (TableDefinition definition : bronze()) {
      assertThat(definition.schema().sameSchema(expected))
          .as(definition.identifier().toString())
          .isTrue();
      assertThat(definition.schema().identifierFieldIds()).isEmpty();
      assertPartitionedBy(definition, "ingest_ts", "day");
      assertThat(definition.properties()).doesNotContainKey("write.delete.mode");
    }
  }

  @Test
  void silverTablesCarryTheGuardColumnsAfterTheDomainColumns() {
    for (TableDefinition definition : silver()) {
      List<Types.NestedField> columns = definition.schema().columns();
      List<String> tail =
          columns.subList(columns.size() - GUARD_COLUMNS.size(), columns.size()).stream()
              .map(Types.NestedField::name)
              .toList();
      assertThat(tail).as(definition.identifier().toString()).isEqualTo(GUARD_COLUMNS);
      assertColumn(definition, "source_lsn", Types.LongType.get(), true);
      assertColumn(definition, "source_commit_lsn", Types.LongType.get(), true);
      assertColumn(definition, "source_op", Types.StringType.get(), true);
      assertColumn(definition, "source_ts_ms", Types.LongType.get(), true);
      assertColumn(definition, "is_snapshot", Types.BooleanType.get(), true);
      assertColumn(definition, "is_deleted", Types.BooleanType.get(), true);
      assertColumn(definition, "deleted_at", Types.TimestampType.withZone(), false);
      assertColumn(definition, "silver_updated_at", Types.TimestampType.withZone(), true);
      assertThat(definition.properties())
          .containsEntry("write.delete.mode", "merge-on-read")
          .containsEntry("write.update.mode", "merge-on-read")
          .containsEntry("write.merge.mode", "merge-on-read");
    }
  }

  @Test
  void silverPrimaryKeysAreRequiredIdentifierFieldsAndUuidsAreStrings() {
    assertIdentifier("products", "product_id", Types.StringType.get());
    assertIdentifier("orders", "order_id", Types.StringType.get());
    assertIdentifier("order_items", "order_item_id", Types.StringType.get());
    assertIdentifier("price_changes", "price_change_id", Types.StringType.get());
    assertIdentifier("cdc_heartbeat", "id", Types.IntegerType.get());
    assertColumn(silver("order_items"), "order_id", Types.StringType.get(), false);
    assertColumn(silver("order_items"), "product_id", Types.StringType.get(), false);
    assertColumn(silver("price_changes"), "product_id", Types.StringType.get(), false);
  }

  @Test
  void silverDomainColumnsMatchTheSourceTypes() {
    TableDefinition products = silver("products");
    assertColumn(products, "price_cents", Types.LongType.get(), false);
    assertColumn(products, "stock_qty", Types.IntegerType.get(), false);
    assertColumn(products, "is_active", Types.BooleanType.get(), false);
    assertColumn(products, "updated_at", Types.TimestampType.withZone(), false);
    assertThat(products.schema().findField("category")).isNull();
    assertColumn(silver("orders"), "total_cents", Types.LongType.get(), false);
    assertColumn(silver("order_items"), "quantity", Types.IntegerType.get(), false);
    assertColumn(silver("price_changes"), "changed_at", Types.TimestampType.withZone(), false);
    assertColumn(silver("cdc_heartbeat"), "seq", Types.LongType.get(), false);
    assertColumn(silver("cdc_heartbeat"), "ts", Types.TimestampType.withZone(), false);
  }

  @Test
  void silverPartitionSpecsFollowDatabaseMd() {
    assertPartitionedBy(silver("products"), "product_id", "bucket[4]");
    assertPartitionedBy(silver("orders"), "created_at", "day");
    assertPartitionedBy(silver("order_items"), "order_id", "bucket[8]");
    assertPartitionedBy(silver("price_changes"), "changed_at", "day");
    assertThat(silver("cdc_heartbeat").spec().isUnpartitioned()).isTrue();
  }

  @Test
  void lookupByIdentifierRejectsUnknownTables() {
    TableIdentifier orders = TableIdentifier.of(LakehouseTables.SILVER, "orders");
    assertThat(LakehouseTables.get(orders).identifier()).isEqualTo(orders);
    assertThatThrownBy(() -> LakehouseTables.get(TableIdentifier.of("retail_silver", "nope")))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("retail_silver.nope");
    assertThatThrownBy(() -> LakehouseTables.get(null)).isInstanceOf(NullPointerException.class);
  }

  @Test
  void definitionsAreImmutable() {
    TableDefinition definition = LakehouseTables.all().getFirst();
    assertThatThrownBy(() -> definition.properties().put("x", "y"))
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() -> LakehouseTables.all().clear())
        .isInstanceOf(UnsupportedOperationException.class);
    assertThatThrownBy(() ->
            new TableDefinition(
                definition.identifier(), definition.schema(), definition.spec(), null))
        .isInstanceOf(NullPointerException.class);
    assertThat(
            new TableDefinition(
                    definition.identifier(), definition.schema(), definition.spec(), Map.of())
                .properties())
        .isEmpty();
  }

  private static List<TableDefinition> bronze() {
    return LakehouseTables.all().stream()
        .filter(d -> d.identifier().namespace().equals(LakehouseTables.BRONZE))
        .toList();
  }

  private static List<TableDefinition> silver() {
    return LakehouseTables.all().stream()
        .filter(d -> d.identifier().namespace().equals(LakehouseTables.SILVER))
        .toList();
  }

  private static TableDefinition silver(String name) {
    return LakehouseTables.get(TableIdentifier.of(LakehouseTables.SILVER, name));
  }

  private static void assertIdentifier(String table, String column, Type type) {
    TableDefinition definition = silver(table);
    Types.NestedField field = definition.schema().findField(column);
    assertThat(field.isRequired()).as(table + "." + column).isTrue();
    assertThat(field.type()).isEqualTo(type);
    assertThat(definition.schema().identifierFieldIds()).containsExactly(field.fieldId());
  }

  private static void assertColumn(
      TableDefinition definition, String column, Type type, boolean required) {
    Types.NestedField field = definition.schema().findField(column);
    assertThat(field).as(definition.identifier() + "." + column).isNotNull();
    assertThat(field.type()).as(definition.identifier() + "." + column).isEqualTo(type);
    assertThat(field.isRequired()).as(definition.identifier() + "." + column).isEqualTo(required);
  }

  private static void assertPartitionedBy(
      TableDefinition definition, String column, String transform) {
    List<PartitionField> fields = definition.spec().fields();
    assertThat(fields).as(definition.identifier().toString()).hasSize(1);
    PartitionField field = fields.getFirst();
    assertThat(field.sourceId()).isEqualTo(definition.schema().findField(column).fieldId());
    assertThat(field.transform().toString()).isEqualTo(transform);
  }
}
