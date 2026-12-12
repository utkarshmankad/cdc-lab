package com.cdclab.sink.silver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cdclab.sink.bronze.CdcEnvelope;
import com.cdclab.sink.bronze.ChangeEvent;
import com.cdclab.sink.decode.PoisonPillException;
import com.cdclab.sink.lakehouse.LakehouseTables;
import java.time.OffsetDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.avro.util.Utf8;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

class SilverRowMapperTest {

  private static final TableIdentifier PRODUCTS = TableIdentifier.of("retail_silver", "products");

  private final SilverRowMapper mapper =
      new SilverRowMapper(PRODUCTS, LakehouseTables.get(PRODUCTS).schema());

  @Test
  void convertsEveryColumnType() throws PoisonPillException {
    Map<String, Object> image = new HashMap<>();
    image.put("product_id", new Utf8("p-1"));
    image.put("description", null);
    image.put("price_cents", 12); // a narrower source type than the column
    image.put("stock_qty", 3);
    image.put("is_active", true);
    image.put("created_at", "2026-12-12T10:00:00.123456+02:00");

    SilverChange change = mapper.map(event("u", image));

    assertThat(change.key()).isEqualTo("p-1");
    assertThat(change.sourceLsn()).isEqualTo(77);
    assertThat(change.commitLsn()).isEqualTo(70);
    assertThat(change.sourceTsMs()).isEqualTo(5);
    assertThat(change.domain())
        .containsEntry("product_id", "p-1")
        .containsEntry("description", null)
        .containsEntry("price_cents", 12L)
        .containsEntry("stock_qty", 3)
        .containsEntry("is_active", true)
        .containsEntry("created_at", OffsetDateTime.parse("2026-12-12T08:00:00.123456Z"))
        .doesNotContainKey("sku");
  }

  @Test
  void aDeleteWithoutABeforeImageIsMappedFromItsKey() throws PoisonPillException {
    SilverChange change = mapper.map(event("d", null));
    assertThat(change.domain()).containsExactly(Map.entry("product_id", "from-key"));
    assertThat(change.delete()).isTrue();
  }

  @Test
  void rejectsImagesThatDoNotFitTheTable() {
    assertPoison(event("c", null), "no after image");
    assertPoison(event("c", Map.of("sku", "s")), "no primary key product_id");
    assertPoison(event("c", row("category", "toys")), "field category is not a column of");
    // The guard columns belong to the sink.
    assertPoison(event("c", row("source_lsn", 1L)), "field source_lsn is not a column of");
    assertPoison(event("c", row("sku", 1)), "sku does not fit column type string");
    assertPoison(event("c", row("price_cents", "x")), "price_cents does not fit column type long");
    assertPoison(event("c", row("stock_qty", 1L)), "stock_qty does not fit column type int");
    assertPoison(event("c", row("is_active", 1)), "is_active does not fit column type boolean");
    assertPoison(event("c", row("created_at", 1L)), "created_at does not fit column type");
    assertPoison(event("c", row("created_at", "infinity")), "created_at is not a timestamp");
  }

  @Test
  void errorMessagesNeverContainRowData() {
    assertThatThrownBy(() -> mapper.map(event("c", row("created_at", "jane doe"))))
        .hasMessageNotContaining("jane");
  }

  @Test
  void aColumnTypeTheSinkCannotFillIsReportedAsAMisfit() {
    Schema withDouble =
        new Schema(
            List.of(
                Types.NestedField.required(1, "product_id", Types.StringType.get()),
                Types.NestedField.optional(2, "weight", Types.DoubleType.get())),
            java.util.Set.of(1));
    SilverRowMapper wide = new SilverRowMapper(PRODUCTS, withDouble);
    assertThatThrownBy(() -> wide.map(event("c", row("weight", 1.5))))
        .isInstanceOf(PoisonPillException.class)
        .hasMessageContaining("weight does not fit column type double");
  }

  @Test
  void needsASinglePrimaryKeyColumn() {
    Schema keyless =
        new Schema(Types.NestedField.required(1, "product_id", Types.StringType.get()));
    assertThatThrownBy(() -> new SilverRowMapper(PRODUCTS, keyless))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private void assertPoison(ChangeEvent event, String message) {
    assertThatThrownBy(() -> mapper.map(event))
        .isInstanceOf(PoisonPillException.class)
        .hasMessageContaining(message);
  }

  private static Map<String, Object> row(String field, Object value) {
    return Map.of("product_id", "p-1", field, value);
  }

  private static ChangeEvent event(String op, Map<String, Object> image) {
    return new ChangeEvent(
        new CdcEnvelope("e", "k", op, 77, null, 5, false, "t", 0, 0, null, null),
        70,
        Map.of("product_id", "from-key"),
        image);
  }
}
