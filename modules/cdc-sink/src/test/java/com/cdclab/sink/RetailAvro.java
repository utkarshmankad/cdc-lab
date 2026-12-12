package com.cdclab.sink;

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;

/** Full Debezium row schemas of the retail tables, with timestamps as ISO-8601 text. */
enum RetailAvro {
  PRODUCTS(
      "product_id",
      fields("products")
          .requiredString("product_id")
          .requiredString("sku")
          .requiredString("name")
          .optionalString("description")
          .requiredLong("price_cents")
          .requiredString("currency")
          .requiredInt("stock_qty")
          .requiredBoolean("is_active")
          .requiredString("created_at")
          .requiredString("updated_at")
          .endRecord()),
  ORDERS(
      "order_id",
      fields("orders")
          .requiredString("order_id")
          .requiredString("customer_ref")
          .requiredString("status")
          .requiredLong("total_cents")
          .requiredString("currency")
          .requiredString("created_at")
          .requiredString("updated_at")
          .endRecord()),
  ORDER_ITEMS(
      "order_item_id",
      fields("order_items")
          .requiredString("order_item_id")
          .requiredString("order_id")
          .requiredString("product_id")
          .requiredInt("quantity")
          .requiredLong("unit_price_cents")
          .requiredString("created_at")
          .requiredString("updated_at")
          .endRecord()),
  PRICE_CHANGES(
      "price_change_id",
      fields("price_changes")
          .requiredString("price_change_id")
          .requiredString("product_id")
          .requiredLong("old_price_cents")
          .requiredLong("new_price_cents")
          .requiredString("reason")
          .requiredString("changed_by")
          .requiredString("changed_at")
          .endRecord()),
  CDC_HEARTBEAT(
      "id",
      fields("cdc_heartbeat")
          .requiredInt("id")
          .requiredString("ts")
          .requiredLong("seq")
          .endRecord());

  private final String keyField;
  private final Schema row;
  private final Schema envelope;
  private final Schema key;

  RetailAvro(String keyField, Schema row) {
    this.keyField = keyField;
    this.row = row;
    this.envelope = DebeziumAvro.envelopeSchema(row);
    this.key =
        SchemaBuilder.record("Key")
            .namespace(row.getNamespace())
            .fields()
            .name(keyField)
            .type(row.getField(keyField).schema())
            .noDefault()
            .endRecord();
  }

  private static SchemaBuilder.FieldAssembler<Schema> fields(String table) {
    return SchemaBuilder.record("Value").namespace("cdc.public." + table).fields();
  }

  String table() {
    return name().toLowerCase(java.util.Locale.ROOT);
  }

  String topic() {
    return SinkConfig.TOPIC_PREFIX + table();
  }

  Schema keySchema() {
    return key;
  }

  Schema envelopeSchema() {
    return envelope;
  }

  /** A row image; the values are in column order. */
  GenericRecord row(Object... values) {
    GenericRecord image = new GenericData.Record(row);
    for (int i = 0; i < values.length; i++) {
      image.put(i, values[i]);
    }
    return image;
  }

  GenericRecord key(GenericRecord image) {
    GenericRecord record = new GenericData.Record(key);
    record.put(keyField, image.get(keyField));
    return record;
  }
}
