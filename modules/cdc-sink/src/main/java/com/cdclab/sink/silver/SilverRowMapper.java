package com.cdclab.sink.silver;

import com.cdclab.sink.bronze.ChangeEvent;
import com.cdclab.sink.decode.PoisonPillException;
import com.cdclab.sink.lakehouse.LakehouseTables;
import java.time.DateTimeException;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;

/**
 * Maps the row image of a change event to the domain columns of a Silver table, using the schema
 * the table has now. A column the table does not have means the Iceberg schema was not expanded
 * before the source DDL (debugging.md, Runbook E); that event is a poison pill, like any event
 * whose values do not fit the column types.
 */
public final class SilverRowMapper {

  private final TableIdentifier table;
  private final Map<String, Types.NestedField> domain = new LinkedHashMap<>();
  private final Types.NestedField key;

  /**
   * Creates a mapper.
   *
   * @param table the Silver table
   * @param schema its current schema, with exactly one identifier field
   */
  public SilverRowMapper(TableIdentifier table, Schema schema) {
    this.table = Objects.requireNonNull(table, "table");
    this.key = keyField(schema);
    for (Types.NestedField column : schema.columns()) {
      if (!LakehouseTables.GUARD_COLUMNS.contains(column.name())) {
        domain.put(column.name(), column);
      }
    }
  }

  /**
   * The primary-key column of a Silver table.
   *
   * @param schema the table schema
   * @return its only identifier field
   */
  static Types.NestedField keyField(Schema schema) {
    if (schema.identifierFieldIds().size() != 1) {
      throw new IllegalArgumentException("a Silver table needs exactly one identifier field");
    }
    return schema.findField(schema.identifierFieldIds().iterator().next());
  }

  /**
   * Maps one event.
   *
   * @param event the parsed event
   * @return the change to apply to Silver
   * @throws PoisonPillException if the image is missing or does not fit the table
   */
  public SilverChange map(ChangeEvent event) throws PoisonPillException {
    Map<String, Object> image = event.image();
    if (image == null) {
      if (!SilverLsnGuard.DELETE.equals(event.envelope().sourceOp())) {
        throw new PoisonPillException("envelope has no after image");
      }
      // A delete without a before image still names its row.
      image = event.key();
    }
    Map<String, Object> values = new HashMap<>();
    for (Map.Entry<String, Object> entry : image.entrySet()) {
      Types.NestedField column = domain.get(entry.getKey());
      if (column == null) {
        throw new PoisonPillException(
            "field "
                + entry.getKey()
                + " is not a column of "
                + table
                + "; expand the table first");
      }
      values.put(column.name(), convert(entry.getValue(), column));
    }
    Object keyValue = values.get(key.name());
    if (keyValue == null) {
      throw new PoisonPillException("row image has no primary key " + key.name());
    }
    return new SilverChange(
        keyValue,
        event.envelope().sourceLsn(),
        event.commitLsn(),
        event.envelope().sourceOp(),
        event.envelope().sourceTsMs(),
        values);
  }

  private Object convert(Object value, Types.NestedField column) throws PoisonPillException {
    if (value == null) {
      return null;
    }
    Object converted =
        switch (column.type().typeId()) {
          case STRING -> value instanceof CharSequence ? value.toString() : null;
          case INTEGER -> value instanceof Integer ? value : null;
          case LONG ->
              value instanceof Long || value instanceof Integer
                  ? (Object) ((Number) value).longValue()
                  : null;
          case BOOLEAN -> value instanceof Boolean ? value : null;
          case TIMESTAMP -> value instanceof CharSequence text ? timestamp(text, column) : null;
          default -> null;
        };
    if (converted == null) {
      throw new PoisonPillException(
          "field " + column.name() + " does not fit column type " + column.type() + " of " + table);
    }
    return converted;
  }

  /**
   * Debezium emits {@code timestamptz} as ISO-8601 text ({@code io.debezium.time.ZonedTimestamp}).
   */
  private static OffsetDateTime timestamp(CharSequence text, Types.NestedField column)
      throws PoisonPillException {
    try {
      return OffsetDateTime.parse(text).withOffsetSameInstant(ZoneOffset.UTC);
    } catch (DateTimeException invalid) {
      throw new PoisonPillException("field " + column.name() + " is not a timestamp", invalid);
    }
  }
}
