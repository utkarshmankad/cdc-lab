package com.cdclab.sink.decode;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Base64;
import java.util.Collection;
import java.util.Map;
import org.apache.avro.generic.GenericEnumSymbol;
import org.apache.avro.generic.GenericFixed;
import org.apache.avro.generic.GenericRecord;

/**
 * Serializes decoded Avro data to plain JSON for Bronze's {@code before_json}/{@code after_json}.
 *
 * <p>Unions are written as their resolved value (no Avro type wrapper), strings and enums as JSON
 * strings, {@code bytes} and {@code fixed} as base64, maps and records as objects. Field order
 * follows the writer schema, so equal data always yields equal JSON.
 */
public final class AvroJson {

  private static final JsonFactory JSON = new JsonFactory();

  private AvroJson() {}

  /**
   * Serializes one datum.
   *
   * @param datum a decoded Avro value, or {@code null}
   * @return its JSON text ({@code "null"} for {@code null})
   */
  public static String toJson(Object datum) {
    StringWriter out = new StringWriter();
    try (JsonGenerator json = JSON.createGenerator(out)) {
      write(json, datum);
    } catch (IOException impossible) {
      throw new UncheckedIOException(impossible);
    }
    return out.toString();
  }

  private static void write(JsonGenerator json, Object value) throws IOException {
    switch (value) {
      case null -> json.writeNull();
      case GenericRecord record -> {
        json.writeStartObject();
        for (org.apache.avro.Schema.Field field : record.getSchema().getFields()) {
          json.writeFieldName(field.name());
          write(json, record.get(field.pos()));
        }
        json.writeEndObject();
      }
      case Map<?, ?> map -> {
        json.writeStartObject();
        for (Map.Entry<?, ?> entry : map.entrySet()) {
          json.writeFieldName(String.valueOf(entry.getKey()));
          write(json, entry.getValue());
        }
        json.writeEndObject();
      }
      case Collection<?> items -> {
        json.writeStartArray();
        for (Object item : items) {
          write(json, item);
        }
        json.writeEndArray();
      }
      case ByteBuffer buffer -> {
        ByteBuffer copy = buffer.duplicate();
        byte[] bytes = new byte[copy.remaining()];
        copy.get(bytes);
        json.writeString(Base64.getEncoder().encodeToString(bytes));
      }
      case GenericFixed fixed ->
          json.writeString(Base64.getEncoder().encodeToString(fixed.bytes()));
      case Boolean flag -> json.writeBoolean(flag);
      case Integer number -> json.writeNumber(number);
      case Long number -> json.writeNumber(number);
      case Float number -> json.writeNumber(number);
      case Double number -> json.writeNumber(number);
      case GenericEnumSymbol<?> symbol -> json.writeString(symbol.toString());
      default -> json.writeString(value.toString());
    }
  }
}
