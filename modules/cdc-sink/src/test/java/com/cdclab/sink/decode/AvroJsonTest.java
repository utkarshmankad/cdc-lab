package com.cdclab.sink.decode;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.junit.jupiter.api.Test;

class AvroJsonTest {

  @Test
  void writesEveryAvroValueKindAsPlainJson() {
    Schema fixed = SchemaBuilder.fixed("F").size(2);
    Schema colour = SchemaBuilder.enumeration("Colour").symbols("RED", "GREEN");
    Schema schema =
        SchemaBuilder.record("Row")
            .fields()
            .requiredString("text")
            .requiredInt("small")
            .requiredLong("big")
            .requiredFloat("f")
            .requiredDouble("d")
            .requiredBoolean("flag")
            .requiredBytes("blob")
            .name("fixed")
            .type(fixed)
            .noDefault()
            .name("colour")
            .type(colour)
            .noDefault()
            .name("list")
            .type()
            .array()
            .items()
            .intType()
            .noDefault()
            .name("map")
            .type()
            .map()
            .values()
            .stringType()
            .noDefault()
            .optionalString("missing")
            .endRecord();
    GenericRecord row = new GenericData.Record(schema);
    row.put("text", new Utf8("quote\" and \n"));
    row.put("small", 7);
    row.put("big", 9_000_000_000L);
    row.put("f", 1.5f);
    row.put("d", 2.25d);
    row.put("flag", true);
    row.put("blob", ByteBuffer.wrap("hi".getBytes(StandardCharsets.UTF_8)));
    row.put("fixed", new GenericData.Fixed(fixed, new byte[] {1, 2}));
    row.put("colour", new GenericData.EnumSymbol(colour, "GREEN"));
    row.put("list", List.of(1, 2));
    Map<Utf8, Utf8> map = new LinkedHashMap<>();
    map.put(new Utf8("k"), new Utf8("v"));
    row.put("map", map);
    row.put("missing", null);

    assertThat(AvroJson.toJson(row))
        .isEqualTo(
            "{\"text\":\"quote\\\" and \\n\",\"small\":7,\"big\":9000000000,\"f\":1.5,\"d\":2.25,"
                + "\"flag\":true,\"blob\":\"aGk=\",\"fixed\":\"AQI=\",\"colour\":\"GREEN\","
                + "\"list\":[1,2],\"map\":{\"k\":\"v\"},\"missing\":null}");
  }

  @Test
  void nullIsJsonNull() {
    assertThat(AvroJson.toJson(null)).isEqualTo("null");
  }
}
