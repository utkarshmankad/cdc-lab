package com.cdclab.traffic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.avro.Schema;
import org.apache.avro.SchemaCompatibility;
import org.junit.jupiter.api.Test;

class CandidateSchemaTest {
  private static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void addsOneOptionalColumnToBothRowImages() throws Exception {
    String candidate = CandidateSchema.withOptionalString(StubServices.ENVELOPE, "category");

    var schema = new Schema.Parser().parse(candidate);
    for (String image : new String[] {"before", "after"}) {
      var row = schema.getField(image).schema().getTypes().get(1);
      assertThat(row.getFields())
          .extracting(Schema.Field::name)
          .containsExactly("product_id", "description", "category");
      assertThat(row.getField("category").schema().toString()).isEqualTo("[\"null\",\"string\"]");
      assertThat(row.getField("category").hasDefaultValue()).isTrue();
    }
    var registered = new Schema.Parser().parse(StubServices.ENVELOPE);
    assertThat(compatible(schema, registered)).isTrue();
    assertThat(compatible(registered, schema)).isTrue();
    assertThat(candidate).contains("\"connect.name\":\"io.debezium.data.Uuid\"");
  }

  @Test
  void leavesARegisteredColumnAlone() throws Exception {
    String once = CandidateSchema.withOptionalString(StubServices.ENVELOPE, "category");
    assertThat(CandidateSchema.withOptionalString(once, "category")).isEqualTo(once);
    assertThat(
            JSON.readTree(CandidateSchema.withOptionalString(StubServices.ENVELOPE, "description")))
        .isEqualTo(JSON.readTree(StubServices.ENVELOPE));
  }

  @Test
  void refusesWhatItDoesNotUnderstand() {
    for (String unusable :
        new String[] {
          "not json",
          "\"string\"",
          "{\"type\":\"record\",\"name\":\"Plain\",\"fields\":[{\"name\":\"id\",\"type\":\"int\"}]}",
          "{\"fields\":[{\"name\":\"before\",\"type\":[\"null\",\"string\"]}]}"
        }) {
      assertThatThrownBy(() -> CandidateSchema.withOptionalString(unusable, "category"))
          .isInstanceOf(IllegalStateException.class);
    }
    assertThatThrownBy(
            () -> CandidateSchema.withOptionalString(StubServices.ENVELOPE, "product_id"))
        .hasMessageContaining("another type");
  }

  private static boolean compatible(Schema reader, Schema writer) {
    return SchemaCompatibility.checkReaderWriterCompatibility(reader, writer).getType()
        == SchemaCompatibility.SchemaCompatibilityType.COMPATIBLE;
  }
}
