package com.cdclab.traffic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Map;
import org.apache.iceberg.Schema;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

class SchemaEvolveTest {
  private static final Types.NestedField KEY =
      Types.NestedField.required(1, "product_id", Types.StringType.get());

  @Test
  void expandsTheSilverTableOnce() throws Exception {
    try (var catalog = catalog(new Schema(KEY))) {
      assertThat(SchemaEvolve.expandLakehouse(catalog)).isTrue();
      assertThat(SchemaEvolve.expandLakehouse(catalog)).isFalse();

      var schema = catalog.loadTable(SchemaEvolve.SILVER).schema();
      assertThat(schema.columns()).hasSize(2);
      assertThat(schema.findField("category").isOptional()).isTrue();
      assertThat(schema.findField("category").type()).isEqualTo(Types.StringType.get());
      assertThat(schema.findField("product_id")).isEqualTo(KEY);
    }
  }

  @Test
  void refusesAColumnOfAnotherShape() throws Exception {
    for (var other :
        new Types.NestedField[] {
          Types.NestedField.optional(2, "category", Types.LongType.get()),
          Types.NestedField.required(2, "category", Types.StringType.get())
        }) {
      try (var catalog = catalog(new Schema(KEY, other))) {
        assertThatThrownBy(() -> SchemaEvolve.expandLakehouse(catalog))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("another column category");
      }
    }
  }

  @Test
  void theTlsStackMovesTheServiceAddresses() {
    var plain = SchemaEvolve.endpoints(Map.of());
    assertThat(plain.source()).isEqualTo(Generator.SOURCE_URL);
    assertThat(plain.catalog()).hasToString("http://iceberg-rest:8181");

    var tls =
        SchemaEvolve.endpoints(
            Map.of(
                "CDC_SOURCE_URL",
                    "jdbc:postgresql://postgres-source:5432/retail?sslmode=verify-full",
                "ICEBERG_REST_URI", "https://iceberg-rest:8181",
                "SCHEMA_REGISTRY_URL", "https://schema-registry:8081"));
    assertThat(tls.source()).endsWith("sslmode=verify-full");
    assertThat(tls.catalog()).hasToString("https://iceberg-rest:8181");
    assertThat(tls.registry()).hasToString("https://schema-registry:8081");
    assertThat(tls.api()).isEqualTo(plain.api());
  }

  private static InMemoryCatalog catalog(Schema schema) {
    var catalog = new InMemoryCatalog();
    catalog.initialize("test", Map.of());
    catalog.createNamespace(SchemaEvolve.SILVER.namespace());
    catalog.createTable(SchemaEvolve.SILVER, schema);
    return catalog;
  }
}
