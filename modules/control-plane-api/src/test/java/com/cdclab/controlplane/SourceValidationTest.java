package com.cdclab.controlplane;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import org.junit.jupiter.api.Test;

class SourceValidationTest {
  static SourceValidation.Registration request(
      String host, int port, String slot, List<String> tables) {
    return new SourceValidation.Registration(
        "retail-primary",
        "retail-pg-source",
        host,
        port,
        "retail",
        slot,
        "cdc_retail_pub",
        tables,
        "initial",
        15000);
  }

  @Test
  void validatesBoundary() {
    var tables = List.of("public.debezium_signal");
    for (String host :
        new String[] {
          null,
          "127.0.0.1",
          "postgres-source.evil",
          "postgres-source@localhost",
          "postgres-source/",
          "::1"
        }) {
      assertThatThrownBy(() -> request(host, 5432, "slot", tables)).hasMessage("VALIDATION_ERROR");
    }
    assertThatThrownBy(() -> request("postgres-source", 5433, "slot", tables))
        .hasMessage("VALIDATION_ERROR");
    assertThatThrownBy(() -> request("postgres-source", 5432, "bad-slot", tables))
        .hasMessage("VALIDATION_ERROR");
    for (var invalid :
        List.of(
            List.of("public.products"),
            List.of("public.debezium_signal", "public.*"),
            List.of("public.debezium_signal", "public.debezium_signal"))) {
      assertThatThrownBy(() -> request("postgres-source", 5432, "slot", invalid))
          .hasMessage("VALIDATION_ERROR");
    }
    assertThat(SourceValidation.identifier(null)).isFalse();
    assertThat(SourceValidation.identifier("../config")).isFalse();
  }
}
