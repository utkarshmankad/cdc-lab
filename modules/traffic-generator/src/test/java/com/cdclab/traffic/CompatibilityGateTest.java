package com.cdclab.traffic;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

class CompatibilityGateTest {
  private static final String SUBJECT = SchemaEvolve.SUBJECT;
  private static final String CHECK = "/api/v1/schemas/" + SUBJECT + "/compatibility-check";

  @Test
  void submitsTheCandidateAsAnAuthorizedIdempotentRequest() throws Exception {
    try (var stub = StubServices.accepting()) {
      assertThat(stub.gate().check(SUBJECT, "category")).isEqualTo("BACKWARD");

      assertThat(stub.bodies.get("/default/token"))
          .contains("client_id=cdc-operator", "client_secret=synthetic%26value");
      assertThat(stub.authorization).containsEntry(CHECK, "Bearer synthetic");
      assertThat(stub.idempotencyKeys.get(CHECK)).hasSize(36);
      assertThat(new ObjectMapper().readTree(stub.bodies.get(CHECK)).path("schema").asText())
          .isEqualTo(CandidateSchema.withOptionalString(StubServices.ENVELOPE, "category"));
    }
  }

  @Test
  void anythingButAPositiveVerdictStopsTheEvolution() throws Exception {
    try (var stub = StubServices.accepting()) {
      stub.on(CHECK, 422, "{\"errorCode\":\"SCHEMA_INCOMPATIBLE\"}");
      assertThatThrownBy(() -> stub.gate().check(SUBJECT, "category"))
          .hasMessage("compatibility check returned HTTP 422 SCHEMA_INCOMPATIBLE");
      stub.on(CHECK, 200, "{\"compatible\":false}");
      assertThatThrownBy(() -> stub.gate().check(SUBJECT, "category"))
          .hasMessageContaining("no verdict");
      stub.on(CHECK, 200, "<html>");
      assertThatThrownBy(() -> stub.gate().check(SUBJECT, "category"))
          .hasMessageContaining("no verdict");
      stub.on("/subjects/" + SUBJECT + "/versions/latest", 404, "");
      assertThatThrownBy(() -> stub.gate().check(SUBJECT, "category"))
          .hasMessageContaining("Schema Registry returned HTTP 404");
    }
  }
}
