package com.cdclab.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class ErrorResponseSerializationTest {
  private final JsonMapper mapper = JsonMapper.builder().build();

  @Test
  void serializesExactlyThePublicEnvelopeWithSanitizedBreadcrumbs() {
    try (var buffer = RequestLogBuffer.open(CorrelationId.create())) {
      buffer.record(
          new LogEntry(
              Instant.EPOCH,
              "WARN",
              "test",
              buffer.correlationId().toString(),
              "password=synthetic-value"));
      var response = ErrorResponse.from("INTERNAL_ERROR", "token=synthetic-value", buffer);
      var json = mapper.readTree(mapper.writeValueAsString(response));
      assertThat(json.properties())
          .extracting(java.util.Map.Entry::getKey)
          .containsExactlyInAnyOrder("errorCode", "message", "logs", "logsDump");
      assertThat(json.get("errorCode").asString()).isEqualTo("INTERNAL_ERROR");
      assertThat(json.get("logs").get(0).properties())
          .extracting(java.util.Map.Entry::getKey)
          .containsExactlyInAnyOrder("timestamp", "level", "logger", "correlationId", "message");
      assertThat(json.get("logs").get(0).get("correlationId").asString())
          .isEqualTo(buffer.correlationId().toString());
      assertThat(json.toString()).contains("[REDACTED]").doesNotContain("synthetic-value");
      assertThat(json.get("logsDump").isString()).isTrue();
    }
  }

  @Test
  void boundsAndDefensivelyCopiesTheInputList() {
    var entries = new ArrayList<LogEntry>();
    for (int i = 0; i < 60; i++) {
      entries.add(new LogEntry(Instant.EPOCH, "INFO", "test", "one", "message-" + i));
    }
    var response = new ErrorResponse("INTERNAL_ERROR", null, entries, null);
    entries.clear();
    assertThat(response.logs()).hasSize(50);
    assertThat(response.logs().getFirst().message()).isEqualTo("message-10");
    assertThat(response.message()).isEmpty();
    assertThat(response.logsDump()).isEmpty();
    assertThatThrownBy(() -> response.logs().clear())
        .isInstanceOf(UnsupportedOperationException.class);
  }

  @Test
  void rejectsInvalidCodesAndMixedRequestBreadcrumbs() {
    assertThatThrownBy(() -> new ErrorResponse(null, "", List.of(), ""))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ErrorResponse("bad code", "", List.of(), ""))
        .isInstanceOf(IllegalArgumentException.class);
    var one = new LogEntry(Instant.EPOCH, "INFO", "test", "one", "");
    var two = new LogEntry(Instant.EPOCH, "INFO", "test", "two", "");
    assertThatThrownBy(() -> new ErrorResponse("INTERNAL_ERROR", "", List.of(one, two), ""))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> new ErrorResponse("INTERNAL_ERROR", "", null, ""))
        .isInstanceOf(NullPointerException.class);
  }
}
