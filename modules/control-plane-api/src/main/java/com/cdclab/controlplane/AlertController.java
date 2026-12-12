package com.cdclab.controlplane;

import com.cdclab.observability.ErrorResponse;
import com.cdclab.observability.LogSanitizer;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.json.JsonMapper;

@RestController
@io.swagger.v3.oas.annotations.security.SecurityScheme(
    name = "webhookSecret",
    type = io.swagger.v3.oas.annotations.enums.SecuritySchemeType.APIKEY,
    in = io.swagger.v3.oas.annotations.enums.SecuritySchemeIn.HEADER,
    paramName = "Authorization",
    description = "WebhookSecret followed by the shared secret on internal port 8086")
class AlertController {
  private final JdbcClient db;
  private static final JsonMapper JSON = new JsonMapper();

  AlertController(JdbcClient db) {
    this.db = db;
  }

  @JsonIgnoreProperties(ignoreUnknown = true)
  record Notice(String groupKey, String status, List<Alert> alerts) {
    Notice {
      if (groupKey == null
          || alerts == null
          || alerts.isEmpty()
          || alerts.stream().anyMatch(java.util.Objects::isNull)) {
        throw invalid();
      }
      alerts = List.copyOf(alerts);
      check(status);
    }
  }

  @JsonIgnoreProperties(ignoreUnknown = true)
  record Alert(
      String fingerprint,
      Instant startsAt,
      Instant endsAt,
      String status,
      Map<String, String> labels,
      Map<String, String> annotations) {
    Alert {
      if (fingerprint == null
          || fingerprint.isBlank()
          || startsAt == null
          || labels == null
          || labels.get("alertname") == null) {
        throw invalid();
      }
      check(status);
      labels = clean(labels);
      annotations = annotations == null ? Map.of() : clean(annotations);
    }
  }

  private static void check(String state) {
    if (!"firing".equals(state) && !"resolved".equals(state)) {
      throw invalid();
    }
  }

  private static ApiFailure invalid() {
    return new ApiFailure(400, "VALIDATION_ERROR");
  }

  private static Map<String, String> clean(Map<String, String> input) {
    var output = new java.util.HashMap<String, String>();
    input.forEach((k, v) ->
        output.put(
            LogSanitizer.sanitize(k),
            k.matches("(?i).*(password|secret|token|authorization|credential|api.key).*")
                ? "[REDACTED]"
                : LogSanitizer.sanitize(v)));
    return Map.copyOf(output);
  }

  record Receipt(int inserted) {}

  @PostMapping(value = WebhookSecurity.PATH, produces = "application/json")
  @SecurityRequirement(name = "webhookSecret")
  @ApiResponse(
      responseCode = "400",
      description = "Request failed",
      content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
  @ApiResponse(
      responseCode = "401",
      description = "Request failed",
      content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
  @ApiResponse(
      responseCode = "500",
      description = "Request failed",
      content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
  @org.springframework.transaction.annotation.Transactional
  public Receipt receive(@RequestBody Notice payload) {
    var identities =
        payload.alerts().stream()
            .map(a -> JSON.writeValueAsString(List.of(a.fingerprint(), a.startsAt())))
            .sorted()
            .toList();
    int count = 0;
    for (var alert : payload.alerts()) {
      String key =
          AlertWebhookVerifier.hash(
              JSON.writeValueAsString(
                  List.of(
                      payload.groupKey(),
                      payload.status(),
                      identities,
                      alert.fingerprint(),
                      alert.startsAt())));
      count +=
          db.sql(
                  """
                  INSERT INTO alert_events(dedup_hash,alert_name,status,severity,labels_json,annotations_json,starts_at,ends_at)
                  VALUES (?,?,?,?,CAST(? AS jsonb),CAST(? AS jsonb),?,?) ON CONFLICT(dedup_hash) DO NOTHING
                  """)
              .params(
                  key,
                  alert.labels().get("alertname"),
                  alert.status(),
                  alert.labels().getOrDefault("severity", "unknown"),
                  JSON.writeValueAsString(alert.labels()),
                  JSON.writeValueAsString(alert.annotations()),
                  java.sql.Timestamp.from(alert.startsAt()),
                  // Alertmanager sends the zero time 0001-01-01 while an alert is firing.
                  alert.endsAt() == null || alert.status().equals("firing")
                      ? null
                      : java.sql.Timestamp.from(alert.endsAt()))
              .update();
    }
    return new Receipt(count);
  }
}
