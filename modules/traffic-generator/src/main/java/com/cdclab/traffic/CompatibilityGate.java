package com.cdclab.traffic;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.stream.Collectors;

/** Asks the Control-Plane API whether a source column may be added (api.md section 3.9). */
final class CompatibilityGate {
  private static final ObjectMapper JSON = new ObjectMapper();
  private static final Duration TIMEOUT = Duration.ofSeconds(15);

  private final URI registry;
  private final URI api;
  private final URI issuer;
  private final String clientSecret;
  private final HttpClient http =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

  CompatibilityGate(URI registry, URI api, URI issuer, String clientSecret) {
    this.registry = registry;
    this.api = api;
    this.issuer = issuer;
    this.clientSecret = Objects.requireNonNull(clientSecret, "clientSecret");
  }

  /**
   * Checks the subject's registered schema plus one optional string column. Registers nothing.
   *
   * @return the compatibility mode that accepted the candidate
   * @throws IllegalStateException if the candidate is rejected or the check is not possible
   */
  String check(String subject, String column) throws IOException, InterruptedException {
    // The API returns only metadata of a subject, so the schema text comes from the registry.
    String registered =
        send(
                "Schema Registry",
                HttpRequest.newBuilder(
                        registry.resolve("/subjects/" + subject + "/versions/latest"))
                    .GET())
            .path("schema")
            .asText();
    String candidate = CandidateSchema.withOptionalString(registered, column);
    JsonNode verdict =
        send(
            "compatibility check",
            HttpRequest.newBuilder(
                    api.resolve("/api/v1/schemas/" + subject + "/compatibility-check"))
                .header("Authorization", "Bearer " + token())
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .header("Content-Type", "application/json")
                .POST(
                    HttpRequest.BodyPublishers.ofString(
                        JSON.writeValueAsString(Map.of("schema", candidate)))));
    if (!verdict.path("compatible").asBoolean()) {
      throw new IllegalStateException("the compatibility check gave no verdict");
    }
    return verdict.path("compatibilityLevel").asText();
  }

  private String token() throws IOException, InterruptedException {
    Map<String, String> form =
        Map.of(
            "grant_type", "client_credentials",
            "client_id", "cdc-operator",
            "client_secret", clientSecret,
            "scope", "cdc:read cdc:write");
    String body =
        form.entrySet().stream()
            .map(e -> e.getKey() + "=" + URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8))
            .collect(Collectors.joining("&"));
    return send(
            "token endpoint",
            HttpRequest.newBuilder(issuer)
                .header("Content-Type", "application/x-www-form-urlencoded")
                .POST(HttpRequest.BodyPublishers.ofString(body)))
        .path("access_token")
        .asText();
  }

  private JsonNode send(String what, HttpRequest.Builder request)
      throws IOException, InterruptedException {
    HttpResponse<String> response =
        http.send(request.timeout(TIMEOUT).build(), HttpResponse.BodyHandlers.ofString());
    JsonNode body = parse(response.body());
    if (response.statusCode() != 200) {
      // errorCode of the API's error envelope, for example SCHEMA_INCOMPATIBLE.
      throw new IllegalStateException(
          what
              + " returned HTTP "
              + response.statusCode()
              + " "
              + body.path("errorCode").asText(""));
    }
    return body;
  }

  private static JsonNode parse(String body) {
    try {
      return JSON.readTree(body);
    } catch (JsonProcessingException notJson) {
      return JSON.missingNode();
    }
  }
}
