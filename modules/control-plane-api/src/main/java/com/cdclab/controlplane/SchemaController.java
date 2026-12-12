package com.cdclab.controlplane;

import com.cdclab.observability.ErrorResponse;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import java.util.List;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.json.JsonMapper;

@RestController
@RequestMapping(value = "/api/v1", produces = "application/json")
@SecurityRequirement(name = "bearerAuth")
@ApiResponse(
    responseCode = "400",
    description = "Request failed",
    content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
@ApiResponse(
    responseCode = "401",
    description = "Request failed",
    content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
@ApiResponse(
    responseCode = "403",
    description = "Request failed",
    content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
@ApiResponse(
    responseCode = "404",
    description = "Request failed",
    content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
@ApiResponse(
    responseCode = "409",
    description = "Request failed",
    content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
@ApiResponse(
    responseCode = "422",
    description = "Request failed",
    content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
@ApiResponse(
    responseCode = "502",
    description = "Request failed",
    content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
@ApiResponse(
    responseCode = "503",
    description = "Request failed",
    content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
@ApiResponse(
    responseCode = "500",
    description = "Request failed",
    content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
class SchemaController {

  private final Mutations keys;
  private final String registry;
  private static final JsonMapper JSON = new JsonMapper();
  private final java.net.http.HttpClient http =
      java.net.http.HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(3)).build();

  SchemaController(
      Mutations keys,
      @org.springframework.beans.factory.annotation.Value(
              "${cdc.registry:http://schema-registry:8081}")
          String registry) {
    this.keys = keys;
    this.registry = registry;
  }

  record Mode(String compatibility) {}

  record Candidate(String schema) {}

  record Metadata(
      String subject,
      String compatibilityLevel,
      int latestVersion,
      int schemaId,
      String schemaType) {}

  record Updated(String subject, String compatibility) {}

  record Check(String subject, String compatibilityLevel, boolean compatible) {}

  private static final List<String> MODES =
      List.of(
          "BACKWARD",
          "FORWARD",
          "FULL",
          "NONE",
          "BACKWARD_TRANSITIVE",
          "FORWARD_TRANSITIVE",
          "FULL_TRANSITIVE");

  private static ApiFailure failure() {
    return new ApiFailure(502, "SCHEMA_REGISTRY_ERROR");
  }

  private static ApiFailure invalid() {
    return new ApiFailure(400, "VALIDATION_ERROR");
  }

  private static void validate(String subject) {
    if (!subject.matches("[A-Za-z0-9_][A-Za-z0-9._-]{0,248}")) {
      throw invalid();
    }
  }

  private tools.jackson.databind.JsonNode request(String method, String path, Object body) {
    var req =
        java.net.http.HttpRequest.newBuilder(java.net.URI.create(registry + path))
            .timeout(java.time.Duration.ofSeconds(10))
            .header("Content-Type", "application/vnd.schemaregistry.v1+json")
            .method(
                method,
                body == null
                    ? java.net.http.HttpRequest.BodyPublishers.noBody()
                    : java.net.http.HttpRequest.BodyPublishers.ofString(
                        JSON.writeValueAsString(body)))
            .build();
    try {
      var result = http.send(req, java.net.http.HttpResponse.BodyHandlers.ofString());
      return switch (result.statusCode()) {
        case 200 -> JSON.readTree(result.body());
        case 404 -> throw new ApiFailure(404, "SCHEMA_SUBJECT_NOT_FOUND");
        case 422 -> throw invalid();
        default -> throw failure();
      };
    } catch (tools.jackson.core.JacksonException ex) {
      throw failure();
    } catch (InterruptedException ex) {
      Thread.currentThread().interrupt();
      throw new ApiFailure(503, "SCHEMA_REGISTRY_UNREACHABLE");
    } catch (java.io.IOException ex) {
      throw new ApiFailure(503, "SCHEMA_REGISTRY_UNREACHABLE");
    }
  }

  private String mode(String subject) {
    String level =
        request("GET", "/config/" + subject + "?defaultToGlobal=true", null)
            .path("compatibilityLevel")
            .asString("");
    if (!MODES.contains(level)) {
      throw failure();
    }
    return level;
  }

  private tools.jackson.databind.JsonNode latest(String subject) {
    validate(subject);
    return request("GET", "/subjects/" + subject + "/versions/latest", null);
  }

  @GetMapping("/schemas/{subject}")
  @PreAuthorize("hasAuthority('SCOPE_cdc:read')")
  @ApiResponse(
      responseCode = "200",
      description = "Subject compatibility",
      useReturnTypeSchema = true)
  public Metadata schema(@PathVariable("subject") String subject) {
    var info = latest(subject);
    return new Metadata(
        subject,
        mode(subject),
        info.path("version").asInt(),
        info.path("id").asInt(),
        info.path("schemaType").asString("AVRO"));
  }

  @PutMapping("/schemas/{subject}/compatibility")
  @PreAuthorize("hasAuthority('SCOPE_cdc:write')")
  @ApiResponse(
      responseCode = "200",
      description = "Success",
      content = @Content(schema = @Schema(implementation = Updated.class)))
  public ResponseEntity<String> configure(
      @PathVariable("subject") String subject,
      @RequestBody Mode body,
      @AuthenticationPrincipal Jwt principal,
      @io.swagger.v3.oas.annotations.Parameter(required = true)
          @RequestHeader(name = "Idempotency-Key", required = false)
          String key) {
    if ("NONE".equals(body.compatibility()) && !SecurityConfig.allowed(principal, "cdc:admin")) {
      throw new ApiFailure(403, "FORBIDDEN");
    }
    return keys.execute(
        principal.getClaimAsString("client_id"),
        key,
        body,
        200,
        () -> {
          if (body.compatibility() == null || !MODES.contains(body.compatibility())) {
            throw new ApiFailure(400, "INVALID_COMPATIBILITY_MODE");
          }
          latest(subject);
          request("PUT", "/config/" + subject, body);
          return new Updated(subject, body.compatibility());
        });
  }

  @PostMapping("/schemas/{subject}/compatibility-check")
  @PreAuthorize("hasAuthority('SCOPE_cdc:write')")
  @ApiResponse(
      responseCode = "200",
      description = "Success",
      content = @Content(schema = @Schema(implementation = Check.class)))
  public ResponseEntity<String> check(
      @PathVariable("subject") String subject,
      @RequestBody Candidate body,
      @AuthenticationPrincipal Jwt principal,
      @io.swagger.v3.oas.annotations.Parameter(required = true)
          @RequestHeader(name = "Idempotency-Key", required = false)
          String key) {
    return keys.execute(
        principal.getClaimAsString("client_id"),
        key,
        body,
        200,
        () -> {
          if (body.schema() == null || body.schema().isBlank()) {
            throw invalid();
          }
          latest(subject);
          String level = mode(subject);
          String suffix = level.endsWith("_TRANSITIVE") ? "/versions" : "/versions/latest";
          var result =
              request(
                  "POST", "/compatibility/subjects/" + subject + suffix + "?verbose=true", body);
          if (!result.path("is_compatible").isBoolean()) {
            throw failure();
          }
          if (!result.path("is_compatible").asBoolean()) {
            for (var message : result.path("messages")) {
              if (message.asString().startsWith("Invalid schema")) {
                throw invalid();
              }
              var request =
                  ((org.springframework.web.context.request.ServletRequestAttributes)
                          org.springframework.web.context.request.RequestContextHolder
                              .currentRequestAttributes())
                      .getRequest();
              var logs =
                  (com.cdclab.observability.RequestLogBuffer)
                      request.getAttribute(
                          com.cdclab.observability.RequestLogBuffer.class.getName());
              logs.record(
                  new com.cdclab.observability.LogEntry(
                      java.time.Instant.now(),
                      "WARN",
                      "SchemaController",
                      logs.correlationId().toString(),
                      "Registry: " + message.asString()));
            }
            throw new ApiFailure(422, "SCHEMA_INCOMPATIBLE");
          }
          return new Check(subject, level, true);
        });
  }
}
