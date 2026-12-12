package com.cdclab.controlplane;

import com.cdclab.observability.ErrorResponse;
import com.cdclab.observability.RequestLogBuffer;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import tools.jackson.databind.json.JsonMapper;

@RestController
@RequestMapping(value = "/api/v1/sources", produces = "application/json")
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
public class SourceController {
  record Reason(String reason) {}

  private static final JsonMapper JSON = new JsonMapper();
  private final SourceLifecycle service;
  private final IdempotencyService keys;

  SourceController(SourceLifecycle service, IdempotencyService keys) {
    this.service = service;
    this.keys = keys;
  }

  private static UUID id(String text) {
    if (text.matches("[a-fA-F0-9]{8}(-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}")) {
      return UUID.fromString(text);
    }
    throw new ApiFailure(400, "INVALID_UUID");
  }

  private ResponseEntity<String> execute(
      String actor, String key, Object body, int status, java.util.function.Supplier<Object> work) {
    var req =
        ((org.springframework.web.context.request.ServletRequestAttributes)
                org.springframework.web.context.request.RequestContextHolder
                    .currentRequestAttributes())
            .getRequest();
    return keys.execute(
        actor,
        key,
        req.getMethod(),
        req.getRequestURI(),
        body == null ? null : JSON.writeValueAsString(body),
        () -> {
          try {
            return new IdempotencyService.Result(status, JSON.writeValueAsString(work.get()));
          } catch (ApiFailure failure) {
            org.slf4j.LoggerFactory.getLogger(SourceController.class)
                .warn("Source mutation rejected");
            var logs = (RequestLogBuffer) req.getAttribute(RequestLogBuffer.class.getName());
            return new IdempotencyService.Result(
                failure.status,
                JSON.writeValueAsString(
                    ErrorResponse.from(failure.code, failure.code.replace('_', ' '), logs)));
          }
        });
  }

  @PostMapping("")
  @PreAuthorize("hasAuthority('SCOPE_cdc:write')")
  @ApiResponse(
      responseCode = "201",
      description = "register source",
      content = @Content(schema = @Schema(implementation = SourceLifecycle.Created.class)))
  public ResponseEntity<String> register(
      @RequestBody SourceValidation.Registration body,
      @AuthenticationPrincipal Jwt principal,
      @io.swagger.v3.oas.annotations.Parameter(required = true)
          @RequestHeader(name = "Idempotency-Key", required = false)
          String key) {
    String actor = principal.getClaimAsString("client_id");
    return execute(actor, key, body, 201, () -> service.register(body, actor));
  }

  @GetMapping("/{sourceId}")
  @PreAuthorize("hasAuthority('SCOPE_cdc:read')")
  @ApiResponse(
      responseCode = "200",
      description = "detail source",
      content = @Content(schema = @Schema(implementation = SourceLifecycle.Detail.class)))
  public SourceLifecycle.Detail detail(@PathVariable("sourceId") String sourceId) {
    return service.get(id(sourceId));
  }

  @PostMapping("/{sourceId}/pause")
  @PreAuthorize("hasAuthority('SCOPE_cdc:write')")
  @ApiResponse(
      responseCode = "200",
      description = "pause source",
      content = @Content(schema = @Schema(implementation = SourceLifecycle.Changed.class)))
  public ResponseEntity<String> pause(
      @PathVariable("sourceId") String sourceId,
      @RequestBody Reason body,
      @AuthenticationPrincipal Jwt principal,
      @io.swagger.v3.oas.annotations.Parameter(required = true)
          @RequestHeader(name = "Idempotency-Key", required = false)
          String key) {
    String actor = principal.getClaimAsString("client_id");
    return execute(actor, key, body, 200, () -> service.transition(id(sourceId), actor, true));
  }

  @PostMapping("/{sourceId}/resume")
  @PreAuthorize("hasAuthority('SCOPE_cdc:write')")
  @ApiResponse(
      responseCode = "200",
      description = "resume source",
      content = @Content(schema = @Schema(implementation = SourceLifecycle.Changed.class)))
  public ResponseEntity<String> resume(
      @PathVariable("sourceId") String sourceId,
      @RequestBody Reason body,
      @AuthenticationPrincipal Jwt principal,
      @io.swagger.v3.oas.annotations.Parameter(required = true)
          @RequestHeader(name = "Idempotency-Key", required = false)
          String key) {
    String actor = principal.getClaimAsString("client_id");
    return execute(actor, key, body, 200, () -> service.transition(id(sourceId), actor, false));
  }

  @DeleteMapping("/{sourceId}")
  @PreAuthorize("hasAuthority('SCOPE_cdc:admin')")
  @ApiResponse(
      responseCode = "200",
      description = "delete source",
      content = @Content(schema = @Schema(implementation = SourceLifecycle.Deleted.class)))
  public ResponseEntity<String> delete(
      @PathVariable("sourceId") String sourceId,
      @AuthenticationPrincipal Jwt principal,
      @io.swagger.v3.oas.annotations.Parameter(required = true)
          @RequestHeader(name = "Idempotency-Key", required = false)
          String key) {
    String actor = principal.getClaimAsString("client_id");
    return execute(actor, key, null, 200, () -> service.delete(id(sourceId), actor));
  }
}
