package com.cdclab.controlplane;

import com.cdclab.observability.ErrorResponse;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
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

  private final SourceLifecycle service;
  private final Mutations keys;

  SourceController(SourceLifecycle service, Mutations keys) {
    this.service = service;
    this.keys = keys;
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
    return keys.execute(actor, key, body, 201, () -> service.register(body, actor));
  }

  @GetMapping("/{sourceId}")
  @PreAuthorize("hasAuthority('SCOPE_cdc:read')")
  @ApiResponse(
      responseCode = "200",
      description = "detail source",
      content = @Content(schema = @Schema(implementation = SourceLifecycle.Detail.class)))
  public SourceLifecycle.Detail detail(@PathVariable("sourceId") String sourceId) {
    return service.get(Mutations.id(sourceId));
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
    return keys.execute(
        actor, key, body, 200, () -> service.transition(Mutations.id(sourceId), actor, true));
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
    return keys.execute(
        actor, key, body, 200, () -> service.transition(Mutations.id(sourceId), actor, false));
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
    return keys.execute(actor, key, null, 200, () -> service.delete(Mutations.id(sourceId), actor));
  }
}
