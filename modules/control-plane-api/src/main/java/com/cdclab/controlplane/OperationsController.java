package com.cdclab.controlplane;

import com.cdclab.observability.ErrorResponse;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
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
    responseCode = "500",
    description = "Request failed",
    content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
@ApiResponse(
    responseCode = "503",
    description = "Request failed",
    content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
class OperationsController {

  private final JdbcClient db;
  private final JdbcClient source;
  private final Mutations keys;
  private final org.springframework.transaction.support.TransactionTemplate transaction;
  private static final JsonMapper JSON = new JsonMapper();

  OperationsController(
      JdbcClient db,
      Mutations keys,
      org.springframework.transaction.PlatformTransactionManager manager,
      @org.springframework.beans.factory.annotation.Value(
              "${cdc.source-url:jdbc:postgresql://postgres-source:5432/retail}")
          String url,
      @org.springframework.beans.factory.annotation.Value("${CDC_SIGNAL_WRITER_PASSWORD}")
          String password) {
    this.db = db;
    this.keys = keys;
    transaction = new org.springframework.transaction.support.TransactionTemplate(manager);
    source =
        JdbcClient.create(
            new org.springframework.jdbc.datasource.DriverManagerDataSource(
                url, "cp_signal_writer", password));
  }

  record SnapshotRequest(List<String> dataCollections, String additionalCondition) {
    SnapshotRequest {
      if (!java.util.Objects.isNull(additionalCondition)
          || dataCollections == null
          || dataCollections.isEmpty()
          || dataCollections.stream().anyMatch(java.util.Objects::isNull)
          || dataCollections.stream().distinct().count() != dataCollections.size()) {
        throw invalid();
      }
      dataCollections = List.copyOf(dataCollections);
    }
  }

  record Accepted(
      UUID snapshotId,
      UUID sourceId,
      String signalId,
      List<String> dataCollections,
      String status,
      Instant requestedAt) {
    Accepted {
      dataCollections = List.copyOf(dataCollections);
    }
  }

  private static ApiFailure invalid() {
    return new ApiFailure(400, "VALIDATION_ERROR");
  }

  private static ApiFailure missing() {
    return new ApiFailure(404, "SOURCE_NOT_FOUND");
  }

  private static ApiFailure conflict() {
    return new ApiFailure(409, "INVALID_STATE_TRANSITION");
  }

  @PostMapping("/sources/{sourceId}/snapshots")
  @PreAuthorize("hasAuthority('SCOPE_cdc:write')")
  @ApiResponse(
      responseCode = "202",
      description = "Success",
      content = @Content(schema = @Schema(implementation = Accepted.class)))
  public ResponseEntity<String> snapshot(
      @PathVariable("sourceId") String sourceId,
      @RequestBody SnapshotRequest body,
      @AuthenticationPrincipal Jwt principal,
      @io.swagger.v3.oas.annotations.Parameter(required = true)
          @RequestHeader(name = "Idempotency-Key", required = false)
          String key) {
    String actor = principal.getClaimAsString("client_id");
    return keys.execute(
        actor,
        key,
        body,
        202,
        () -> transaction.execute(tx -> queue(Mutations.id(sourceId), body, actor)));
  }

  private Accepted queue(UUID sourceId, SnapshotRequest body, String actor) {
    var tables =
        db.sql("SELECT status,table_include_list FROM cdc_sources WHERE source_id=? FOR UPDATE")
            .param(sourceId)
            .query((rs, n) -> {
              if (!"RUNNING".equals(rs.getString(1))) {
                throw conflict();
              }
              return List.of(rs.getString(2).split(","));
            })
            .optional()
            .orElseThrow(OperationsController::missing);
    var requested = body.dataCollections();
    if (!tables.containsAll(requested)
        || requested.stream()
            .anyMatch(t ->
                !List.of(
                        "public.products",
                        "public.orders",
                        "public.order_items",
                        "public.price_changes")
                    .contains(t))) {
      throw new ApiFailure(422, "UNSUPPORTED_COLLECTION");
    }
    UUID snapshot = UUID.randomUUID();
    String signal = "sig-" + snapshot;
    Instant at =
        db.sql(
                "INSERT INTO snapshot_requests(snapshot_id,source_id,signal_id,tables_json,status,requested_by) VALUES(?,?,?,CAST(? AS jsonb),'REQUESTED',?) RETURNING requested_at")
            .params(snapshot, sourceId, signal, JSON.writeValueAsString(requested), actor)
            .query(java.sql.Timestamp.class)
            .single()
            .toInstant();
    db.sql(
            "INSERT INTO connector_audit_events(source_id,correlation_id,action,actor,outcome) VALUES(?,?,'SNAPSHOT',?,'SUCCESS')")
        .params(sourceId, org.slf4j.MDC.get(com.cdclab.observability.CorrelationId.MDC_KEY), actor)
        .update();
    try {
      source
          .sql("INSERT INTO public.debezium_signal(id,type,data) VALUES (?,'execute-snapshot',?)")
          .params(
              signal,
              JSON.writeValueAsString(Map.of("type", "incremental", "data-collections", requested)))
          .update();
    } catch (org.springframework.dao.DataAccessException e) {
      throw new ApiFailure(503, "SOURCE_DB_UNREACHABLE");
    }
    return new Accepted(snapshot, sourceId, signal, requested, "REQUESTED", at);
  }

  record Start(String experimentType, UUID sourceId) {}

  record Finish(String status, Map<String, Double> summary) {
    Finish {
      if (summary == null
          || summary.values().stream().anyMatch(v -> v == null || !Double.isFinite(v))) {
        throw invalid();
      }
      summary = Map.copyOf(summary);
    }
  }

  record Run(UUID experimentId, String status, Instant startedAt, Instant endedAt) {}

  @PostMapping("/experiments")
  @PreAuthorize("hasAuthority('SCOPE_cdc:write')")
  @ApiResponse(
      responseCode = "201",
      description = "Success",
      content = @Content(schema = @Schema(implementation = Run.class)))
  public ResponseEntity<String> start(
      @RequestBody Start body,
      @AuthenticationPrincipal Jwt principal,
      @io.swagger.v3.oas.annotations.Parameter(required = true)
          @RequestHeader(name = "Idempotency-Key", required = false)
          String key) {
    return keys.execute(
        principal.getClaimAsString("client_id"),
        key,
        body,
        201,
        () -> {
          if (body.experimentType() == null
              || !List.of(
                      "connector_outage",
                      "worker_crash",
                      "schema_evolution",
                      "incremental_snapshot",
                      "sink_outage")
                  .contains(body.experimentType())) {
            throw invalid();
          }
          try {
            return db.sql(
                    "INSERT INTO experiment_runs(source_id,experiment_type,status) VALUES(?,?,'RUNNING') RETURNING experiment_id,started_at")
                .params(body.sourceId(), body.experimentType())
                .query((rs, n) ->
                    new Run(
                        rs.getObject(1, UUID.class),
                        "RUNNING",
                        rs.getTimestamp(2).toInstant(),
                        null))
                .single();
          } catch (org.springframework.dao.DataIntegrityViolationException ex) {
            throw missing();
          }
        });
  }

  @PatchMapping("/experiments/{experimentId}")
  @PreAuthorize("hasAuthority('SCOPE_cdc:write')")
  @ApiResponse(
      responseCode = "200",
      description = "Success",
      content = @Content(schema = @Schema(implementation = Run.class)))
  public ResponseEntity<String> finish(
      @PathVariable("experimentId") String experimentId,
      @RequestBody Finish body,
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
          var id = Mutations.id(experimentId);
          if (!"COMPLETED".equals(body.status()) && !"FAILED".equals(body.status())) {
            throw invalid();
          }
          return db.sql(
                  "UPDATE experiment_runs SET status=?,summary_json=CAST(? AS jsonb),ended_at=now() WHERE experiment_id=? AND status='RUNNING' RETURNING started_at,ended_at")
              .params(body.status(), JSON.writeValueAsString(body.summary()), id)
              .query((rs, n) ->
                  new Run(
                      id,
                      body.status(),
                      rs.getTimestamp(1).toInstant(),
                      rs.getTimestamp(2).toInstant()))
              .optional()
              .orElseThrow(() ->
                  db.sql("SELECT EXISTS(SELECT 1 FROM experiment_runs WHERE experiment_id=?)")
                          .param(id)
                          .query(Boolean.class)
                          .single()
                      ? conflict()
                      : new ApiFailure(404, "EXPERIMENT_NOT_FOUND"));
        });
  }
}
