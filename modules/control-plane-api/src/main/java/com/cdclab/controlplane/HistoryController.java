package com.cdclab.controlplane;

import com.cdclab.observability.ErrorResponse;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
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
    responseCode = "500",
    description = "Request failed",
    content = @Content(schema = @Schema(implementation = ErrorResponse.class)))
class HistoryController {

  private static final JsonMapper JSON = new JsonMapper();
  private final JdbcClient db;
  private final CursorCodec codec;

  HistoryController(JdbcClient db, CursorCodec codec) {
    this.db = db;
    this.codec = codec;
  }

  private record Row<T>(T item, CursorCodec.Position position) {}

  private static Instant ts(java.sql.ResultSet rs, int n) throws java.sql.SQLException {
    return rs.getTimestamp(n).toInstant();
  }

  private static Instant instant(java.sql.Timestamp stamp) {
    return stamp == null ? null : stamp.toInstant();
  }

  private static tools.jackson.databind.JsonNode json(String text) {
    return text == null ? null : JSON.readTree(text);
  }

  private <T> CollectionPage<T> page(
      JdbcClient.StatementSpec query,
      String limit,
      String cursor,
      org.springframework.jdbc.core.RowMapper<T> mapper) {
    int size = CollectionPage.limit(limit);
    var position = cursor == null ? null : codec.decode(cursor);
    List<Row<T>> rows =
        query
            .param("at", position == null ? null : java.sql.Timestamp.from(position.createdAt()))
            .param("id", position == null ? null : position.id())
            .param("size", size + 1)
            .query((rs, n) ->
                new Row<>(
                    mapper.mapRow(rs, n),
                    new CursorCodec.Position(ts(rs, 2), rs.getObject(1, UUID.class))))
            .list();
    boolean more = rows.size() > size;
    return new CollectionPage<>(
        rows.stream().limit(size).map(Row::item).toList(),
        new CollectionPage.Page(
            size, more ? codec.encode(rows.get(size - 1).position()) : null, more));
  }

  record Audit(
      UUID auditId,
      UUID sourceId,
      String action,
      String actor,
      String outcome,
      String correlationId,
      Instant createdAt) {}

  @GetMapping("/audits")
  @PreAuthorize("hasAuthority('SCOPE_cdc:read')")
  @ApiResponse(responseCode = "200", description = "Page of audits", useReturnTypeSchema = true)
  public CollectionPage<Audit> audits(
      @RequestParam(name = "sourceId", required = false) String sourceId,
      @RequestParam(name = "limit", required = false)
          @Schema(type = "integer", minimum = "1", maximum = "100", defaultValue = "20")
          String limit,
      @RequestParam(name = "cursor", required = false) String cursor) {

    return page(
        db.sql(
                """
                SELECT audit_id,created_at,h.* FROM connector_audit_events h WHERE
                (:sourceId::uuid IS NULL OR source_id=:sourceId) AND
                (:at::timestamptz IS NULL OR (created_at,audit_id)<(:at,:id))
                ORDER BY created_at DESC,audit_id DESC LIMIT :size
                """)
            .param("sourceId", sourceId == null ? null : Mutations.id(sourceId)),
        limit,
        cursor,
        (rs, n) ->
            new Audit(
                rs.getObject(1, UUID.class),
                rs.getObject("source_id", UUID.class),
                rs.getString("action"),
                rs.getString("actor"),
                rs.getString("outcome"),
                rs.getString("correlation_id"),
                ts(rs, 2)));
  }

  record AlertEvent(
      UUID alertEventId,
      String alertName,
      String severity,
      String status,
      Instant startsAt,
      Instant endsAt,
      Instant receivedAt) {}

  @GetMapping("/alerts")
  @PreAuthorize("hasAuthority('SCOPE_cdc:read')")
  @ApiResponse(responseCode = "200", description = "Page of alerts", useReturnTypeSchema = true)
  public CollectionPage<AlertEvent> alerts(
      @RequestParam(name = "alertName", required = false) String alertName,
      @RequestParam(name = "status", required = false) String status,
      @RequestParam(name = "limit", required = false)
          @Schema(type = "integer", minimum = "1", maximum = "100", defaultValue = "20")
          String limit,
      @RequestParam(name = "cursor", required = false) String cursor) {

    return page(
        db.sql(
                """
                SELECT alert_event_id,received_at,h.* FROM alert_events h WHERE
                (:alertName::varchar IS NULL OR alert_name=:alertName) AND (:status::varchar IS NULL OR status=:status) AND
                (:at::timestamptz IS NULL OR (received_at,alert_event_id)<(:at,:id))
                ORDER BY received_at DESC,alert_event_id DESC LIMIT :size
                """)
            .param("alertName", alertName)
            .param("status", status),
        limit,
        cursor,
        (rs, n) ->
            new AlertEvent(
                rs.getObject(1, UUID.class),
                rs.getString("alert_name"),
                rs.getString("severity"),
                rs.getString("status"),
                rs.getTimestamp("starts_at").toInstant(),
                instant(rs.getTimestamp("ends_at")),
                ts(rs, 2)));
  }

  record Failure(
      String topic,
      int partition,
      long offset,
      String errorClass,
      String sanitizedReason,
      Instant failedAt) {}

  @GetMapping("/dlq")
  @PreAuthorize("hasAuthority('SCOPE_cdc:read')")
  @ApiResponse(responseCode = "200", description = "Page of dlq", useReturnTypeSchema = true)
  public CollectionPage<Failure> dlq(
      @RequestParam(name = "limit", required = false)
          @Schema(type = "integer", minimum = "1", maximum = "100", defaultValue = "20")
          String limit,
      @RequestParam(name = "cursor", required = false) String cursor) {

    return page(
        db.sql(
            """
            SELECT dlq_event_id,indexed_at,h.* FROM dlq_events h WHERE

            (:at::timestamptz IS NULL OR (indexed_at,dlq_event_id)<(:at,:id))
            ORDER BY indexed_at DESC,dlq_event_id DESC LIMIT :size
            """),
        limit,
        cursor,
        (rs, n) ->
            new Failure(
                rs.getString("source_topic"),
                rs.getInt("source_partition"),
                rs.getLong("source_offset"),
                rs.getString("error_class"),
                rs.getString("sanitized_reason"),
                rs.getTimestamp("failed_at").toInstant()));
  }

  record Experiment(
      UUID experimentId,
      UUID sourceId,
      String experimentType,
      String status,
      Instant startedAt,
      Instant endedAt,
      tools.jackson.databind.JsonNode summary) {}

  @GetMapping("/experiments")
  @PreAuthorize("hasAuthority('SCOPE_cdc:read')")
  @ApiResponse(
      responseCode = "200",
      description = "Page of experiments",
      useReturnTypeSchema = true)
  public CollectionPage<Experiment> experiments(
      @RequestParam(name = "limit", required = false)
          @Schema(type = "integer", minimum = "1", maximum = "100", defaultValue = "20")
          String limit,
      @RequestParam(name = "cursor", required = false) String cursor) {

    return page(
        db.sql(
            """
            SELECT experiment_id,started_at,h.* FROM experiment_runs h WHERE

            (:at::timestamptz IS NULL OR (started_at,experiment_id)<(:at,:id))
            ORDER BY started_at DESC,experiment_id DESC LIMIT :size
            """),
        limit,
        cursor,
        (rs, n) ->
            new Experiment(
                rs.getObject(1, UUID.class),
                rs.getObject("source_id", UUID.class),
                rs.getString("experiment_type"),
                rs.getString("status"),
                ts(rs, 2),
                instant(rs.getTimestamp("ended_at")),
                json(rs.getString("summary_json"))));
  }

  record Snapshot(
      UUID snapshotId,
      String signalId,
      List<String> dataCollections,
      String status,
      String requestedBy,
      Instant requestedAt,
      Instant completedAt) {
    Snapshot {
      dataCollections = List.copyOf(dataCollections);
    }
  }

  @GetMapping("/sources/{sourceId}/snapshots")
  @PreAuthorize("hasAuthority('SCOPE_cdc:read')")
  @ApiResponse(responseCode = "200", description = "Page of snapshots", useReturnTypeSchema = true)
  public CollectionPage<Snapshot> snapshots(
      @PathVariable("sourceId") String sourceId,
      @RequestParam(name = "limit", required = false)
          @Schema(type = "integer", minimum = "1", maximum = "100", defaultValue = "20")
          String limit,
      @RequestParam(name = "cursor", required = false) String cursor) {
    if (!db.sql("SELECT EXISTS(SELECT 1 FROM cdc_sources WHERE source_id=?)")
        .param(Mutations.id(sourceId))
        .query(Boolean.class)
        .single()) {
      throw new ApiFailure(404, "SOURCE_NOT_FOUND");
    }
    return page(
        db.sql(
                """
                SELECT snapshot_id,requested_at,h.* FROM snapshot_requests h WHERE
                source_id=:sourceId AND
                (:at::timestamptz IS NULL OR (requested_at,snapshot_id)<(:at,:id))
                ORDER BY requested_at DESC,snapshot_id DESC LIMIT :size
                """)
            .param("sourceId", Mutations.id(sourceId)),
        limit,
        cursor,
        (rs, n) ->
            new Snapshot(
                rs.getObject(1, UUID.class),
                rs.getString("signal_id"),
                List.of(JSON.readValue(rs.getString("tables_json"), String[].class)),
                rs.getString("status"),
                rs.getString("requested_by"),
                ts(rs, 2),
                instant(rs.getTimestamp("completed_at"))));
  }
}
