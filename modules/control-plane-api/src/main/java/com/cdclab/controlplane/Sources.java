package com.cdclab.controlplane;

import com.cdclab.observability.ErrorResponse;
import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;
import io.swagger.v3.oas.annotations.security.SecurityRequirement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@SecurityRequirement(name = "bearerAuth")
public class Sources {
  public record Source(
      UUID sourceId,
      String name,
      String connectorName,
      String status,
      String dbName,
      String slotName,
      Instant createdAt,
      Instant updatedAt) {}

  private final JdbcClient db;
  private final CursorCodec codec;

  public Sources(JdbcClient db, CursorCodec codec) {
    this.db = db;
    this.codec = codec;
  }

  @GetMapping(value = "/api/v1/sources", produces = "application/json")
  @ApiResponse(
      responseCode = "400",
      description = "Request failed",
      content =
          @Content(
              mediaType = "application/json",
              schema = @Schema(implementation = ErrorResponse.class)))
  @ApiResponse(
      responseCode = "401",
      description = "Request failed",
      content =
          @Content(
              mediaType = "application/json",
              schema = @Schema(implementation = ErrorResponse.class)))
  @ApiResponse(
      responseCode = "403",
      description = "Request failed",
      content =
          @Content(
              mediaType = "application/json",
              schema = @Schema(implementation = ErrorResponse.class)))
  @ApiResponse(
      responseCode = "500",
      description = "Request failed",
      content =
          @Content(
              mediaType = "application/json",
              schema = @Schema(implementation = ErrorResponse.class)))
  @ApiResponse(responseCode = "200", description = "Sources", useReturnTypeSchema = true)
  public CollectionPage<Source> list(
      @RequestParam(name = "limit", required = false)
          @Schema(type = "integer", minimum = "1", maximum = "100", defaultValue = "20")
          String requested,
      @RequestParam(name = "cursor", required = false) String cursor,
      @RequestParam(name = "status", required = false) String status) {
    int limit;
    try {
      limit = requested == null ? 20 : Integer.parseInt(requested);
    } catch (NumberFormatException ex) {
      throw new ApiFailure(400, "INVALID_LIMIT");
    }
    if (limit < 1 || limit > 100) {
      throw new ApiFailure(400, "INVALID_LIMIT");
    }
    CursorCodec.Position p = cursor == null ? null : codec.decode(cursor);
    List<Source> rows =
        db.sql(
                """
                SELECT source_id,name,connector_name,status,db_name,slot_name,created_at,updated_at
                FROM cdc_sources WHERE status <> 'DELETED' AND (:status::varchar IS NULL OR status=:status)
                AND (:at::timestamptz IS NULL OR (created_at,source_id)<(:at,:id))
                ORDER BY created_at DESC,source_id DESC LIMIT :size
                """)
            .param("status", status)
            .param("at", p == null ? null : Timestamp.from(p.createdAt()))
            .param("id", p == null ? null : p.id())
            .param("size", limit + 1)
            .query((rs, n) ->
                new Source(
                    rs.getObject(1, UUID.class),
                    rs.getString(2),
                    rs.getString(3),
                    rs.getString(4),
                    rs.getString(5),
                    rs.getString(6),
                    rs.getTimestamp(7).toInstant(),
                    rs.getTimestamp(8).toInstant()))
            .list();
    String next = null;
    if (rows.size() > limit) {
      Source last = rows.get(limit - 1);
      next = codec.encode(new CursorCodec.Position(last.createdAt(), last.sourceId()));
    }
    return new CollectionPage<>(
        rows.subList(0, Math.min(limit, rows.size())),
        new CollectionPage.Page(limit, next, next != null));
  }
}
