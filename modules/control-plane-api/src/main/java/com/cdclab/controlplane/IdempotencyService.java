package com.cdclab.controlplane;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.function.Supplier;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

@Service
public class IdempotencyService {
  private static final JsonMapper JSON =
      JsonMapper.builder().enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS).build();
  private final JdbcClient db;
  private final Counter created;
  private final Counter replayed;
  private final Counter conflicts;

  public IdempotencyService(JdbcClient db, MeterRegistry registry) {
    this.db = db;
    created = counter(registry, "new");
    replayed = counter(registry, "replayed");
    conflicts = counter(registry, "conflict");
  }

  private static Counter counter(MeterRegistry registry, String result) {
    return Counter.builder("control.plane.idempotency")
        .description("Mutating requests by what their Idempotency-Key led to")
        .tag("result", result)
        .register(registry);
  }

  public record Result(int status, String body) {}

  private record Stored(String hash, String status, int http, String body) {}

  static String hash(String method, String path, String body) {
    try {
      String canonical =
          body == null || body.isBlank()
              ? ""
              : JSON.writeValueAsString(JSON.readValue(body, Object.class));
      return HexFormat.of()
          .formatHex(
              MessageDigest.getInstance("SHA-256")
                  .digest(
                      (method + "\n" + path + "\n" + canonical).getBytes(StandardCharsets.UTF_8)));
    } catch (JacksonException ex) {
      throw new ApiFailure(400, "VALIDATION_ERROR");
    } catch (NoSuchAlgorithmException ex) {
      throw new IllegalStateException(ex);
    }
  }

  // The claim must commit before dispatch. Never wrap this method in a transaction with the
  // mutation.
  public ResponseEntity<String> execute(
      String client, String key, String method, String path, String body, Supplier<Result> work) {
    if (key == null || key.isBlank()) {
      throw new ApiFailure(400, "MISSING_IDEMPOTENCY_KEY");
    }
    if (key.length() > 128) {
      throw new ApiFailure(400, "VALIDATION_ERROR");
    }
    String digest = hash(method, path, body);
    var owner =
        db.sql(
                """
                INSERT INTO idempotency_records (client_id,idempotency_key,request_method,request_path,request_hash,status)
                VALUES (?,?,?,?,?,'IN_PROGRESS')
                ON CONFLICT(client_id,idempotency_key) DO UPDATE SET request_method=excluded.request_method,
                request_path=excluded.request_path, request_hash=excluded.request_hash, status='IN_PROGRESS',
                response_status=null,response_body=null,created_at=now(),expires_at=excluded.expires_at
                WHERE idempotency_records.expires_at<=now() RETURNING created_at
                """)
            .params(client, key, method, path, digest)
            .query(java.sql.Timestamp.class)
            .optional();
    if (owner.isEmpty()) {
      Stored stored =
          db.sql(
                  "SELECT request_hash,status,response_status,response_body::text FROM idempotency_records WHERE client_id=? AND idempotency_key=?")
              .params(client, key)
              .query((rs, n) ->
                  new Stored(rs.getString(1), rs.getString(2), rs.getInt(3), rs.getString(4)))
              .single();
      if (!MessageDigest.isEqual(
          stored.hash().getBytes(StandardCharsets.US_ASCII),
          digest.getBytes(StandardCharsets.US_ASCII))) {
        conflicts.increment();
        throw new ApiFailure(409, "IDEMPOTENCY_PAYLOAD_MISMATCH");
      }
      if (!stored.status().equals("COMPLETED")) {
        conflicts.increment();
        throw new ApiFailure(409, "IDEMPOTENCY_IN_PROGRESS");
      }
      replayed.increment();
      return ResponseEntity.status(stored.http())
          .header("X-Idempotency-Replayed", "true")
          .contentType(org.springframework.http.MediaType.APPLICATION_JSON)
          .body(stored.body());
    }
    created.increment();
    Result result = work.get();
    int changed =
        db.sql(
                "UPDATE idempotency_records SET status='COMPLETED',response_status=?,response_body=CAST(? AS jsonb) WHERE client_id=? AND idempotency_key=? AND created_at=?")
            .params(result.status(), result.body(), client, key, owner.get())
            .update();
    if (changed != 1) {
      throw new ApiFailure(409, "IDEMPOTENCY_IN_PROGRESS");
    }
    return ResponseEntity.status(result.status())
        .contentType(org.springframework.http.MediaType.APPLICATION_JSON)
        .body(result.body());
  }

  @Scheduled(fixedDelay = 3600000)
  public void purge() {
    db.sql("DELETE FROM idempotency_records WHERE expires_at<=now()").update();
  }
}
