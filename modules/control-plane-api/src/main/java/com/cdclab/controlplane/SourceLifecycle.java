package com.cdclab.controlplane;

import com.cdclab.observability.CorrelationId;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.slf4j.MDC;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.json.JsonMapper;

@Service
class SourceLifecycle {
  record Created(
      UUID sourceId,
      String name,
      String connectorName,
      String dbHost,
      int dbPort,
      String dbName,
      String slotName,
      String publicationName,
      List<String> tableIncludeList,
      String status,
      Instant createdAt,
      Instant updatedAt) {
    Created {
      tableIncludeList = List.copyOf(tableIncludeList);
    }
  }

  record Detail(
      UUID sourceId,
      String name,
      String connectorName,
      String status,
      ConnectClient.Status connectCluster,
      Instant createdAt,
      Instant updatedAt) {}

  record Changed(UUID sourceId, String connectorName, String status, Instant updatedAt) {}

  record Deleted(UUID sourceId, String connectorName, String status, Instant deletedAt) {}

  private record Row(
      String name,
      String connector,
      String slot,
      String status,
      Instant created,
      Instant updated) {}

  private final JdbcClient db;
  private final SourceSlots slots;
  private final ConnectClient connect;
  private final ConnectorConfigBuilder configs;
  private final TransactionTemplate transactions;
  private static final JsonMapper JSON = new JsonMapper();

  SourceLifecycle(
      JdbcClient db,
      SourceSlots slots,
      ConnectClient connect,
      ConnectorConfigBuilder configs,
      org.springframework.transaction.PlatformTransactionManager manager) {
    this.db = db;
    this.slots = slots;
    this.connect = connect;
    this.configs = configs;
    this.transactions = new TransactionTemplate(manager);
  }

  private Row lock(UUID id, boolean read) {
    var row =
        db.sql(
                "SELECT name,connector_name,slot_name,status,created_at,updated_at FROM cdc_sources WHERE source_id=? FOR UPDATE")
            .param(id)
            .query((rs, n) ->
                new Row(
                    rs.getString(1),
                    rs.getString(2),
                    rs.getString(3),
                    rs.getString(4),
                    rs.getTimestamp(5).toInstant(),
                    rs.getTimestamp(6).toInstant()))
            .optional();
    if (row.isEmpty() || (read && row.get().status().equals("DELETED"))) {
      throw new ApiFailure(404, "SOURCE_NOT_FOUND");
    }
    if (row.get().status().equals("DELETED")) {
      throw new ApiFailure(409, "INVALID_STATE_TRANSITION");
    }
    return row.get();
  }

  private Instant update(UUID id, String status) {
    return db.sql(
            "UPDATE cdc_sources SET status=?, updated_at=clock_timestamp(),deleted_at=CASE WHEN ?='DELETED' THEN clock_timestamp() END WHERE source_id=? RETURNING COALESCE(deleted_at,updated_at)")
        .params(status, status, id)
        .query(java.sql.Timestamp.class)
        .single()
        .toInstant();
  }

  Detail get(UUID id) {
    return transactions.execute(tx -> {
      var row = lock(id, true);
      var live = connect.status(row.connector());
      var state = live.connectorState();
      var updated = row.status().equals(state) ? row.updated() : update(id, state);
      return new Detail(id, row.name(), row.connector(), state, live, row.created(), updated);
    });
  }

  private void audit(UUID id, String action, String actor, String outcome) {
    db.sql(
            "INSERT INTO connector_audit_events(source_id,correlation_id,action,actor,outcome) VALUES (?,?,?,?,?)")
        .params(id, MDC.get(CorrelationId.MDC_KEY), action, actor, outcome)
        .update();
  }

  private <T> T mutate(
      UUID id, String actor, String action, java.util.function.Supplier<T> operation) {
    try {
      return transactions.execute(tx -> {
        T result = operation.get();
        audit(id, action, actor, "SUCCESS");
        return result;
      });
    } catch (DuplicateKeyException e) {
      audit(null, action, actor, "FAILURE");
      throw new ApiFailure(409, "SOURCE_ALREADY_EXISTS");
    } catch (ApiFailure e) {
      audit(null, action, actor, "FAILURE");
      throw e;
    }
  }

  Created register(SourceValidation.Registration r, String actor) {
    UUID id = UUID.randomUUID();
    return mutate(
        id,
        actor,
        "REGISTER",
        () -> {
          var connector = configs.build(r);
          var created =
              db.sql(
                      """
                      INSERT INTO cdc_sources(source_id,name,connector_name,db_host,db_port,db_name,slot_name,publication_name,table_include_list,status,config_json,created_by)
                      VALUES (?,?,?,?,?,?,?,?,?,'UNASSIGNED',CAST(? AS jsonb),?) RETURNING created_at
                      """)
                  .params(
                      id,
                      r.name(),
                      r.connectorName(),
                      r.dbHost(),
                      r.dbPort(),
                      r.dbName(),
                      r.slotName(),
                      r.publicationName(),
                      String.join(",", r.tableIncludeList()),
                      JSON.writeValueAsString(connector.config()),
                      actor)
                  .query(java.sql.Timestamp.class)
                  .single()
                  .toInstant();
          slots.requireFree(r.slotName());
          connect.register(connector);
          return new Created(
              id,
              r.name(),
              r.connectorName(),
              r.dbHost(),
              r.dbPort(),
              r.dbName(),
              r.slotName(),
              r.publicationName(),
              r.tableIncludeList(),
              "UNASSIGNED",
              created,
              created);
        });
  }

  Changed transition(UUID id, String actor, boolean pause) {
    return mutate(
        id,
        actor,
        pause ? "PAUSE" : "RESUME",
        () -> {
          var row = lock(id, false);
          connect.transition(row.connector(), pause);
          String state = pause ? "PAUSED" : "RUNNING";
          return new Changed(id, row.connector(), state, update(id, state));
        });
  }

  Deleted delete(UUID id, String actor) {
    return mutate(
        id,
        actor,
        "DELETE",
        () -> {
          var row = lock(id, false);
          connect.delete(row.connector(), row.slot());
          slots.release(row.slot());
          return new Deleted(id, row.connector(), "DELETED", update(id, "DELETED"));
        });
  }
}
