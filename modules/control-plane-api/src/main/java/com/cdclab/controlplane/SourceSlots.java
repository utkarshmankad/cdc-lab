package com.cdclab.controlplane;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.stereotype.Component;

@Component
final class SourceSlots {
  private final JdbcClient source;

  SourceSlots(
      @Value("${cdc.source-url:jdbc:postgresql://postgres-source:5432/retail}") String url,
      @Value("${CDC_SLOT_ADMIN_PASSWORD}") String password) {
    var dataSource = new DriverManagerDataSource(url, "cp_slot_admin", password);
    var props = new java.util.Properties();
    props.setProperty("connectTimeout", "3");
    props.setProperty("socketTimeout", "5");
    dataSource.setConnectionProperties(props);
    source = JdbcClient.create(dataSource);
  }

  private record Slot(boolean active, boolean managedType) {}

  private java.util.Optional<Slot> lookup(String name) {
    try {
      return source
          .sql(
              "SELECT active, database=current_database() AND plugin='pgoutput' FROM pg_replication_slots WHERE slot_name=?")
          .param(name)
          .query((rs, n) -> new Slot(rs.getBoolean(1), rs.getBoolean(2)))
          .optional();
    } catch (DataAccessException e) {
      throw unavailable();
    }
  }

  void requireFree(String name) {
    if (lookup(name).isPresent()) {
      throw new ApiFailure(409, "SOURCE_ALREADY_EXISTS");
    }
  }

  void release(String name) {
    for (int i = 0; i < 40; i++) {
      var slot = lookup(name);
      if (slot.isEmpty()) {
        return;
      }
      if (!slot.get().managedType()) {
        throw new ApiFailure(409, "INVALID_STATE_TRANSITION");
      }
      if (!slot.get().active()) {
        try {
          source
              .sql(
                  "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name=? AND database=current_database() AND plugin='pgoutput' AND NOT active")
              .param(name)
              .query((rs, n) -> true)
              .optional();
          if (lookup(name).isEmpty()) {
            return;
          }
        } catch (DataAccessException e) {
          throw unavailable();
        }
      }
      ConnectClient.waitForWorker();
    }
    throw unavailable();
  }

  private static ApiFailure unavailable() {
    return new ApiFailure(503, "SOURCE_DB_UNREACHABLE");
  }
}
