package com.cdclab.controlplane;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.MultiGauge.Row;
import io.micrometer.core.instrument.Tags;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * Exports the state of every registered connector (design.md section 8). It asks Kafka Connect
 * through {@link ConnectClient}, so it survives the loss of a worker. A connector disappears from
 * the metrics when its source is deregistered.
 */
@Component
final class ConnectStatusPoller {
  /** {@code cdc_connect_connector_status}: the connector and all of its tasks are RUNNING. */
  static final int RUNNING = 1;

  /** The connector is PAUSED, or its tasks are still changing between RUNNING and PAUSED. */
  static final int PAUSED = 0;

  /** Anything else: FAILED, UNASSIGNED, no task, unknown to Connect, or Connect unreachable. */
  static final int DOWN = -1;

  private final JdbcClient db;
  private final ConnectClient connect;
  private final MultiGauge connectors;
  private final MultiGauge failedTasks;
  private final MultiGauge workerTasks;
  private List<String> names = List.of();

  ConnectStatusPoller(JdbcClient db, ConnectClient connect, MeterRegistry registry) {
    this.db = db;
    this.connect = connect;
    connectors =
        MultiGauge.builder("cdc.connect.connector.status")
            .description("Connector with its tasks: 1 running, 0 paused, -1 down")
            .register(registry);
    failedTasks =
        MultiGauge.builder("cdc.connect.task.failed.count")
            .description("Connector tasks in state FAILED")
            .register(registry);
    workerTasks =
        MultiGauge.builder("cdc.connect.worker.task.count")
            .description("Connector tasks assigned to each Connect worker")
            .register(registry);
  }

  static int health(ConnectClient.Status status) {
    if (status.connectorState().equals("PAUSED")) {
      return PAUSED;
    }
    if (!status.connectorState().equals("RUNNING") || status.tasks().isEmpty()) {
      return DOWN;
    }
    int lowest = RUNNING;
    for (var task : status.tasks()) {
      lowest =
          Math.min(
              lowest,
              switch (task.state()) {
                case "RUNNING" -> RUNNING;
                case "PAUSED" -> PAUSED;
                default -> DOWN;
              });
    }
    return lowest;
  }

  @Scheduled(fixedDelayString = "${cdc.status-poll-ms:15000}")
  synchronized void poll() {
    try {
      names =
          db.sql("SELECT connector_name FROM cdc_sources WHERE status<>'DELETED' ORDER BY 1")
              .query(String.class)
              .list();
    } catch (DataAccessException unavailable) {
      // Without the database the last known connectors are still checked, so a stale RUNNING
      // cannot hide an outage.
      LoggerFactory.getLogger(ConnectStatusPoller.class)
          .warn("Source list unavailable, polling the last known connectors");
    }
    var states = new ArrayList<Row<?>>();
    var failures = new ArrayList<Row<?>>();
    Map<String, Integer> tasks = new TreeMap<>();
    connect.workerHosts().forEach(host -> tasks.put(host, 0));
    for (String name : names) {
      int health = DOWN;
      long failed = 0;
      try {
        var status = connect.status(name);
        health = health(status);
        failed = status.tasks().stream().filter(t -> t.state().equals("FAILED")).count();
        for (var task : status.tasks()) {
          tasks.merge(task.workerId().replaceFirst(":\\d+$", ""), 1, Integer::sum);
        }
      } catch (ApiFailure unreachable) {
        LoggerFactory.getLogger(ConnectStatusPoller.class)
            .warn("Connector status unavailable, reporting it as down");
      }
      states.add(Row.of(Tags.of("connector", name), health));
      failures.add(Row.of(Tags.of("connector", name), failed));
    }
    connectors.register(states, true);
    failedTasks.register(failures, true);
    workerTasks.register(
        tasks.entrySet().stream()
            .<Row<?>>map(e -> Row.of(Tags.of("worker", e.getKey()), e.getValue()))
            .toList(),
        true);
  }
}
