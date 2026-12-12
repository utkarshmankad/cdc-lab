package com.cdclab.controlplane;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/**
 * {@code cdc_experiment_active{experiment}}: how many recorded runs of each failure experiment are
 * RUNNING. Grafana draws its experiment annotations from it. The label uses the dashed names of the
 * experiment scripts, for example {@code connector-outage}.
 */
@Component
final class ExperimentMetrics {
  static final List<String> TYPES =
      List.of(
          "connector_outage",
          "worker_crash",
          "schema_evolution",
          "incremental_snapshot",
          "sink_outage");

  private final JdbcClient db;
  private final Map<String, Integer> active = new ConcurrentHashMap<>();

  ExperimentMetrics(JdbcClient db, MeterRegistry registry) {
    this.db = db;
    for (String type : TYPES) {
      Gauge.builder("cdc.experiment.active", active, runs -> runs.getOrDefault(type, 0))
          .description("Recorded experiment runs in progress")
          .tag("experiment", type.replace('_', '-'))
          .register(registry);
    }
  }

  @Scheduled(fixedDelayString = "${cdc.status-poll-ms:15000}")
  void refresh() {
    for (String type : TYPES) {
      active.put(
          type,
          db.sql(
                  "SELECT count(*) FROM experiment_runs WHERE status='RUNNING' AND experiment_type=?")
              .param(type)
              .query(Integer.class)
              .single());
    }
  }
}
