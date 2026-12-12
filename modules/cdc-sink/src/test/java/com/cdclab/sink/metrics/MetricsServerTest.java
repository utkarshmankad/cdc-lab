package com.cdclab.sink.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import com.cdclab.sink.silver.ApplyOutcome;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class MetricsServerTest {

  private final AtomicBoolean healthy = new AtomicBoolean(true);
  private final HttpClient http = HttpClient.newHttpClient();
  private PrometheusMeterRegistry registry;
  private MetricsServer server;

  @BeforeEach
  void start() throws IOException {
    registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
    server = new MetricsServer(0, registry, healthy::get);
  }

  @AfterEach
  void stop() {
    server.close();
    http.close();
  }

  @Test
  void servesTheDocumentedPrometheusNames() throws IOException, InterruptedException {
    SinkMetrics metrics = new SinkMetrics(registry);
    metrics.registerTopics(List.of("cdc.public.orders"));
    metrics.eventsProcessed("products", "c", 3);
    metrics.dlqRecords("cdc.public.products", 1);
    metrics.tombstonesSkipped("cdc.public.products", 2);
    metrics.icebergCommit("bronze", Duration.ofMillis(120));
    metrics.icebergCommit("silver", Duration.ofMillis(150));
    metrics.silverApplied("products", ApplyOutcome.UPSERTED, 4);
    metrics.freshness("products", Duration.ofSeconds(400));
    metrics.freshness("products", Duration.ofSeconds(-1));
    metrics.heartbeat().committed(Instant.ofEpochMilli(1_797_000_000_500L));
    metrics.batchCommitted();

    HttpResponse<String> response = request("GET", "/metrics");
    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.headers().firstValue("Content-Type").orElseThrow())
        .startsWith("text/plain");
    assertThat(response.body())
        .contains("cdc_sink_events_processed_total{op=\"c\",table=\"products\"} 3.0")
        .contains("cdc_sink_dlq_records_total{topic=\"cdc.public.products\"} 1.0")
        .contains("cdc_sink_dlq_records_total{topic=\"cdc.public.orders\"} 0.0")
        .contains("cdc_sink_tombstones_skipped_total{topic=\"cdc.public.products\"} 2.0")
        .contains("cdc_sink_iceberg_commit_duration_seconds_bucket{layer=\"bronze\",le=")
        .contains("cdc_sink_iceberg_commit_duration_seconds_bucket{layer=\"silver\",le=")
        .contains("cdc_sink_silver_apply_total{outcome=\"upserted\",table=\"products\"} 4.0")
        .contains("cdc_sink_silver_apply_total{outcome=\"dlq_routed\",table=\"products\"} 1.0")
        .contains(
            "cdc_sink_silver_apply_total{outcome=\"skipped_snapshot_behind_live\",table=\"orders\"}"
                + " 0.0")
        .contains("cdc_end_to_end_freshness_seconds_count{table=\"products\"} 2")
        .contains("cdc_end_to_end_freshness_seconds_sum{table=\"products\"} 400.0")
        .containsPattern("cdc_sink_heartbeat_last_source_ts_seconds 1\\.7970000005E9")
        .contains("cdc_sink_batches_committed_total 1.0");
    // The 300 s alert threshold must lie inside the finite histogram buckets.
    assertThat(
            response
                .body()
                .lines()
                .filter(line -> line.startsWith("cdc_end_to_end_freshness_seconds_bucket"))
                .map(line -> line.replaceAll(".*le=\"([^\"]+)\".*", "$1"))
                .filter(bound -> !"+Inf".equals(bound))
                .mapToDouble(Double::parseDouble)
                .filter(bound -> bound > 300)
                .count())
        .isPositive();
  }

  @Test
  void reportsHealthAndRejectsEverythingElse() throws IOException, InterruptedException {
    assertThat(request("GET", "/health").statusCode()).isEqualTo(200);
    healthy.set(false);
    HttpResponse<String> down = request("GET", "/health");
    assertThat(down.statusCode()).isEqualTo(503);
    assertThat(down.body()).isEqualTo("DOWN\n");
    assertThat(request("POST", "/metrics").statusCode()).isEqualTo(405);
    assertThat(request("GET", "/metrics/extra").statusCode()).isEqualTo(404);
  }

  private HttpResponse<String> request(String method, String path)
      throws IOException, InterruptedException {
    return http.send(
        HttpRequest.newBuilder(URI.create("http://localhost:" + server.port() + path))
            .method(method, HttpRequest.BodyPublishers.noBody())
            .build(),
        HttpResponse.BodyHandlers.ofString());
  }
}
