package com.cdclab.controlplane;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

@Component
final class ConnectClient {
  record Task(int id, String state, String workerId, String trace) {}

  record Status(String connectorState, String workerId, List<Task> tasks) {
    Status {
      tasks = List.copyOf(tasks);
    }
  }

  private static final JsonMapper JSON = new JsonMapper();
  private final HttpClient http =
      HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
  private final List<String> workers;

  ConnectClient(
      @Value("${cdc.workers:http://connect-1:8083,http://connect-2:8083,http://connect-3:8083}")
          String workers) {
    this.workers = List.of(workers.split(","));
  }

  /** Host names of the configured workers, in failover order. */
  List<String> workerHosts() {
    return workers.stream().map(worker -> URI.create(worker).getHost()).distinct().toList();
  }

  private static String path(String name) {
    if (!SourceValidation.identifier(name)) {
      throw failure();
    }
    return "/connectors/" + name;
  }

  private static ApiFailure failure() {
    return new ApiFailure(502, "CONNECT_CLUSTER_ERROR");
  }

  private String send(String method, String path, String body) {
    for (String worker : workers) {
      var request =
          HttpRequest.newBuilder(URI.create(worker + path))
              .timeout(Duration.ofSeconds(12))
              .header("Content-Type", "application/json")
              .method(
                  method,
                  body == null
                      ? HttpRequest.BodyPublishers.noBody()
                      : HttpRequest.BodyPublishers.ofString(body))
              .build();
      try {
        var result = http.send(request, HttpResponse.BodyHandlers.ofString());
        int code = result.statusCode();
        if (code >= 200 && code < 300) {
          return result.body();
        }
        if (code == 409 && method.equals("POST")) {
          throw new ApiFailure(409, "SOURCE_ALREADY_EXISTS");
        }
        throw failure();
      } catch (java.io.IOException ex) {
        // Only transport failures warrant trying another worker in this cluster.
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }
    throw new ApiFailure(503, "CONNECT_CLUSTER_UNREACHABLE");
  }

  void register(ConnectorConfigBuilder.Connector connector) {
    send("POST", "/connectors", JSON.writeValueAsString(connector));
  }

  private tools.jackson.databind.JsonNode read(String route) {
    try {
      return JSON.readTree(send("GET", route, null));
    } catch (JacksonException e) {
      throw failure();
    }
  }

  void delete(String name, String slot) {
    String base = path(name);
    var config = read(base + "/config");
    if (!slot.equals(config.path("slot.name").asString(""))
        || !"io.debezium.connector.postgresql.PostgresConnector"
            .equals(config.path("connector.class").asString(""))
        || !"postgres-source".equals(config.path("database.hostname").asString(""))
        || !"5432".equals(config.path("database.port").asString(""))
        || !"retail".equals(config.path("database.dbname").asString(""))
        || !"cdc_retail_pub".equals(config.path("publication.name").asString(""))) {
      throw new ApiFailure(409, "INVALID_STATE_TRANSITION");
    }
    send("PUT", base + "/stop", null);
    for (int attempt = 0; attempt < 40; attempt++) {
      var snapshot = read(base + "/status");
      var tasks = snapshot.path("tasks");
      if ("STOPPED".equals(snapshot.path("connector").path("state").asString(""))
          && tasks.isArray()
          && tasks.isEmpty()) {
        send("DELETE", base + "/offsets", null);
        var offsets = read(base + "/offsets").path("offsets");
        if (!offsets.isArray() || !offsets.isEmpty()) {
          throw failure();
        }
        send("DELETE", base, null);
        return;
      }
      waitForWorker();
    }
    throw failure();
  }

  Status status(String name) {
    try {
      var root = JSON.readTree(send("GET", path(name) + "/status", null));
      var c = root.path("connector");
      String state = c.path("state").asString("");
      if (!List.of("RUNNING", "PAUSED", "FAILED", "UNASSIGNED").contains(state)
          || !root.path("tasks").isArray()) {
        throw failure();
      }
      var tasks = new java.util.ArrayList<Task>();
      for (var task : root.path("tasks")) {
        tasks.add(
            new Task(
                task.path("id").asInt(),
                task.path("state").asString(),
                task.path("worker_id").asString(),
                task.path("trace").isString() ? "[REDACTED]" : null));
      }
      return new Status(state, c.path("worker_id").asString(), tasks);
    } catch (JacksonException e) {
      throw failure();
    }
  }

  void transition(String name, boolean pause) {
    String expected = pause ? "PAUSED" : "RUNNING";
    if (!status(name).connectorState().equals(pause ? "RUNNING" : "PAUSED")) {
      throw new ApiFailure(409, "INVALID_STATE_TRANSITION");
    }
    send("PUT", path(name) + (pause ? "/pause" : "/resume"), null);
    for (int i = 0; i < 40; i++) {
      if (expected.equals(status(name).connectorState())) {
        return;
      }
      waitForWorker();
    }
    throw failure();
  }

  static void waitForWorker() {
    try {
      Thread.sleep(250);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw failure();
    }
  }
}
