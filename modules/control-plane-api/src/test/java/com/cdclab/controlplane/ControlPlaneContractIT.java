package com.cdclab.controlplane;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.delete;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.post;
import static com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.put;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.github.tomakehurst.wiremock.WireMockServer;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.MountableFile;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Testcontainers
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ControlPlaneContractIT {
  private static final JsonMapper JSON = new JsonMapper();
  private static final Path ROOT = Path.of("../..").toAbsolutePath().normalize();

  @Container
  static final GenericContainer<?> PG =
      new GenericContainer<>(
              "postgres:16-alpine@sha256:38fc304aa5b136f221507ef048367b45c83eb46f171b72bb944de128966a79d6")
          .withEnv("POSTGRES_PASSWORD", "test-local")
          .withEnv("POSTGRES_USER", "postgres")
          .withEnv("POSTGRES_DB", "control_plane")
          .withEnv("ICEBERG_CATALOG_DB_PASSWORD", "test-catalog")
          .withEnv("CDC_CP_APP_PASSWORD", "test-app")
          .withEnv("CDC_CP_FLYWAY_PASSWORD", "test-migration")
          .withCopyFileToContainer(
              MountableFile.forHostPath(ROOT.resolve("infra/postgres-control-plane")),
              "/docker-entrypoint-initdb.d/")
          .withExposedPorts(5432)
          .waitingFor(Wait.forListeningPort());

  @Container
  static final GenericContainer<?> AUTH =
      new GenericContainer<>(
              "ghcr.io/navikt/mock-oauth2-server:8.0.1@sha256:f497ebdcebb1d63f23c38085549335824b67b833572e948110effa95948ce898")
          .withEnv("JSON_CONFIG_PATH", "/config.json")
          .withEnv("SERVER_PORT", "8085")
          .withCopyFileToContainer(
              MountableFile.forHostPath(ROOT.resolve("infra/oauth2-server/config.json")),
              "/config.json")
          .withExposedPorts(8085)
          .waitingFor(Wait.forHttp("/default/jwks"));

  @Container
  static final GenericContainer<?> SOURCE =
      new GenericContainer<>(
              "postgres:16-alpine@sha256:38fc304aa5b136f221507ef048367b45c83eb46f171b72bb944de128966a79d6")
          .withCommand("postgres", "-c", "wal_level=logical")
          .withEnv("POSTGRES_DB", "retail")
          .withEnv("POSTGRES_PASSWORD", "test-local")
          .withEnv("CDC_SOURCE_DB_PASSWORD", "test-local")
          .withEnv("CDC_SLOT_ADMIN_PASSWORD", "test-slot")
          .withEnv("CDC_SIGNAL_WRITER_PASSWORD", "test-local")
          .withEnv("CDC_TRAFFIC_GEN_PASSWORD", "test-local")
          .withEnv("CDC_SCHEMA_EVOLVER_PASSWORD", "test-local")
          .withEnv("CDC_PG_EXPORTER_PASSWORD", "test-local")
          .withCopyFileToContainer(
              MountableFile.forHostPath(ROOT.resolve("infra/postgres-source")),
              "/docker-entrypoint-initdb.d/")
          .withExposedPorts(5432)
          .waitingFor(Wait.forListeningPort());

  private static final List<WireMockServer> WORKERS =
      List.of(new WireMockServer(0), new WireMockServer(0), new WireMockServer(0));

  @org.junit.jupiter.api.AfterAll
  static void stopWorkers() {
    WORKERS.forEach(WireMockServer::stop);
  }

  @org.junit.jupiter.api.BeforeEach
  void clean() {
    db.sql("DELETE FROM connector_audit_events").update();
    db.sql("DELETE FROM cdc_sources").update();
    db.sql("DELETE FROM idempotency_records").update();
  }

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry props) {
    props.add(
        "spring.datasource.url",
        () ->
            "jdbc:postgresql://" + PG.getHost() + ":" + PG.getMappedPort(5432) + "/control_plane");
    WORKERS.forEach(WireMockServer::start);
    props.add(
        "cdc.workers",
        () ->
            WORKERS.stream()
                .map(WireMockServer::baseUrl)
                .collect(java.util.stream.Collectors.joining(",")));
    props.add(
        "cdc.source-url",
        () ->
            "jdbc:postgresql://" + SOURCE.getHost() + ":" + SOURCE.getMappedPort(5432) + "/retail");
    props.add("CDC_SLOT_ADMIN_PASSWORD", () -> "test-slot");
    props.add("CDC_CP_APP_PASSWORD", () -> "test-app");
    props.add("CDC_CP_FLYWAY_PASSWORD", () -> "test-migration");
    props.add("CDC_CURSOR_KEY", () -> java.util.Base64.getEncoder().encodeToString(new byte[32]));
    props.add(
        "cdc.jwks",
        () -> "http://" + AUTH.getHost() + ":" + AUTH.getMappedPort(8085) + "/default/jwks");
  }

  @LocalServerPort int port;
  @Autowired IdempotencyService service;
  @Autowired JdbcClient db;

  private String token(String client) throws Exception {
    var result =
        AUTH.execInContainer(
            "wget",
            "-qO-",
            "--header=Host: oauth2-server:8085",
            "--post-data=grant_type=client_credentials&client_id="
                + client
                + "&client_secret=example",
            "http://127.0.0.1:8085/default/token");
    assertThat(result.getExitCode()).isZero();
    return JSON.readTree(result.getStdout()).get("access_token").asString();
  }

  private JsonNode call(String method, String path, String bearer, int status) throws Exception {
    return send(method, path, bearer, status, null, null);
  }

  private JsonNode send(
      String method, String path, String bearer, int status, String key, String body)
      throws Exception {
    String id = UUID.randomUUID().toString();
    var req =
        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
            .method(
                method,
                body == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(body))
            .header("Content-Type", "application/json")
            .header("X-Correlation-Id", id);
    if (key != null) {
      req.header("Idempotency-Key", key);
    }
    if (bearer != null) {
      req.header("Authorization", "Bearer " + bearer);
    }
    try (var http = HttpClient.newHttpClient()) {
      var res = http.send(req.build(), HttpResponse.BodyHandlers.ofString());
      assertThat(res.statusCode()).as(path).isEqualTo(status);
      assertThat(res.headers().firstValue("X-Correlation-Id")).contains(id);
      var node = JSON.readTree(res.body());
      if (status >= 400) {
        assertThat(node.propertyNames())
            .containsExactlyInAnyOrder("errorCode", "message", "logs", "logsDump");
        assertThat(node.get("logs").size()).isBetween(1, 50);
        assertThat(res.body()).doesNotContain("synthetic-secret");
      }
      return node;
    }
  }

  private static String slotSql(String sql) throws Exception {
    var result = SOURCE.execInContainer("psql", "-U", "postgres", "-d", "retail", "-Atc", sql);
    assertThat(result.getExitCode()).as(result.getStderr()).isZero();
    return result.getStdout().trim();
  }

  private static void state(WireMockServer server, String status) {
    server.stubFor(
        get("/connectors/retail-pg-source/status")
            .willReturn(
                aResponse()
                    .withBody(
                        """
                        {"connector":{"state":"%s","worker_id":"connect-3:8083"},"tasks":[{"id":0,"state":"%s","worker_id":"connect-3:8083","trace":"synthetic-secret"}]}
                        """
                            .formatted(status, status))));
  }

  @Test
  void lifecycle() throws Exception {
    String url = "/api/v1/sources", operator = token("cdc-operator"), admin = token("cdc-admin");
    var server = WORKERS.get(2);
    for (var worker : WORKERS.subList(0, 2)) {
      worker.stubFor(
          com.github.tomakehurst.wiremock.client.WireMock.any(
                  com.github.tomakehurst.wiremock.client.WireMock.anyUrl())
              .willReturn(
                  aResponse()
                      .withFault(com.github.tomakehurst.wiremock.http.Fault.EMPTY_RESPONSE)));
    }
    server.stubFor(post("/connectors").willReturn(aResponse().withStatus(201)));
    String body =
        JSON.writeValueAsString(
            SourceValidationTest.request(
                "postgres-source",
                5432,
                "slot_a",
                List.of("public.products", "public.debezium_signal")));
    String other =
        body.replace("retail-primary", "other").replace("retail-pg-source", "other-connector");
    send("POST", url, operator, 400, null, body);
    for (String invalid :
        List.of(
            body.replace("retail-primary", "../other"),
            body.replace("retail-pg-source", "../bad"),
            body.replace("cdc_retail_pub", "other"),
            body.replace("initial", "never"),
            body.replace("15000", "0"),
            body.replace("\"retail\"", "\"other\""))) {
      send("POST", url, operator, 400, "invalid", invalid);
    }
    send("POST", url, operator, 400, "bad", body.replace("postgres-source", "localhost"));
    send(
        "POST",
        url,
        operator,
        400,
        "secret",
        body.replace("{", "{\"password\":\"synthetic-secret\","));
    slotSql("SELECT pg_create_logical_replication_slot('slot_old','pgoutput')");
    send("POST", url, operator, 409, "old", body.replace("slot_a", "slot_old"));
    assertThat(slotSql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='slot_old'"))
        .isEqualTo("1");
    var created = send("POST", url, operator, 201, "first", body);
    assertThat(created.path("status").asString()).isEqualTo("UNASSIGNED");
    assertThat(send("POST", url, operator, 201, "first", body)).isEqualTo(created);
    send("POST", url, operator, 409, "first", other);
    send("POST", url, operator, 409, "duplicate", other);
    server.verify(1, postRequestedFor(urlEqualTo("/connectors")));
    send("POST", url, operator, 201, "other", other.replace("slot_a", "slot_b"));
    var page = call("GET", url + "?limit=1", operator, 200);
    var next =
        call(
            "GET",
            url + "?limit=1&cursor=" + page.at("/page/nextCursor").asString(),
            operator,
            200);
    assertThat(next.at("/items/0/sourceId")).isEqualTo(created.path("sourceId"));
    String path = url + "/" + created.path("sourceId").asString();
    server.stubFor(
        get("/connectors/retail-pg-source/status").willReturn(aResponse().withBody("{}")));
    call("GET", path, operator, 502);
    state(server, "RUNNING");
    var detail = call("GET", path, operator, 200);
    assertThat(detail.at("/connectCluster/tasks/0/trace").asString()).isEqualTo("[REDACTED]");
    call("GET", url + "/bad", operator, 400);
    call("GET", url + "/" + UUID.randomUUID(), operator, 404);
    send("POST", path + "/resume", operator, 409, "wrong", "{}");
    for (String action : List.of("pause", "resume")) {
      String expected = action.equals("pause") ? "PAUSED" : "RUNNING";
      String scenario = "transition-" + action;
      server.stubFor(
          put("/connectors/retail-pg-source/" + action)
              .inScenario(scenario)
              .willSetStateTo(expected)
              .willReturn(aResponse().withStatus(202)));
      server.stubFor(
          get("/connectors/retail-pg-source/status")
              .inScenario(scenario)
              .whenScenarioStateIs(expected)
              .willReturn(
                  aResponse()
                      .withBody(
                          """
                          {"connector":{"state":"%s","worker_id":"connect-3:8083"},"tasks":[]}
                          """
                              .formatted(expected))));
      assertThat(
              send("POST", path + "/" + action, operator, 200, action, "{}")
                  .path("status")
                  .asString())
          .isEqualTo(expected);
    }
    slotSql("SELECT pg_create_logical_replication_slot('slot_a','pgoutput')");
    send("DELETE", path, operator, 403, "delete", null);
    String base = "/connectors/retail-pg-source";
    String config =
        JSON.writeValueAsString(
            new ConnectorConfigBuilder()
                .build(
                    SourceValidationTest.request(
                        "postgres-source", 5432, "slot_a", List.of("public.debezium_signal")))
                .config());
    server.stubFor(
        get(base + "/config")
            .willReturn(aResponse().withBody(config.replace("slot_a", "unowned"))));
    send("DELETE", path, admin, 409, "unowned", null);
    server.verify(
        0,
        com.github.tomakehurst.wiremock.client.WireMock.putRequestedFor(
            urlEqualTo(base + "/stop")));
    server.stubFor(get(base + "/config").willReturn(aResponse().withBody(config)));
    server.stubFor(put(base + "/stop").willReturn(aResponse().withStatus(204)));
    server.stubFor(
        get(base + "/status")
            .willReturn(
                aResponse()
                    .withBody(
                        """
                        {"connector":{"state":"STOPPED"},"tasks":[]}
                        """)));
    server.stubFor(delete(base + "/offsets").willReturn(aResponse().withStatus(200)));
    server.stubFor(
        get(base + "/offsets")
            .willReturn(
                aResponse()
                    .withBody(
                        """
                        {"offsets":[{"offset":1}]}
                        """)));
    send("DELETE", path, admin, 502, "retained", null);
    server.verify(
        0, com.github.tomakehurst.wiremock.client.WireMock.deleteRequestedFor(urlEqualTo(base)));
    assertThat(slotSql("SELECT count(*) FROM pg_replication_slots WHERE slot_name='slot_a'"))
        .isEqualTo("1");
    server.stubFor(
        get(base + "/offsets")
            .willReturn(
                aResponse()
                    .withBody(
                        """
                        {"offsets":[]}
                        """)));
    server.stubFor(delete("/connectors/retail-pg-source").willReturn(aResponse().withStatus(204)));
    send("DELETE", path, admin, 200, "delete", null);
    assertThat(slotSql("SELECT slot_name FROM pg_replication_slots")).isEqualTo("slot_old");
    send("DELETE", path, admin, 409, "again", null);
    call("GET", path, admin, 404);
    send("POST", url, operator, 201, "reuse", body);
    assertThat(
            db.sql(
                    "SELECT count(*) FROM connector_audit_events WHERE outcome='SUCCESS' AND correlation_id IS NOT NULL")
                .query(Integer.class)
                .single())
        .isEqualTo(6);
    server.stubFor(post("/connectors").willReturn(aResponse().withStatus(400)));
    String third = other.replace("other", "third").replace("slot_a", "slot_c");
    send("POST", url, operator, 502, "rejected", third);
    server.stubFor(post("/connectors").willReturn(aResponse().withStatus(409)));
    send("POST", url, operator, 409, "connect-conflict", third);
    server.stubFor(
        post("/connectors")
            .willReturn(
                aResponse().withFault(com.github.tomakehurst.wiremock.http.Fault.EMPTY_RESPONSE)));
    send("POST", url, operator, 503, "unavailable", third);
  }

  @Test
  void contract() throws Exception {
    var spec = call("GET", "/v3/api-docs", null, 200);
    assertThat(spec.at("/paths/~1api~1v1~1sources/get/security/0/bearerAuth").isArray()).isTrue();
    Files.writeString(
        Path.of("target/generated-openapi.json"),
        JSON.writerWithDefaultPrettyPrinter().writeValueAsString(spec));
  }

  @Test
  void securedPage() throws Exception {
    String url = "/api/v1/sources", reader = token("cdc-reader");
    assertThat(call("GET", url, null, 401).get("errorCode").asString()).isEqualTo("UNAUTHORIZED");
    call("GET", url, "synthetic-secret", 401);
    assertThat(call("POST", url, reader, 403).get("errorCode").asString()).isEqualTo("FORBIDDEN");
    for (String limit : List.of("0", "101", "x")) {
      assertThat(call("GET", url + "?limit=" + limit, reader, 400).get("errorCode").asString())
          .isEqualTo("INVALID_LIMIT");
    }
    assertThat(call("GET", url + "?cursor=bad", reader, 400).get("errorCode").asString())
        .isEqualTo("INVALID_CURSOR");
    var empty = call("GET", url, reader, 200);
    assertThat(empty.get("items").size()).isZero();
    assertThat(empty.at("/page/limit").asInt()).isEqualTo(20);
    db.sql(
            """
            INSERT INTO cdc_sources(name,connector_name,db_host,db_port,db_name,slot_name,publication_name,table_include_list,status,config_json,created_by)
            SELECT n::text,n::text,'postgres-source',5432,'retail','slot_'||n,'pub','products','RUNNING','{}','test' FROM generate_series(1,2) n
            """)
        .update();
    var first = call("GET", url + "?status=RUNNING&limit=1", reader, 200);
    assertThat(first.at("/page/hasMore").asBoolean()).isTrue();
    var last =
        call(
            "GET", url + "?limit=1&cursor=" + first.at("/page/nextCursor").asString(), reader, 200);
    assertThat(last.at("/page/hasMore").asBoolean()).isFalse();
    assertThat(last.at("/items/0/sourceId").asString())
        .isNotEqualTo(first.at("/items/0/sourceId").asString());
  }

  @Test
  void idempotency() throws Exception {
    var answer = new IdempotencyService.Result(201, "{\"ok\":true}");
    for (String key : new String[] {null, "", " ".repeat(5), "x".repeat(129)}) {
      assertThatThrownBy(() -> service.execute("a", key, "POST", "/", "{}", () -> answer))
          .isInstanceOfSatisfying(ApiFailure.class, e -> assertThat(e.status).isEqualTo(400));
    }
    CountDownLatch started = new CountDownLatch(1), release = new CountDownLatch(1);
    try (var executor = Executors.newSingleThreadExecutor()) {
      var owner =
          executor.submit(() ->
              service.execute(
                  "a",
                  "k",
                  "POST",
                  "/",
                  "{}",
                  () -> {
                    started.countDown();
                    try {
                      assertThat(release.await(10, TimeUnit.SECONDS)).isTrue();
                    } catch (InterruptedException e) {
                      throw new IllegalStateException(e);
                    }
                    return answer;
                  }));
      try {
        assertThat(started.await(10, TimeUnit.SECONDS)).isTrue();
        assertThatThrownBy(() -> service.execute("a", "k", "POST", "/", "{}", () -> answer))
            .isInstanceOfSatisfying(
                ApiFailure.class,
                e -> {
                  assertThat(e.status).isEqualTo(409);
                  assertThat(e.code).isEqualTo("IDEMPOTENCY_IN_PROGRESS");
                });
        assertThat(
                service.execute("b", "k", "POST", "/", "{}", () -> answer).getStatusCode().value())
            .isEqualTo(201);
      } finally {
        release.countDown();
      }
      assertThat(owner.get().getStatusCode().value()).isEqualTo(201);
    }
    var replay =
        service.execute(
            "a",
            "k",
            "POST",
            "/",
            "{}",
            () -> {
              throw new AssertionError();
            });
    assertThat(replay.getHeaders().getFirst("X-Idempotency-Replayed")).isEqualTo("true");
    assertThat(JSON.readTree(replay.getBody()).get("ok").asBoolean()).isTrue();
    assertThatThrownBy(() -> service.execute("a", "k", "POST", "/", "[1]", () -> answer))
        .hasMessage("IDEMPOTENCY_PAYLOAD_MISMATCH");
    db.sql("UPDATE idempotency_records SET expires_at=now()").update();
    assertThat(service.execute("a", "k", "DELETE", "/", null, () -> answer).getStatusCode().value())
        .isEqualTo(201);
    service.purge();
    assertThat(db.sql("SELECT count(*) FROM idempotency_records").query(Integer.class).single())
        .isOne();
  }
}
