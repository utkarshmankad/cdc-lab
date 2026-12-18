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
import java.time.Duration;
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
          .waitingFor(
              // The image restarts PostgreSQL after its init scripts; the port opens before the
              // final server accepts connections ("the database system is starting up").
              Wait.forLogMessage(".*database system is ready to accept connections.*", 2)
                  .withStartupTimeout(Duration.ofMinutes(2)));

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
          .waitingFor(
              // The image restarts PostgreSQL after its init scripts; the port opens before the
              // final server accepts connections ("the database system is starting up").
              Wait.forLogMessage(".*database system is ready to accept connections.*", 2)
                  .withStartupTimeout(Duration.ofMinutes(2)));

  @Container
  static final org.testcontainers.kafka.ConfluentKafkaContainer KAFKA =
      new org.testcontainers.kafka.ConfluentKafkaContainer(
          org.testcontainers.utility.DockerImageName.parse(
                  "confluentinc/cp-kafka:7.9.11@sha256:f7a89f291c0e151783240d3a87f1469b0cdbffd32a18330d5a0ecd3efb120305")
              .asCompatibleSubstituteFor("confluentinc/cp-kafka"));

  static final GenericContainer<?> REGISTRY =
      new GenericContainer<>(
          "confluentinc/cp-schema-registry:7.9.11@sha256:559d7ad10d7d7b0ad6bdc1e4a4112e3d818cf3f10db1f3977c8847f82924597e");

  static String registryUrl() {
    return "http://" + REGISTRY.getHost() + ":" + REGISTRY.getMappedPort(8081);
  }

  private static final List<WireMockServer> WORKERS =
      List.of(new WireMockServer(0), new WireMockServer(0), new WireMockServer(0));

  @org.junit.jupiter.api.AfterAll
  static void stopWorkers() {
    WORKERS.forEach(WireMockServer::stop);
    REGISTRY.stop();
  }

  @org.junit.jupiter.api.BeforeEach
  void clean() {
    db.sql("DELETE FROM connector_audit_events").update();
    db.sql("DELETE FROM alert_events").update();
    db.sql("DELETE FROM snapshot_requests").update();
    db.sql("DELETE FROM experiment_runs").update();
    db.sql("DELETE FROM cdc_sources").update();
    db.sql("DELETE FROM idempotency_records").update();
  }

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry props) {
    props.add(
        "spring.datasource.url",
        () ->
            "jdbc:postgresql://" + PG.getHost() + ":" + PG.getMappedPort(5432) + "/control_plane");
    String broker = KAFKA.getContainerInfo().getConfig().getHostName();
    REGISTRY
        .withExtraHost(
            broker,
            KAFKA
                .getContainerInfo()
                .getNetworkSettings()
                .getNetworks()
                .get("bridge")
                .getIpAddress())
        .withEnv("SCHEMA_REGISTRY_HOST_NAME", "localhost")
        .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
        .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://" + broker + ":9093")
        .withEnv("SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR", "1")
        .withExposedPorts(8081)
        .waitingFor(Wait.forHttp("/subjects").withStartupTimeout(java.time.Duration.ofMinutes(3)))
        .start();
    props.add("cdc.registry", ControlPlaneContractIT::registryUrl);
    props.add("cdc.brokers", KAFKA::getBootstrapServers);
    props.add("ALERTMANAGER_WEBHOOK_SECRET", () -> "fixture");
    props.add("cdc.alert-port", () -> "0");
    props.add("CDC_SIGNAL_WRITER_PASSWORD", () -> "test-local");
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

  @Autowired org.apache.catalina.connector.Connector alertPort;
  @LocalServerPort int port;

  @Test
  void webhook() throws Exception {
    String body =
        """
        {"groupKey":"group","receiver":"lab","status":"firing","alerts":[{"fingerprint":"fp","status":"firing","labels":{"alertname":"Lag","severity":"warning"},"annotations":{"description":"password=synthetic-secret"},"startsAt":"2026-12-12T08:00:00Z","endsAt":"0001-01-01T00:00:00Z"}]}
        """;
    try (var http = HttpClient.newHttpClient()) {
      for (String auth :
          List.of(
              "Bearer invalid",
              "WebhookSecret wrong",
              "WebhookSecret fixture",
              "WebhookSecret fixture")) {
        var request =
            HttpRequest.newBuilder(
                    URI.create(
                        "http://127.0.0.1:" + alertPort.getLocalPort() + WebhookSecurity.PATH))
                .header("Authorization", auth)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        var response = http.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(auth.endsWith("fixture") ? 200 : 401);
      }
    }
    send("POST", WebhookSecurity.PATH, null, 401, null, body);
    assertThat(
            call("GET", "/api/v1/alerts?alertName=Lag&status=firing", token("cdc-reader"), 200)
                .at("/items/0/severity")
                .asString())
        .isEqualTo("warning");
    assertThat(
            db.sql("SELECT count(*) FROM alert_events WHERE ends_at IS NULL")
                .query(Integer.class)
                .single())
        .isOne();
    assertThat(
            db.sql("SELECT annotations_json::text FROM alert_events").query(String.class).single())
        .contains("REDACTED")
        .doesNotContain("synthetic-secret");
  }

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
            new ConnectorConfigBuilder("")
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
    double created = idempotent("new"),
        replayed = idempotent("replayed"),
        conflicts = idempotent("conflict");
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
    assertThat(idempotent("new") - created).isEqualTo(3);
    assertThat(idempotent("replayed") - replayed).isEqualTo(1);
    assertThat(idempotent("conflict") - conflicts).isEqualTo(2);
  }

  private double idempotent(String result) {
    return meters.get("control.plane.idempotency").tag("result", result).counter().count();
  }

  private static String candidate(String fields) {
    return JSON.writeValueAsString(
        java.util.Map.of(
            "schema", "{\"type\":\"record\",\"name\":\"Value\",\"fields\":[" + fields + "]}"));
  }

  private static void registerVersion(String subject, String body) throws Exception {
    try (var client = HttpClient.newHttpClient()) {
      var request =
          HttpRequest.newBuilder(URI.create(registryUrl() + "/subjects/" + subject + "/versions"))
              .header("Content-Type", "application/vnd.schemaregistry.v1+json")
              .POST(HttpRequest.BodyPublishers.ofString(body))
              .build();
      var response = client.send(request, HttpResponse.BodyHandlers.ofString());
      assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    }
  }

  private JsonNode mutate(String method, String path, String jwt, int expected, String body)
      throws Exception {
    return send(method, path, jwt, expected, UUID.randomUUID().toString(), body);
  }

  @Test
  void compatibility() throws Exception {
    String operator = token("cdc-operator"), admin = token("cdc-admin");
    String root = "/api/v1/schemas/", path = root + "products-value";
    String required = "{\"name\":\"id\",\"type\":\"int\"}",
        added = "{\"name\":\"price\",\"type\":\"int\"}",
        optional = "{\"name\":\"price\",\"type\":\"int\",\"default\":0}";
    call("GET", path, operator, 404);
    call("GET", root + "bad!subject", operator, 400);
    mutate("PUT", path + "/compatibility", operator, 400, "{}");
    mutate("POST", path + "/compatibility-check", operator, 400, "{}");
    registerVersion("products-value", candidate(required));
    assertThat(call("GET", path, operator, 200).path("compatibilityLevel").asString())
        .isEqualTo("BACKWARD");
    mutate("PUT", path + "/compatibility", operator, 403, "{\"compatibility\":\"NONE\"}");
    mutate("PUT", path + "/compatibility", operator, 400, "{\"compatibility\":\"BAD\"}");
    mutate("POST", path + "/compatibility-check", operator, 400, "{\"schema\":\"not valid\"}");
    for (String mode : List.of("BACKWARD", "FORWARD", "FULL", "NONE")) {
      mutate(
          "PUT",
          path + "/compatibility",
          mode.equals("NONE") ? admin : operator,
          200,
          JSON.writeValueAsString(new SchemaController.Mode(mode)));
      String check = path + "/compatibility-check";
      assertThat(
              mutate("POST", check, operator, 200, candidate(required + "," + optional))
                  .path("compatible")
                  .asBoolean())
          .isTrue();
      mutate(
          "POST",
          check,
          operator,
          mode.equals("FORWARD") || mode.equals("NONE") ? 200 : 422,
          candidate(required + "," + added));
      mutate(
          "POST",
          check,
          operator,
          mode.equals("BACKWARD") || mode.equals("NONE") ? 200 : 422,
          candidate(""));
    }
    assertThat(call("GET", path, operator, 200).path("latestVersion").asInt()).isOne();
    String older = "history-value";
    registerVersion(older, candidate("{\"name\":\"price\",\"type\":\"string\",\"default\":\"\"}"));
    path = root + older;
    mutate("PUT", path + "/compatibility", admin, 200, "{\"compatibility\":\"NONE\"}");
    registerVersion(older, candidate("{\"name\":\"qty\",\"type\":\"int\",\"default\":0}"));
    registerVersion(older, candidate(""));
    for (String mode : List.of("BACKWARD", "FORWARD", "FULL")) {
      mutate(
          "PUT",
          path + "/compatibility",
          operator,
          200,
          JSON.writeValueAsString(new SchemaController.Mode(mode)));
      mutate("POST", path + "/compatibility-check", operator, 200, candidate(optional));
      mutate(
          "PUT",
          path + "/compatibility",
          operator,
          200,
          JSON.writeValueAsString(new SchemaController.Mode(mode + "_TRANSITIVE")));
      var failure =
          mutate("POST", path + "/compatibility-check", operator, 422, candidate(optional));
      assertThat(failure.path("errorCode").asString()).isEqualTo("SCHEMA_INCOMPATIBLE");
      assertThat(failure.path("logs").toString()).contains("Registry:");
      mutate("POST", path + "/compatibility-check", operator, 200, candidate(""));
    }
    assertThat(call("GET", path, operator, 200).path("latestVersion").asInt()).isEqualTo(3);
    mutate(
        "POST",
        path + "/compatibility-check",
        operator,
        400,
        JSON.writeValueAsString(new SchemaController.Candidate(" ")));
  }

  @Test
  void dlq() throws Exception {
    var props = java.util.Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers());
    try (var producer =
        new org.apache.kafka.clients.producer.KafkaProducer<>(
            props,
            new org.apache.kafka.common.serialization.StringSerializer(),
            new org.apache.kafka.common.serialization.StringSerializer())) {
      var record =
          new org.apache.kafka.clients.producer.ProducerRecord<String, String>(
              "cdc.dlq", "key", "raw-payload");
      java.util.Map.of(
              "source.topic",
              "cdc.public.products",
              "source.partition",
              "1",
              "source.offset",
              "123",
              "error.class",
              "BadRow",
              "error.reason",
              "password=synthetic-secret",
              "correlation.id",
              UUID.randomUUID().toString(),
              "failed.at",
              java.time.Instant.now().toString())
          .forEach((name, value) ->
              record
                  .headers()
                  .add("cdc.dlq." + name, value.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
      producer.send(record).get(30, TimeUnit.SECONDS);
    }
    org.awaitility.Awaitility.await()
        .atMost(60, TimeUnit.SECONDS)
        .until(() -> db.sql("SELECT count(*) FROM dlq_events").query(Integer.class).single() == 1);
    var page = call("GET", "/api/v1/dlq", token("cdc-reader"), 200);
    assertThat(page.at("/items/0/offset").asInt()).isEqualTo(123);
    assertThat(page.toString())
        .contains("REDACTED")
        .doesNotContain("raw-payload", "synthetic-secret");
  }

  @Test
  void operations() throws Exception {
    var operator = token("cdc-operator");
    var reader = token("cdc-reader");
    UUID id =
        db.sql(
                """
                INSERT INTO cdc_sources(name,connector_name,db_host,db_port,db_name,slot_name,publication_name,table_include_list,status,config_json,created_by)
                VALUES('snap','snap','postgres-source',5432,'retail','snap','cdc_retail_pub','public.products,public.debezium_signal','RUNNING','{}','test') RETURNING source_id
                """)
            .query(UUID.class)
            .single();
    String path = "/api/v1/sources/" + id + "/snapshots",
        body = "{\"dataCollections\":[\"public.products\"]}";
    mutate("POST", path, reader, 403, body);
    mutate("POST", path, operator, 400, "{}");
    mutate("POST", path, operator, 400, body.replace("}", ",\"additionalCondition\":\"1=1\"}"));
    for (String invalid : List.of("[]", "[null]", "[\"public.products\",\"public.products\"]")) {
      mutate("POST", path, operator, 400, "{\"dataCollections\":" + invalid + "}");
    }
    mutate("POST", path, operator, 422, body.replace("products", "debezium_signal"));
    mutate("POST", path, operator, 422, body.replace("products", "orders"));
    var requested = send("POST", path, operator, 202, "snapshot", body);
    assertThat(send("POST", path, operator, 202, "snapshot", body)).isEqualTo(requested);
    assertThat(slotSql("SELECT type||':'||data FROM debezium_signal"))
        .contains("execute-snapshot", "incremental", "data-collections", "public.products");
    assertThat(slotSql("SELECT count(*) FROM debezium_signal")).isEqualTo("1");
    assertThat(call("GET", path, reader, 200).at("/items/0/status").asString())
        .isEqualTo("REQUESTED");
    db.sql("UPDATE cdc_sources SET status='PAUSED' WHERE source_id=?").param(id).update();
    mutate("POST", path, operator, 409, body);
    String missing = path.replace(id.toString(), UUID.randomUUID().toString());
    call("GET", missing, reader, 404);
    mutate("POST", missing, operator, 404, body);
    String audit = "/api/v1/audits";
    assertThat(call("GET", audit + "?sourceId=" + id, reader, 200).at("/items/0/action").asString())
        .isEqualTo("SNAPSHOT");
    call("GET", audit, reader, 200);
    call("GET", audit + "?limit=0", reader, 400);
    String runs = "/api/v1/experiments", start = "{\"experimentType\":\"sink_outage\"}";
    mutate("POST", runs, operator, 400, "{}");
    mutate(
        "POST",
        runs,
        operator,
        404,
        start.replace("}", ",\"sourceId\":\"" + UUID.randomUUID() + "\"}"));
    var first = mutate("POST", runs, operator, 201, start);
    var run = runs + "/" + first.path("experimentId").asString();
    String finish = "{\"status\":\"COMPLETED\",\"summary\":{\"latency\":1.5}}";
    mutate("PATCH", run, operator, 400, finish.replace("COMPLETED", "RUNNING"));
    mutate("PATCH", runs + "/" + UUID.randomUUID(), operator, 404, finish);
    mutate("PATCH", run, operator, 200, finish);
    mutate("PATCH", run, operator, 409, finish);
    var second = mutate("POST", runs, operator, 201, start);
    var secondRun = runs + "/" + second.path("experimentId").asString();
    mutate("PATCH", secondRun, operator, 400, "{}");
    mutate("PATCH", secondRun, operator, 400, finish.replace("1.5", "null"));
    mutate("POST", runs, operator, 400, start.replace("sink_outage", "other"));
    var page = call("GET", runs + "?limit=1", reader, 200);
    assertThat(page.at("/page/hasMore").asBoolean()).isTrue();
    var last =
        call(
            "GET", runs + "?limit=1&cursor=" + page.at("/page/nextCursor").asString(), reader, 200);
    assertThat(last.at("/items/0/summary/latency").asDouble()).isEqualTo(1.5);
    assertThat(
            mutate("PATCH", secondRun, operator, 200, finish.replace("COMPLETED", "FAILED"))
                .path("status")
                .asString())
        .isEqualTo("FAILED");
  }

  @Autowired ConnectStatusPoller poller;
  @Autowired ExperimentMetrics experiments;
  @Autowired io.micrometer.core.instrument.MeterRegistry meters;

  private double gauge(String name, String... tags) {
    return meters.get(name).tags(tags).gauge().value();
  }

  @Test
  void pipelineStatusMetrics() throws Exception {
    for (var worker : WORKERS) {
      worker.resetAll();
    }
    UUID id =
        db.sql(
                """
                INSERT INTO cdc_sources(name,connector_name,db_host,db_port,db_name,slot_name,publication_name,table_include_list,status,config_json,created_by)
                VALUES('polled','retail-pg-source','postgres-source',5432,'retail','polled','cdc_retail_pub','public.products','RUNNING','{}','test') RETURNING source_id
                """)
            .query(UUID.class)
            .single();
    String[] connector = {"connector", "retail-pg-source"};
    // WireMock answers 404 without a stub: the connector is registered but Connect has lost it.
    poller.poll();
    assertThat(gauge("cdc.connect.connector.status", connector)).isEqualTo(-1);
    assertThat(gauge("cdc.connect.worker.task.count", "worker", "localhost")).isZero();

    state(WORKERS.get(0), "RUNNING");
    poller.poll();
    assertThat(gauge("cdc.connect.connector.status", connector)).isEqualTo(1);
    assertThat(gauge("cdc.connect.task.failed.count", connector)).isZero();
    assertThat(gauge("cdc.connect.worker.task.count", "worker", "connect-3")).isEqualTo(1);

    state(WORKERS.get(0), "PAUSED");
    poller.poll();
    assertThat(gauge("cdc.connect.connector.status", connector)).isZero();

    state(WORKERS.get(0), "FAILED");
    poller.poll();
    assertThat(gauge("cdc.connect.connector.status", connector)).isEqualTo(-1);
    assertThat(gauge("cdc.connect.task.failed.count", connector)).isEqualTo(1);

    db.sql("UPDATE cdc_sources SET status='DELETED' WHERE source_id=?").param(id).update();
    poller.poll();
    assertThat(meters.find("cdc.connect.connector.status").gauges()).isEmpty();

    UUID run =
        db.sql(
                "INSERT INTO experiment_runs(experiment_type,status) VALUES('sink_outage','RUNNING') RETURNING experiment_id")
            .query(UUID.class)
            .single();
    experiments.refresh();
    assertThat(gauge("cdc.experiment.active", "experiment", "sink-outage")).isEqualTo(1);
    assertThat(gauge("cdc.experiment.active", "experiment", "worker-crash")).isZero();
    db.sql("UPDATE experiment_runs SET status='COMPLETED' WHERE experiment_id=?")
        .param(run)
        .update();
    experiments.refresh();
    assertThat(gauge("cdc.experiment.active", "experiment", "sink-outage")).isZero();
  }

  @Test
  void prometheusEndpointExportsTheDashboardMetrics() throws Exception {
    call("GET", "/actuator/health", null, 200);
    try (var http = HttpClient.newHttpClient()) {
      var response =
          http.send(
              HttpRequest.newBuilder(
                      URI.create("http://127.0.0.1:" + port + "/actuator/prometheus"))
                  .build(),
              HttpResponse.BodyHandlers.ofString());
      assertThat(response.statusCode()).isEqualTo(200);
      assertThat(response.body())
          .contains("control_plane_idempotency_total{", "result=\"replayed\"")
          .contains("cdc_experiment_active{", "experiment=\"connector-outage\"")
          .contains("cdc_connect_worker_task_count{")
          .contains("http_server_requests_seconds_bucket{")
          .contains("jvm_memory_used_bytes{");
    }
  }

  @Test
  void groupedAlerts() throws Exception {
    String first =
        """
        {"fingerprint":"f1","status":"resolved","labels":{"alertname":"Lag"},"startsAt":"2026-12-12T08:00:00Z","endsAt":"2026-12-12T09:00:00Z"}
        """;
    String second = first.replace("f1", "f2").replace("Lag", "Other");
    String group =
        """
        {"groupKey":"many","status":"resolved","alerts":[%s]}
        """;
    try (var client = HttpClient.newHttpClient()) {
      for (String pair :
          List.of(
              first + "," + second,
              second + "," + first,
              "null",
              "",
              "{}",
              first.replace("resolved", "bogus"))) {
        var req =
            HttpRequest.newBuilder(
                    URI.create(
                        "http://127.0.0.1:" + alertPort.getLocalPort() + WebhookSecurity.PATH))
                .header("Authorization", "WebhookSecret fixture")
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(group.formatted(pair)))
                .build();
        var response = client.send(req, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(pair.contains("f2") ? 200 : 400);
      }
    }
    var reader = token("cdc-reader");
    assertThat(call("GET", "/api/v1/alerts", reader, 200).path("items").size()).isEqualTo(2);
    assertThat(call("GET", "/api/v1/alerts?alertName=Other", reader, 200).path("items").size())
        .isOne();
  }
}
