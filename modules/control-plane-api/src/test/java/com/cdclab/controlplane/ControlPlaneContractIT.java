package com.cdclab.controlplane;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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

  @DynamicPropertySource
  static void properties(DynamicPropertyRegistry props) {
    props.add(
        "spring.datasource.url",
        () ->
            "jdbc:postgresql://" + PG.getHost() + ":" + PG.getMappedPort(5432) + "/control_plane");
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
    String id = UUID.randomUUID().toString();
    var req =
        HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
            .method(method, HttpRequest.BodyPublishers.noBody())
            .header("X-Correlation-Id", id);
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
            SELECT n::text,n::text,'postgres-source',5432,'retail','slot','pub','products','RUNNING','{}','test' FROM generate_series(1,2) n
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
