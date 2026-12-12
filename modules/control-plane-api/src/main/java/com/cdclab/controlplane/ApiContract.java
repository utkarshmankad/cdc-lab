package com.cdclab.controlplane;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.servers.Server;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ApiContract {
  @Bean
  org.springdoc.core.customizers.OpenApiCustomizer errors() {
    return spec -> {
      io.swagger.v3.oas.models.media.Schema<?> schema =
          spec.getComponents().getSchemas().get("ErrorResponse");
      schema
          .getProperties()
          .put(
              "errorCode",
              new io.swagger.v3.oas.models.media.StringSchema()
                  ._enum(
                      java.util.List.of(
                          "MISSING_IDEMPOTENCY_KEY",
                          "VALIDATION_ERROR",
                          "INVALID_CURSOR",
                          "INVALID_LIMIT",
                          "INVALID_UUID",
                          "INVALID_COMPATIBILITY_MODE",
                          "UNAUTHORIZED",
                          "FORBIDDEN",
                          "SOURCE_NOT_FOUND",
                          "EXPERIMENT_NOT_FOUND",
                          "SCHEMA_SUBJECT_NOT_FOUND",
                          "SOURCE_ALREADY_EXISTS",
                          "IDEMPOTENCY_PAYLOAD_MISMATCH",
                          "IDEMPOTENCY_IN_PROGRESS",
                          "INVALID_STATE_TRANSITION",
                          "UNSUPPORTED_COLLECTION",
                          "SCHEMA_INCOMPATIBLE",
                          "CONNECT_CLUSTER_ERROR",
                          "SCHEMA_REGISTRY_ERROR",
                          "CONNECT_CLUSTER_UNREACHABLE",
                          "SCHEMA_REGISTRY_UNREACHABLE",
                          "SOURCE_DB_UNREACHABLE",
                          "INTERNAL_ERROR")));
      schema.setRequired(java.util.List.of("errorCode", "message", "logs", "logsDump"));
    };
  }

  @Bean
  OpenAPI api() {
    return new OpenAPI()
        .info(new Info().title("CDC Lab Control Plane").version("v1"))
        .addServersItem(new Server().url("http://localhost:8080"));
  }
}
