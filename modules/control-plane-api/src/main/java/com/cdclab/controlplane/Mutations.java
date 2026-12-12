package com.cdclab.controlplane;

import com.cdclab.observability.ErrorResponse;
import com.cdclab.observability.RequestLogBuffer;
import java.util.UUID;
import org.springframework.http.ResponseEntity;
import tools.jackson.databind.json.JsonMapper;

@org.springframework.stereotype.Component
final class Mutations {
  private static final JsonMapper JSON = new JsonMapper();
  private final IdempotencyService keys;

  Mutations(IdempotencyService keys) {
    this.keys = keys;
  }

  static UUID id(String text) {
    if (text.matches("[a-fA-F0-9]{8}(-[a-fA-F0-9]{4}){3}-[a-fA-F0-9]{12}")) {
      return UUID.fromString(text);
    }
    throw new ApiFailure(400, "INVALID_UUID");
  }

  ResponseEntity<String> execute(
      String actor, String key, Object body, int status, java.util.function.Supplier<Object> work) {
    var req =
        ((org.springframework.web.context.request.ServletRequestAttributes)
                org.springframework.web.context.request.RequestContextHolder
                    .currentRequestAttributes())
            .getRequest();
    return keys.execute(
        actor,
        key,
        req.getMethod(),
        req.getRequestURI(),
        body == null ? null : JSON.writeValueAsString(body),
        () -> {
          try {
            return new IdempotencyService.Result(status, JSON.writeValueAsString(work.get()));
          } catch (ApiFailure failure) {
            org.slf4j.LoggerFactory.getLogger(Mutations.class).warn("Mutation rejected");
            var logs = (RequestLogBuffer) req.getAttribute(RequestLogBuffer.class.getName());
            return new IdempotencyService.Result(
                failure.status,
                JSON.writeValueAsString(
                    ErrorResponse.from(failure.code, failure.code.replace('_', ' '), logs)));
          }
        });
  }
}
