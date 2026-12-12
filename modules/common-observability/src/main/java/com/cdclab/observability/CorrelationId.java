package com.cdclab.observability;

import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/** A validated UUID; request headers never become arbitrary MDC values. */
public record CorrelationId(UUID value) {
  public static final String MDC_KEY = "correlationId";
  private static final Pattern UUID_TEXT =
      Pattern.compile(
          "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

  public CorrelationId {
    Objects.requireNonNull(value, "value");
  }

  public static CorrelationId create() {
    return new CorrelationId(UUID.randomUUID());
  }

  public static CorrelationId fromHeader(String header) {
    if (header == null || !UUID_TEXT.matcher(header).matches()) {
      return create();
    }
    return new CorrelationId(UUID.fromString(header));
  }

  @Override
  public String toString() {
    return value.toString();
  }
}
