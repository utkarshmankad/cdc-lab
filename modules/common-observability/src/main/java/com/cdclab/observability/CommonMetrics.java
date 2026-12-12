package com.cdclab.observability;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.Objects;
import java.util.regex.Pattern;

/** Installs bounded-cardinality application tags before any meters are registered. */
public final class CommonMetrics {
  private static final Pattern LABEL = Pattern.compile("[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}");

  private CommonMetrics() {}

  public static void configure(MeterRegistry registry, String application, String instance) {
    Objects.requireNonNull(registry, "registry");
    validate(application);
    validate(instance);
    registry.config().commonTags("application", application, "instance", instance);
  }

  private static void validate(String label) {
    if (label == null || !LABEL.matcher(label).matches()) {
      throw new IllegalArgumentException(
          "Metric identity must be a non-empty service label of at most 64 characters");
    }
  }
}
