package com.cdclab.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

class CommonMetricsTest {
  @Test
  void appliesStableApplicationAndInstanceTags() {
    var registry = new SimpleMeterRegistry();
    try {
      CommonMetrics.configure(registry, "control-plane-api", "local-1");
      var counter = registry.counter("cdc.events");
      counter.increment();
      assertThat(counter.getId().getTag("application")).isEqualTo("control-plane-api");
      assertThat(counter.getId().getTag("instance")).isEqualTo("local-1");
      assertThat(counter.count()).isEqualTo(1);
      assertThatThrownBy(() -> CommonMetrics.configure(registry, null, "one"))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> CommonMetrics.configure(registry, "ok", "bad label"))
          .isInstanceOf(IllegalArgumentException.class);
      assertThatThrownBy(() -> CommonMetrics.configure(registry, "a".repeat(65), "one"))
          .isInstanceOf(IllegalArgumentException.class);
    } finally {
      registry.close();
    }
  }
}
