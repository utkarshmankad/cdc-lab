package com.cdclab.observability;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ProcessMemoryMetricsTest {
  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();

  @TempDir Path proc;

  @Test
  void readsResidentSetSizeInBytes() throws IOException {
    Path status = proc.resolve("status");
    Files.writeString(status, "Name:\tjava\nVmHWM:\t  900 kB\nVmRSS:\t  2048 kB\nThreads:\t7\n");
    new ProcessMemoryMetrics(status).bindTo(registry);
    var gauge = registry.get("process.resident.memory").gauge();
    assertThat(gauge.getId().getBaseUnit()).isEqualTo("bytes");
    assertThat(gauge.value()).isEqualTo(2048 * 1024.0);

    Files.writeString(status, "Name:\tjava\n");
    assertThat(gauge.value()).isNaN();
    Files.delete(status);
    assertThat(gauge.value()).isNaN();
  }

  @Test
  void registersNothingWithoutProcfs() {
    new ProcessMemoryMetrics(proc.resolve("absent")).bindTo(registry);
    assertThat(registry.getMeters()).isEmpty();
  }

  @Test
  void defaultSourceIsSafeOnEveryPlatform() {
    new ProcessMemoryMetrics().bindTo(registry);
    assertThat(registry.getMeters())
        .allSatisfy(meter -> assertThat(meter.measure().iterator().next().getValue()).isPositive());
  }
}
