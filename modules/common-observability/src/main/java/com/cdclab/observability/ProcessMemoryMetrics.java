package com.cdclab.observability;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.MeterBinder;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * {@code process_resident_memory_bytes}: the resident set size of this process, the number a
 * container {@code mem_limit} is compared with. Micrometer has no such meter. The name matches the
 * one the Prometheus client libraries use, so one query covers every service.
 *
 * <p>It is read from {@code /proc/self/status}. Where that file does not exist (any OS but Linux)
 * no meter is registered.
 */
public final class ProcessMemoryMetrics implements MeterBinder {
  private static final Pattern RSS = Pattern.compile("(?m)^VmRSS:\\s+(\\d{1,15}) kB$");

  private final Path status;

  public ProcessMemoryMetrics() {
    this(Path.of("/proc/self/status"));
  }

  ProcessMemoryMetrics(Path status) {
    this.status = Objects.requireNonNull(status, "status");
  }

  @Override
  public void bindTo(MeterRegistry registry) {
    if (Files.isReadable(status)) {
      Gauge.builder("process.resident.memory", this, ProcessMemoryMetrics::residentBytes)
          .description("Resident memory size of the process")
          .baseUnit("bytes")
          .strongReference(true)
          .register(registry);
    }
  }

  private double residentBytes() {
    try {
      Matcher line = RSS.matcher(Files.readString(status, StandardCharsets.UTF_8));
      return line.find() ? Long.parseLong(line.group(1)) * 1024.0 : Double.NaN;
    } catch (IOException unreadable) {
      return Double.NaN;
    }
  }
}
