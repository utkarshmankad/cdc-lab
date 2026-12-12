package com.cdclab.observability;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.LoggerContext;
import ch.qos.logback.classic.util.LogbackMDCAdapter;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;

class RingBufferAppenderIT {
  @Test
  void capturesRealLogbackEventsAndIsolatesConcurrentRequests() throws Exception {
    var context = new LoggerContext();
    try (var executor = Executors.newFixedThreadPool(2)) {
      context.setMDCAdapter((LogbackMDCAdapter) org.slf4j.MDC.getMDCAdapter());
      var appender = new RingBufferAppender();
      appender.setContext(context);
      appender.start();
      Logger logger = context.getLogger("integration");
      logger.addAppender(appender);
      logger.setAdditive(false);
      var barrier = new CyclicBarrier(2);
      var first = executor.submit(() -> capture(logger, barrier, "first"));
      var second = executor.submit(() -> capture(logger, barrier, "second"));
      assertThat(first.get())
          .contains("first", "[REDACTED]")
          .doesNotContain("second", "synthetic-value");
      assertThat(second.get())
          .contains("second", "[REDACTED]")
          .doesNotContain("first", "synthetic-value");
      logger.info("outside a request");
      appender.stop();
    } finally {
      context.stop();
    }
  }

  private static String capture(Logger logger, CyclicBarrier barrier, String name)
      throws Exception {
    try (var buffer = RequestLogBuffer.open(CorrelationId.create())) {
      barrier.await();
      logger.info("{} password={}", name, "synthetic-value");
      logger.warn(name + " failure", new IllegalStateException("token=synthetic-value"));
      assertThat(buffer.snapshot())
          .hasSize(2)
          .allSatisfy(entry ->
              assertThat(entry.correlationId()).isEqualTo(buffer.correlationId().toString()));
      var layout = new SanitizingLayout();
      var event =
          new ch.qos.logback.classic.spi.LoggingEvent(
              "test",
              logger,
              ch.qos.logback.classic.Level.INFO,
              "password=synthetic-value",
              null,
              null);
      assertThat(layout.doLayout(event)).contains("[REDACTED]").doesNotContain("synthetic-value");
      return buffer.dump();
    }
  }
}
