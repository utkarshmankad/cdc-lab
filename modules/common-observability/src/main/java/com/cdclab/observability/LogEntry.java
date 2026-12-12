package com.cdclab.observability;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.classic.spi.ThrowableProxyUtil;
import java.time.Instant;
import java.util.Objects;

/** Immutable, sanitized breadcrumb matching api.md's error-envelope contract. */
public record LogEntry(
    Instant timestamp, String level, String logger, String correlationId, String message) {
  public LogEntry {
    Objects.requireNonNull(timestamp, "timestamp");
    level = LogSanitizer.sanitize(level);
    logger = LogSanitizer.sanitize(logger);
    correlationId = LogSanitizer.sanitize(correlationId);
    message = LogSanitizer.sanitize(message);
  }

  public static LogEntry from(ILoggingEvent event) {
    String message = event.getFormattedMessage();
    if (event.getThrowableProxy() != null) {
      message += " " + ThrowableProxyUtil.asString(event.getThrowableProxy());
    }
    return new LogEntry(
        Instant.ofEpochMilli(event.getTimeStamp()),
        event.getLevel().toString(),
        event.getLoggerName(),
        event.getMDCPropertyMap().get(CorrelationId.MDC_KEY),
        message);
  }

  public String diagnosticLine() {
    return "["
        + timestamp
        + "] "
        + level
        + " "
        + logger
        + " correlationId="
        + correlationId
        + " "
        + message;
  }
}
