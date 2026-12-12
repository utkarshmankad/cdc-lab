package com.cdclab.observability;

import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/** The common API error envelope. Sanitization is enforced at construction, not left to callers. */
public record ErrorResponse(
    String errorCode, String message, List<LogEntry> logs, String logsDump) {
  private static final Pattern CODE = Pattern.compile("[A-Z][A-Z0-9_]*");

  public ErrorResponse {
    if (errorCode == null || !CODE.matcher(errorCode).matches()) {
      throw new IllegalArgumentException("errorCode must be an upper-snake-case identifier");
    }
    message = LogSanitizer.sanitize(message);
    logs = List.copyOf(Objects.requireNonNull(logs, "logs"));
    if (logs.size() > RequestLogBuffer.MAX_ENTRIES) {
      logs = List.copyOf(logs.subList(logs.size() - RequestLogBuffer.MAX_ENTRIES, logs.size()));
    }
    if (logs.stream().map(LogEntry::correlationId).distinct().count() > 1) {
      throw new IllegalArgumentException("Error breadcrumbs must belong to one correlation ID");
    }
    logsDump = LogSanitizer.sanitize(logsDump);
  }

  public static ErrorResponse from(String code, String message, RequestLogBuffer buffer) {
    return new ErrorResponse(code, message, buffer.snapshot(), buffer.dump());
  }
}
