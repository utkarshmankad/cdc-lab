package com.cdclab.observability;

import java.util.ArrayDeque;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;
import org.slf4j.MDC;

/**
 * Request-owned ring buffer. Use try-with-resources on the request thread, before async logging.
 */
public final class RequestLogBuffer implements AutoCloseable {
  public static final int MAX_ENTRIES = 50;
  private static final ThreadLocal<RequestLogBuffer> CURRENT = new ThreadLocal<>();
  private final CorrelationId correlationId;
  private final ArrayDeque<LogEntry> entries = new ArrayDeque<>(MAX_ENTRIES);
  private final Thread owner = Thread.currentThread();
  private final RequestLogBuffer previous;
  private final String previousMdc;
  private final Object lock = new Object();
  private boolean closed;

  private RequestLogBuffer(CorrelationId correlationId) {
    this.correlationId = Objects.requireNonNull(correlationId, "correlationId");
    previous = CURRENT.get();
    previousMdc = MDC.get(CorrelationId.MDC_KEY);
    CURRENT.set(this);
    MDC.put(CorrelationId.MDC_KEY, correlationId.toString());
  }

  public static RequestLogBuffer open(CorrelationId correlationId) {
    return new RequestLogBuffer(correlationId);
  }

  static RequestLogBuffer current() {
    return CURRENT.get();
  }

  public CorrelationId correlationId() {
    return correlationId;
  }

  public void record(LogEntry entry) {
    synchronized (lock) {
      Objects.requireNonNull(entry, "entry");
      if (closed || !correlationId.toString().equals(entry.correlationId())) {
        return;
      }
      if (entries.size() == MAX_ENTRIES) {
        entries.removeFirst();
      }
      entries.addLast(entry);
    }
  }

  public List<LogEntry> snapshot() {
    synchronized (lock) {
      return List.copyOf(entries);
    }
  }

  public String dump() {
    return LogSanitizer.sanitize(
        snapshot().stream().map(LogEntry::diagnosticLine).collect(Collectors.joining("\n")));
  }

  @Override
  public void close() {
    synchronized (lock) {
      if (closed) {
        return;
      }
      if (owner != Thread.currentThread() || CURRENT.get() != this) {
        throw new IllegalStateException(
            "Close request scopes in reverse order on their owning thread");
      }
      closed = true;
      if (previous == null) {
        CURRENT.remove();
      } else {
        CURRENT.set(previous);
      }
      if (previousMdc == null) {
        MDC.remove(CorrelationId.MDC_KEY);
      } else {
        MDC.put(CorrelationId.MDC_KEY, previousMdc);
      }
    }
  }
}
