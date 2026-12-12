package com.cdclab.observability;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;

/** Attach synchronously to the application logger; stores only sanitized request breadcrumbs. */
public final class RingBufferAppender extends AppenderBase<ILoggingEvent> {
  @Override
  protected void append(ILoggingEvent event) {
    RequestLogBuffer buffer = RequestLogBuffer.current();
    if (buffer != null) {
      buffer.record(LogEntry.from(event));
    }
  }
}
