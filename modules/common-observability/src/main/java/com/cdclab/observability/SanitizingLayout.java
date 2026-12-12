package com.cdclab.observability;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.LayoutBase;

/** Safe console/file layout, including formatted arguments, logger names, MDC ID and exceptions. */
public final class SanitizingLayout extends LayoutBase<ILoggingEvent> {
  @Override
  public String doLayout(ILoggingEvent event) {
    return LogEntry.from(event).diagnosticLine() + System.lineSeparator();
  }
}
