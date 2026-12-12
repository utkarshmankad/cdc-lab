package com.cdclab.observability;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Instant;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

class RequestLogBufferTest {
  @AfterEach
  void clearMdc() {
    MDC.clear();
    assertThat(RequestLogBuffer.current()).isNull();
  }

  private static LogEntry entry(CorrelationId id, String message) {
    return new LogEntry(Instant.EPOCH, "INFO", "test", id.toString(), message);
  }

  @Test
  void boundsEntriesRetainsLatestAndReturnsImmutableSnapshot() {
    try (var buffer = RequestLogBuffer.open(CorrelationId.create())) {
      for (int i = 0; i < 60; i++) {
        buffer.record(entry(buffer.correlationId(), "event-" + i));
      }
      assertThat(buffer.snapshot()).hasSize(50);
      assertThat(buffer.snapshot().getFirst().message()).isEqualTo("event-10");
      assertThat(buffer.snapshot().getLast().message()).isEqualTo("event-59");
      assertThatThrownBy(() -> buffer.snapshot().clear())
          .isInstanceOf(UnsupportedOperationException.class);
      assertThat(buffer.dump()).contains("event-10", "event-59");
    }
  }

  @Test
  void isolatesCorrelationAndRestoresNestedScope() {
    MDC.put(CorrelationId.MDC_KEY, "outer-context");
    try (var outer = RequestLogBuffer.open(CorrelationId.create())) {
      outer.record(entry(CorrelationId.create(), "wrong-request"));
      try (var inner = RequestLogBuffer.open(CorrelationId.create())) {
        inner.record(entry(inner.correlationId(), "password=synthetic-value"));
        assertThat(inner.dump()).contains("[REDACTED]").doesNotContain("synthetic-value");
        assertThat(RequestLogBuffer.current()).isSameAs(inner);
        assertThatThrownBy(outer::close).isInstanceOf(IllegalStateException.class);
      }
      assertThat(RequestLogBuffer.current()).isSameAs(outer);
      assertThat(MDC.get(CorrelationId.MDC_KEY)).isEqualTo(outer.correlationId().toString());
      assertThat(outer.snapshot()).isEmpty();
    }
    assertThat(MDC.get(CorrelationId.MDC_KEY)).isEqualTo("outer-context");
  }

  @Test
  void closedBuffersIgnoreNewRecordsAndCannotCloseOnAnotherThread() throws Exception {
    var buffer = RequestLogBuffer.open(CorrelationId.create());
    try (buffer;
        var executor = Executors.newSingleThreadExecutor()) {
      executor
          .submit(() -> {
            assertThat(RequestLogBuffer.current()).isNull();
            assertThatThrownBy(buffer::close).isInstanceOf(IllegalStateException.class);
          })
          .get();
      assertThatThrownBy(() -> buffer.record(null)).isInstanceOf(NullPointerException.class);
    }
    buffer.close();
    buffer.record(entry(buffer.correlationId(), "late"));
    assertThat(buffer.snapshot()).isEmpty();
    assertThat(MDC.get(CorrelationId.MDC_KEY)).isNull();
  }

  @Test
  void rejectsNullIdentityWithoutChangingContext() {
    assertThatThrownBy(() -> RequestLogBuffer.open(null)).isInstanceOf(NullPointerException.class);
  }
}
