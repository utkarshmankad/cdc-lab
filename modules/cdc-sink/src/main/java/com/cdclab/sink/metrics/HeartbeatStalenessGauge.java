package com.cdclab.sink.metrics;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * {@code cdc_sink_heartbeat_last_source_ts_seconds}: the source time of the newest heartbeat that
 * is committed to Silver. Alerts compare it with the current time, so it keeps measuring when no
 * events flow.
 *
 * <p>The gauge appears with the first committed heartbeat. A value of 0 before that would look like
 * decades of staleness and raise a false alarm.
 */
public final class HeartbeatStalenessGauge {

  private static final long NONE = Long.MIN_VALUE;

  private final MeterRegistry registry;
  private final AtomicLong lastSourceMillis = new AtomicLong(NONE);

  /**
   * Creates the gauge without registering it.
   *
   * @param registry where the first heartbeat registers it
   */
  public HeartbeatStalenessGauge(MeterRegistry registry) {
    this.registry = Objects.requireNonNull(registry, "registry");
  }

  /**
   * Records a heartbeat. Call it only after the Silver commit that contains the heartbeat.
   *
   * @param sourceTime source timestamp of the heartbeat; older ones than the last are ignored
   */
  public void committed(Instant sourceTime) {
    long millis = sourceTime.toEpochMilli();
    if (lastSourceMillis.getAndAccumulate(millis, Math::max) == NONE) {
      Gauge.builder(
              "cdc.sink.heartbeat.last.source.ts", lastSourceMillis, last -> last.get() / 1000.0)
          .description("Source timestamp of the last heartbeat committed to Silver")
          .baseUnit("seconds")
          .register(registry);
    }
  }
}
