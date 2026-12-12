package com.cdclab.sink.pipeline;

import java.time.Duration;

/** Waits between retries; replaceable in tests. */
@FunctionalInterface
public interface Sleeper {

  /**
   * Waits.
   *
   * @param duration how long
   * @throws InterruptedException if interrupted while waiting
   */
  void sleep(Duration duration) throws InterruptedException;
}
