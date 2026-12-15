package com.cdclab.sink;

import com.cdclab.observability.LogSanitizer;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/** Process entry point of the {@code cdc-sink} container. */
public final class CdcSinkMain {

  private CdcSinkMain() {}

  /**
   * Starts the sink and blocks until it stops. SIGTERM ends the loop after the batch in progress;
   * only then does the JVM shut down, and the shutdown hook releases the resources.
   *
   * @param args ignored
   * @throws InterruptedException if interrupted while waiting
   */
  public static void main(String[] args) throws InterruptedException {
    PrintStream err = new PrintStream(System.err, true, StandardCharsets.UTF_8);
    SinkConfig config;
    try {
      config = SinkConfig.fromEnv(System.getenv());
    } catch (IllegalArgumentException invalid) {
      err.println("cdc-sink: invalid configuration: " + invalid.getMessage());
      System.exit(2);
      return;
    }
    String instance = System.getenv().getOrDefault("HOSTNAME", "cdc-sink");
    CdcSinkApplication app;
    try {
      app = CdcSinkApplication.start(config, instance);
    } catch (IOException | RuntimeException failure) {
      // Dependencies not reachable yet, or a drifted lakehouse layout: exit so Compose restarts us.
      err.println("cdc-sink: start-up failed: " + LogSanitizer.sanitize(failure.toString()));
      System.exit(1);
      return;
    }
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  try {
                    app.close();
                  } catch (IOException closeFailure) {
                    err.println(
                        "cdc-sink: shutdown error: "
                            + LogSanitizer.sanitize(closeFailure.toString()));
                  }
                },
                "cdc-sink-shutdown"));
    try {
      StopSignal.install(app::stop);
    } catch (ReflectiveOperationException unsupported) {
      // The hook above still stops the loop, but the batch in progress may be replayed.
      err.println("cdc-sink: no signal handling: " + LogSanitizer.sanitize(unsupported.toString()));
    }
    while (!app.awaitTermination(Duration.ofSeconds(60))) {
      // keep the main thread alive while the loop runs
    }
    // A loop that ended on its own had a fatal error: exit non-zero so the container restarts.
    System.exit(app.stopRequested() ? 0 : 1);
  }
}
