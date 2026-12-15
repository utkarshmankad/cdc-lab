package com.cdclab.sink;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.iceberg.util.ThreadPools;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Sends a real SIGTERM to a child JVM whose last batch still needs Iceberg's worker pool. */
@Timeout(60)
class StopSignalTest {

  @Test
  void theBatchInProgressCanStillUseTheIcebergPoolAfterSigterm() throws Exception {
    assertThat(terminate("signal")).containsExactly("READY", "COMMITTED", "EXIT 0");
  }

  /** The reason for {@link StopSignal}. If this fails, Iceberg no longer stops its pool early. */
  @Test
  void aShutdownHookAloneLosesTheIcebergPool() throws Exception {
    assertThat(terminate("hook")).containsExactly("READY", "REJECTED", "EXIT 143");
  }

  private static List<String> terminate(String mode) throws IOException, InterruptedException {
    Process child =
        new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp",
                System.getProperty("java.class.path"),
                Child.class.getName(),
                mode)
            .redirectError(ProcessBuilder.Redirect.DISCARD)
            .start();
    try (BufferedReader output = child.inputReader()) {
      List<String> lines = new ArrayList<>(List.of(output.readLine()));
      child.toHandle().destroy(); // SIGTERM; Process.destroy() would also close the output
      output.lines().forEach(lines::add);
      assertThat(child.waitFor(30, TimeUnit.SECONDS)).isTrue();
      lines.add("EXIT " + child.exitValue());
      return lines;
    } finally {
      child.destroyForcibly();
    }
  }

  /** Stands in for the sink: the stop request arrives while a batch is in progress. */
  static final class Child {
    private Child() {}

    public static void main(String[] args) throws Exception {
      ThreadPools.getWorkerPool().submit(() -> {}).get();
      CountDownLatch stop = new CountDownLatch(1);
      CountDownLatch done = new CountDownLatch(1);
      if (args[0].equals("signal")) {
        StopSignal.install(stop::countDown);
      } else {
        Runtime.getRuntime()
            .addShutdownHook(
                new Thread(() -> {
                  stop.countDown();
                  await(done);
                }));
      }
      System.out.println("READY");
      await(stop);
      Thread.sleep(1000); // The batch goes on; by now every shutdown hook would have started.
      try {
        ThreadPools.getWorkerPool().submit(() -> {}).get();
        System.out.println("COMMITTED");
      } catch (RejectedExecutionException rejected) {
        System.out.println("REJECTED");
      }
      done.countDown();
    }

    private static void await(CountDownLatch latch) {
      try {
        latch.await();
      } catch (InterruptedException interrupted) {
        Thread.currentThread().interrupt();
      }
    }
  }
}
