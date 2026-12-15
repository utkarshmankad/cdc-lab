package com.cdclab.sink;

import java.lang.reflect.Proxy;

/**
 * Runs an action on SIGTERM or SIGINT while the JVM is still fully usable.
 *
 * <p>A shutdown hook is too late to finish a batch. The JVM runs all hooks at the same time, and
 * Iceberg registers one that shuts down its shared worker pool ({@code ThreadPools}), so scans and
 * commits of the batch in progress are rejected. A signal handler runs before any hook.
 *
 * <p>The JDK offers signal handling only in {@code sun.misc.Signal} (supported module {@code
 * jdk.unsupported}). Naming that type directly is a compiler warning that cannot be suppressed, so
 * it is used reflectively.
 */
final class StopSignal {

  private StopSignal() {}

  /**
   * Replaces the default action (exit at once) of SIGTERM and SIGINT.
   *
   * @param action requests the stop; the process exits only when the caller lets it
   * @throws ReflectiveOperationException if this JVM has no signal support
   */
  static void install(Runnable action) throws ReflectiveOperationException {
    Class<?> signal = Class.forName("sun.misc.Signal");
    Class<?> handler = Class.forName("sun.misc.SignalHandler");
    Object proxy =
        Proxy.newProxyInstance(
            StopSignal.class.getClassLoader(),
            new Class<?>[] {handler},
            (self, method, args) ->
                switch (method.getName()) {
                  case "handle" -> {
                    action.run();
                    yield null;
                  }
                  case "equals" -> self == args[0];
                  case "hashCode" -> System.identityHashCode(self);
                  default -> "StopSignal";
                });
    for (String name : new String[] {"TERM", "INT"}) {
      signal
          .getMethod("handle", signal, handler)
          .invoke(null, signal.getConstructor(String.class).newInstance(name), proxy);
    }
  }
}
