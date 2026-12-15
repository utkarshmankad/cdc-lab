package com.cdclab.traffic;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

final class Workload {
  private final RetailWorkloadModel model;
  private final RetailWriter inventory;
  private final RetailWriter first;
  private final RetailWriter second;
  private final ExecutorService pool;
  private int products;

  Workload(
      RetailWorkloadModel model,
      Connection catalog,
      Connection laneOne,
      Connection laneTwo,
      ExecutorService pool)
      throws SQLException {
    this.model = model;
    this.inventory = new RetailWriter(catalog);
    this.first = new RetailWriter(laneOne);
    this.second = new RetailWriter(laneTwo);
    this.pool = pool;
  }

  void launch(int count) throws SQLException {
    inventory.launch(model, products, count);
    products += count;
  }

  int play(RetailWorkloadModel.Mix mix, long startNanos)
      throws SQLException, InterruptedException, java.util.concurrent.ExecutionException {
    int rows = 0;
    int ticks = mix.seconds() * RetailWorkloadModel.TICKS_PER_SECOND;
    for (int tick = 0; tick < ticks; tick++) {
      waitUntil(startNanos, tick);
      var batch = mix.at(tick);
      for (int i = 0; i < batch.catalog(); i++) {
        inventory.catalog(model.nextProduct(products));
      }
      for (int i = 0; i < batch.markdowns(); i++) {
        inventory.markdown(model.nextProduct(products), model.nextId());
      }
      for (int i = 0; i < batch.orders(); i++) {
        var lane = i % 2 == 0 ? first : second;
        lane.order(model.nextProduct(products), model.nextId(), model.nextId());
      }
      // Only one lane writes product prices. The other two place orders concurrently.
      for (var result : pool.invokeAll(List.of(commit(inventory), commit(first), commit(second)))) {
        result.get();
      }
      rows += batch.events();
    }
    waitUntil(startNanos, ticks);
    return rows;
  }

  private static Callable<Void> commit(RetailWriter writer) {
    return () -> {
      writer.flush();
      return null;
    };
  }

  private static void waitUntil(long start, int tick) throws InterruptedException {
    long due = start + tick * TimeUnit.SECONDS.toNanos(1) / RetailWorkloadModel.TICKS_PER_SECOND;
    long delay = due - System.nanoTime();
    if (delay < -TimeUnit.SECONDS.toNanos(1)) {
      throw new IllegalStateException("Workload missed its pacing deadline");
    }
    TimeUnit.NANOSECONDS.sleep(delay);
  }
}
