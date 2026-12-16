package com.cdclab.traffic;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;

public final class Generator {
  static final String SOURCE_URL =
      "jdbc:postgresql://postgres-source:5432/retail?connectTimeout=5&socketTimeout=10";

  private Generator() {}

  public static void main(String[] args) {
    try {
      run(
          System.getenv().getOrDefault("CDC_SOURCE_URL", SOURCE_URL),
          System.getenv("CDC_TRAFFIC_GEN_PASSWORD"),
          RetailWorkloadModel.BASELINE,
          new RetailWorkloadModel.Mix(120, Integer.parseInt(args[0]), 0, 40),
          RetailWorkloadModel.COOLDOWN);
    } catch (InterruptedException interrupted) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Workload interrupted");
    } catch (SQLException | ExecutionException failure) {
      throw new IllegalStateException("Retail workload transaction failed");
    }
  }

  static void run(
      String url,
      String password,
      RetailWorkloadModel.Mix baseline,
      RetailWorkloadModel.Mix burst,
      RetailWorkloadModel.Mix cooldown)
      throws SQLException, InterruptedException, ExecutionException {
    String role = "traffic_gen_user";
    try (var catalog = DriverManager.getConnection(url, role, password);
        var laneOne = DriverManager.getConnection(url, role, password);
        var laneTwo = DriverManager.getConnection(url, role, password);
        var pool = Executors.newFixedThreadPool(3)) {
      var workload =
          new Workload(
              new RetailWorkloadModel(UUID.randomUUID().getMostSignificantBits()),
              catalog,
              laneOne,
              laneTwo,
              pool);
      workload.launch(RetailWorkloadModel.SEED_PRODUCTS);
      long start = System.nanoTime();
      long baselineStart = System.currentTimeMillis();
      System.out.println("BASELINE " + baselineStart);
      int steady = workload.play(baseline, start);
      long sale = System.nanoTime();
      System.out.println("BURST " + System.currentTimeMillis() + " " + steady);
      workload.launch(RetailWorkloadModel.LAUNCH_PRODUCTS);
      int flash = workload.play(burst, sale);
      long drain = System.nanoTime();
      System.out.println(
          "COOLDOWN "
              + System.currentTimeMillis()
              + " "
              + flash
              + " "
              + RetailWorkloadModel.LAUNCH_PRODUCTS);
      int tail = workload.play(cooldown, drain);
      System.out.println("COMPLETE " + System.currentTimeMillis() + " " + tail);
    }
  }
}
