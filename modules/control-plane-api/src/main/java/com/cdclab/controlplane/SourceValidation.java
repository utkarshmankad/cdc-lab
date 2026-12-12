package com.cdclab.controlplane;

import java.util.List;
import java.util.Set;

final class SourceValidation {
  private static final Set<String> TABLES =
      Set.of(
          "public.products",
          "public.orders",
          "public.order_items",
          "public.price_changes",
          "public.cdc_heartbeat",
          "public.debezium_signal");

  private SourceValidation() {}

  record Registration(
      String name,
      String connectorName,
      String dbHost,
      int dbPort,
      String dbName,
      String slotName,
      String publicationName,
      List<String> tableIncludeList,
      String snapshotMode,
      int heartbeatIntervalMs) {
    Registration {
      if (!identifier(name)
          || !identifier(connectorName)
          || !"postgres-source".equals(dbHost)
          || dbPort != 5432
          || !"retail".equals(dbName)
          || slotName == null
          || !slotName.matches("[a-z0-9_]{1,63}")
          || !"cdc_retail_pub".equals(publicationName)
          || tableIncludeList == null
          || tableIncludeList.stream().anyMatch(t -> t == null || !TABLES.contains(t))
          || !tableIncludeList.contains("public.debezium_signal")
          || tableIncludeList.stream().distinct().count() != tableIncludeList.size()
          || !"initial".equals(snapshotMode)
          || heartbeatIntervalMs != 15000) {
        throw new ApiFailure(400, "VALIDATION_ERROR");
      }
      tableIncludeList = List.copyOf(tableIncludeList);
    }
  }

  static boolean identifier(String name) {
    return name != null && name.matches("[a-zA-Z0-9][a-zA-Z0-9_-]{0,127}");
  }
}
