package com.cdclab.sink;

import static com.cdclab.sink.RetailAvro.CDC_HEARTBEAT;
import static com.cdclab.sink.RetailAvro.ORDERS;
import static com.cdclab.sink.RetailAvro.ORDER_ITEMS;
import static com.cdclab.sink.RetailAvro.PRICE_CHANGES;
import static com.cdclab.sink.RetailAvro.PRODUCTS;
import static org.assertj.core.api.Assertions.assertThat;

import com.cdclab.sink.dlq.DlqRouter;
import com.cdclab.sink.lakehouse.StorageTier;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.avro.generic.GenericRecord;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.RESTCatalog;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Runs the whole sink and checks the Silver tables with DuckDB, an independent reader (plan.md
 * M06.5, testing.md section 3): upserts, soft deletes, stale snapshot reads, cross-topic arrival
 * order and replay.
 */
class SinkSilverIT {

  private static final List<String> TOPICS =
      Arrays.stream(RetailAvro.values()).map(RetailAvro::topic).toList();
  private static final String T1 = "2026-12-12T08:00:00.123456Z";
  private static final String T2 = "2026-12-12T09:30:00Z";
  private static final String P1 = "00000000-0000-4000-8000-000000000001";
  private static final String P2 = "00000000-0000-4000-8000-000000000002";
  private static final String O1 = "00000000-0000-4000-8000-00000000000a";
  private static final String I1 = "00000000-0000-4000-8000-0000000000f1";
  private static final String I2 = "00000000-0000-4000-8000-0000000000f2";
  private static final String C1 = "00000000-0000-4000-8000-0000000000c1";

  private static final Map<RetailAvro, Integer> KEY_IDS = new EnumMap<>(RetailAvro.class);
  private static final Map<RetailAvro, Integer> ENVELOPE_IDS = new EnumMap<>(RetailAvro.class);
  private static final Map<RetailAvro, Integer> PRODUCED = new EnumMap<>(RetailAvro.class);

  private static SinkStack stack;

  @BeforeAll
  static void startStack() throws Exception {
    stack = SinkStack.start(TOPICS);
    for (RetailAvro table : RetailAvro.values()) {
      KEY_IDS.put(table, stack.register(table.topic() + "-key", table.keySchema()));
      ENVELOPE_IDS.put(table, stack.register(table.topic() + "-value", table.envelopeSchema()));
    }
  }

  @AfterAll
  static void stopStack() {
    if (stack != null) {
      stack.close();
    }
  }

  @Test
  void silverHoldsTheGuardedCurrentStateAndAReplayLeavesItUnchanged() throws Exception {
    SinkConfig config = stack.config(TOPICS);
    try (CdcSinkApplication sink = CdcSinkApplication.start(config, "it-1")) {
      // The child rows arrive, and are committed, before their parents exist.
      send(ORDER_ITEMS, "c", 1_003, null, item(I1, 1));
      send(ORDER_ITEMS, "c", 1_004, null, item(I2, 2));
      awaitCommitted();

      send(PRODUCTS, "r", 900, null, product(P1, 1_000, 5));
      send(PRODUCTS, "r", 900, null, product(P2, 2_000, 7));
      send(ORDERS, "c", 1_002, null, order("CREATED", T1));
      send(
          PRICE_CHANGES,
          "c",
          1_010,
          null,
          PRICE_CHANGES.row(C1, P1, 1_000L, 900L, "sale", "it", T1));
      send(CDC_HEARTBEAT, "u", 1_020, null, CDC_HEARTBEAT.row(1, T1, 41L));
      awaitCommitted();

      send(PRODUCTS, "u", 1_011, product(P1, 1_000, 5), product(P1, 900, 4));
      send(PRODUCTS, "d", 1_030, product(P2, 2_000, 7), null);
      send(ORDERS, "u", 1_040, order("CREATED", T1), order("CONFIRMED", T2));
      send(ORDER_ITEMS, "d", 1_041, item(I2, 2), null);
      send(CDC_HEARTBEAT, "u", 1_050, null, CDC_HEARTBEAT.row(1, T2, 42L));
      awaitCommitted();

      // Incremental-snapshot reads that are behind the live update and the live delete.
      send(PRODUCTS, "r", 1_011, null, product(P1, 1_000, 5));
      send(PRODUCTS, "r", 1_005, null, product(P2, 2_000, 7));
      awaitCommitted();

      // An update written at 1055 by a transaction that was open while a snapshot read the row at
      // 1060, and that committed afterwards.
      send(PRODUCTS, "r", 1_060, null, product(P1, 900, 4));
      awaitCommitted();
      GenericRecord late = envelope(PRODUCTS, "u", 1_055, product(P1, 900, 4), product(P1, 850, 4));
      ((GenericRecord) late.get("source")).put("sequence", "[\"1070\",\"1055\"]");
      send(PRODUCTS, late);
      awaitCommitted();

      String metrics = stack.get("http://localhost:" + sink.metricsPort() + "/metrics");
      assertThat(metrics)
          .containsPattern(silverApply("products", "upserted", 5))
          .containsPattern(silverApply("products", "soft_deleted", 1))
          .containsPattern(silverApply("products", "skipped_snapshot_behind_live", 2))
          .containsPattern(silverApply("products", "dlq_routed", 0))
          .containsPattern("cdc_sink_heartbeat_last_source_ts_seconds\\{[^}]*} 1\\.797E9")
          .containsPattern("cdc_end_to_end_freshness_seconds_bucket\\{[^}]*table=\"orders\"")
          .containsPattern(
              "cdc_sink_iceberg_commit_duration_seconds_bucket\\{[^}]*layer=\"silver\"");
    }
    List<String> state = duckDbState();
    assertThat(state)
        .containsExactly(
            // table | key | values | lsn | op | snapshot | deleted | deleted_at
            "cdc_heartbeat|1|42,2026-12-12 09:30:00|1050|u|false|false|null",
            "order_items|" + I1 + "|" + O1 + "," + P1 + ",1,450|1003|c|false|false|null",
            "order_items|"
                + I2
                + "|"
                + O1
                + ","
                + P1
                + ",2,450|1041|d|false|true|2026-12-11"
                + " 00:00:00",
            "orders|"
                + O1
                + "|cust-1,CONFIRMED,900,USD,2026-12-12 09:30:00|1040|u|false|false|null",
            "price_changes|" + C1 + "|1000,900,sale,it|1010|c|false|false|null",
            "products|" + P1 + "|850,4,2026-12-12 08:00:00.123456|1055|u|false|false|null",
            "products|"
                + P2
                + "|2000,7,2026-12-12 08:00:00.123456|1030|d|false|true|2026-12-11"
                + " 00:00:00");
    Map<String, Long> snapshots = silverSnapshots();

    // Offset replay (plan.md M06, Done when): every event is delivered again, Silver is untouched.
    stack.rewind(TOPICS);
    try (CdcSinkApplication sink = CdcSinkApplication.start(config, "it-2")) {
      awaitCommitted();
      assertThat(stack.get("http://localhost:" + sink.metricsPort() + "/metrics"))
          .containsPattern(silverApply("orders", "upserted", 0))
          .doesNotContainPattern("cdc_sink_heartbeat_last_source_ts_seconds\\{");
    }
    assertThat(silverSnapshots()).isEqualTo(snapshots);
    assertThat(duckDbState()).isEqualTo(state);
    assertThat(stack.rows(TableIdentifier.of("retail_bronze", "products_raw"))).hasSize(16);
    assertThat(stack.read(DlqRouter.DLQ_TOPIC, 0)).isEmpty();

    compactionKeepsTheStateThatDuckDbReads(state);
  }

  /** D17 can defer a table during the shared pause even when its turn has arrived. */
  private static void compactionKeepsTheStateThatDuckDbReads(List<String> state) throws Exception {
    assertThat(silverDeleteFiles()).isPositive();
    SinkConfig compacting = stack.config(TOPICS, Map.of("CDC_SINK_COMPACTION_MIN_FILES", "2"));
    try (CdcSinkApplication sink = CdcSinkApplication.start(compacting, "it-3")) {
      String endpoint = "http://localhost:" + sink.metricsPort() + "/metrics";
      Pattern compacted =
          Pattern.compile(
              "cdc_sink_iceberg_files\\{[^}]*content=\"delete\"[^}]*retail_silver.products\"} 0\\.0");
      SinkStack.await(
          "Silver products compaction",
          () -> {
            int sent = PRODUCED.get(CDC_HEARTBEAT);
            if (stack.committed(CDC_HEARTBEAT.topic()) != sent) {
              return false;
            }
            String sample = stack.get(endpoint);
            assertThat(sample).doesNotContain("cdc_sink_maintenance_failures_total{");
            if (compacted.matcher(sample).find()) {
              return true;
            }
            // Maintenance runs after offset commit and only on nonempty batches.
            send(CDC_HEARTBEAT, "u", 2_000L + sent, null, CDC_HEARTBEAT.row(1, T2, 42L));
            return false;
          });
      assertThat(silverDeleteFiles()).isZero();
      assertThat(stack.get(endpoint))
          .containsPattern(compacted)
          .contains("process_start_time_seconds")
          .doesNotContain("cdc_sink_maintenance_failures_total{");

      // The guard still knows where the moved rows are.
      send(PRODUCTS, "r", 1_011, null, product(P1, 1_000, 5));
      send(ORDERS, "u", 3_000, order("CONFIRMED", T2), order("SHIPPED", T2));
      awaitCommitted();
    }
    List<String> after = duckDbState();
    assertThat(after).hasSameSizeAs(state);
    assertThat(after.stream().filter(row -> !row.startsWith("cdc_heartbeat")).toList())
        .containsExactlyElementsOf(
            state.stream()
                .filter(row -> !row.startsWith("cdc_heartbeat"))
                .map(row ->
                    row.startsWith("orders|")
                        ? row.replace("CONFIRMED", "SHIPPED").replace("|1040|", "|3000|")
                        : row)
                .toList());
  }

  private static long silverDeleteFiles() throws Exception {
    try (RESTCatalog catalog = stack.catalog()) {
      return Long.parseLong(
          catalog
              .loadTable(TableIdentifier.of("retail_silver", "products"))
              .currentSnapshot()
              .summary()
              .get("total-delete-files"));
    }
  }

  /** Every Silver row as text, read by DuckDB through the REST catalog as the read-only account. */
  private static List<String> duckDbState() throws SQLException {
    StorageTier storage = stack.storage();
    List<String> rows = new ArrayList<>();
    try (Connection duckDb = DriverManager.getConnection("jdbc:duckdb:");
        Statement sql = duckDb.createStatement()) {
      for (String extension : List.of("avro", "httpfs", "iceberg")) {
        sql.execute("INSTALL " + extension);
        sql.execute("LOAD " + extension);
      }
      sql.execute("SET TimeZone = 'UTC'");
      bind(duckDb, "SET VARIABLE s3_secret = ?", StorageTier.READONLY_S3_SECRET);
      bind(duckDb, "SET VARIABLE s3_endpoint = ?", storage.s3Endpoint().getAuthority());
      bind(duckDb, "SET VARIABLE rest_uri = ?", storage.restUri().toString());
      sql.execute(
          "CREATE SECRET (TYPE s3, KEY_ID 'iceberg_readonly', SECRET getvariable('s3_secret'),"
              + " ENDPOINT getvariable('s3_endpoint'), URL_STYLE 'path', USE_SSL false,"
              + " REGION 'us-east-1')");
      sql.execute(
          "ATTACH 'warehouse' AS lake (TYPE iceberg, URI getvariable('rest_uri'),"
              + " AUTHORIZATION_TYPE 'none')");
      try (ResultSet result =
          sql.executeQuery(
              String.join(
                      " UNION ALL ",
                      select(
                          "products",
                          "product_id",
                          "price_cents, stock_qty, created_at::TIMESTAMP"),
                      select(
                          "orders",
                          "order_id",
                          "customer_ref, status, total_cents, currency, updated_at::TIMESTAMP"),
                      select(
                          "order_items",
                          "order_item_id",
                          "order_id, product_id, quantity, unit_price_cents"),
                      select(
                          "price_changes",
                          "price_change_id",
                          "old_price_cents, new_price_cents, reason, changed_by"),
                      select("cdc_heartbeat", "id", "seq, ts::TIMESTAMP"))
                  + " ORDER BY 1")) {
        while (result.next()) {
          rows.add(result.getString(1));
        }
      }
    }
    return rows;
  }

  /** Binds a value that DDL statements, which take no parameters, then read as a variable. */
  private static void bind(Connection duckDb, String sql, String value) throws SQLException {
    try (PreparedStatement statement = duckDb.prepareStatement(sql)) {
      statement.setString(1, value);
      statement.execute();
    }
  }

  private static String select(String table, String key, String values) {
    return "SELECT concat_ws('|', '"
        + table
        + "', "
        + key
        + ", concat_ws(',', "
        + values
        + "), source_lsn, source_op, is_snapshot, is_deleted,"
        + " coalesce(date_trunc('day', deleted_at::TIMESTAMP)::TIMESTAMP::VARCHAR, 'null'))"
        + " FROM lake.retail_silver."
        + table;
  }

  private static Map<String, Long> silverSnapshots() throws Exception {
    Map<String, Long> ids = new java.util.TreeMap<>();
    try (RESTCatalog catalog = stack.catalog()) {
      for (RetailAvro table : RetailAvro.values()) {
        Snapshot snapshot =
            catalog.loadTable(TableIdentifier.of("retail_silver", table.table())).currentSnapshot();
        ids.put(table.table(), snapshot.snapshotId());
      }
    }
    return ids;
  }

  private static void send(
      RetailAvro table, String op, long lsn, GenericRecord before, GenericRecord after)
      throws Exception {
    send(table, envelope(table, op, lsn, before, after));
  }

  private static void send(RetailAvro table, GenericRecord envelope) throws Exception {
    Object image = envelope.get("after") == null ? envelope.get("before") : envelope.get("after");
    stack.produce(
        table.topic(),
        DebeziumAvro.wire(KEY_IDS.get(table), table.key((GenericRecord) image)),
        DebeziumAvro.wire(ENVELOPE_IDS.get(table), envelope));
    PRODUCED.merge(table, 1, Integer::sum);
  }

  private static GenericRecord envelope(
      RetailAvro table, String op, long lsn, GenericRecord before, GenericRecord after) {
    return DebeziumAvro.envelope(
        table.envelopeSchema(), op, before, after, lsn, "r".equals(op) ? "incremental" : "false");
  }

  private static void awaitCommitted() throws Exception {
    for (Map.Entry<RetailAvro, Integer> entry : PRODUCED.entrySet()) {
      SinkStack.await(
          entry.getKey() + " offset " + entry.getValue(),
          () -> stack.committed(entry.getKey().topic()) == entry.getValue());
    }
  }

  private static String silverApply(String table, String outcome, int count) {
    return "cdc_sink_silver_apply_total\\{[^}]*outcome=\""
        + outcome
        + "\"[^}]*table=\""
        + table
        + "\"[^}]*} "
        + count
        + "\\.0";
  }

  private static GenericRecord product(String id, long priceCents, int stock) {
    return PRODUCTS.row(id, "SKU-" + id, "Lamp", null, priceCents, "USD", stock, true, T1, T1);
  }

  private static GenericRecord order(String status, String updatedAt) {
    return ORDERS.row(O1, "cust-1", status, 900L, "USD", T1, updatedAt);
  }

  private static GenericRecord item(String id, int quantity) {
    return ORDER_ITEMS.row(id, O1, P1, quantity, 450L, T1, T1);
  }
}
