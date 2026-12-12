package com.cdclab.sink.silver;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cdclab.sink.lakehouse.LakehouseBootstrap;
import java.io.IOException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class IcebergSilverWriterTest {

  private static final TableIdentifier PRODUCTS = TableIdentifier.of("retail_silver", "products");
  private static final TableIdentifier ORDERS = TableIdentifier.of("retail_silver", "orders");
  private static final TableIdentifier HEARTBEAT =
      TableIdentifier.of("retail_silver", "cdc_heartbeat");
  private static final OffsetDateTime NOW =
      OffsetDateTime.of(2026, 12, 12, 10, 0, 0, 0, ZoneOffset.UTC);
  private static final long TS = 1_797_000_000_000L;

  private HookedCatalog catalog;
  private IcebergSilverWriter writer;

  @BeforeEach
  void open() {
    catalog = new HookedCatalog();
    catalog.initialize("test", Map.of());
    new LakehouseBootstrap().bootstrap(catalog);
    writer = new IcebergSilverWriter(catalog, 1, 1_000);
  }

  @AfterEach
  void close() throws IOException {
    catalog.close();
  }

  @Test
  void insertsUpdatesAndSoftDeletesWithOneCommitPerBatch() throws IOException {
    SilverResult inserted =
        apply(PRODUCTS, product("p-1", "c", 10, 100), product("p-2", "r", 11, 200));
    assertThat(inserted.outcomes()).containsExactly(Map.entry(ApplyOutcome.UPSERTED, 2L));
    assertThat(inserted.appliedKeys()).containsExactlyInAnyOrder("p-1", "p-2");
    assertThat(inserted.committed()).isTrue();

    SilverResult changed =
        apply(PRODUCTS, product("p-1", "u", 20, 150), product("p-2", "d", 21, 200));
    assertThat(changed.outcomes())
        .containsOnly(
            Map.entry(ApplyOutcome.UPSERTED, 1L), Map.entry(ApplyOutcome.SOFT_DELETED, 1L));

    assertThat(snapshots(PRODUCTS)).isEqualTo(2);
    Map<Object, Record> rows = rows(PRODUCTS, "product_id");
    Record updated = rows.get("p-1");
    assertThat(updated.getField("price_cents")).isEqualTo(150L);
    assertThat(updated.getField("source_lsn")).isEqualTo(20L);
    assertThat(updated.getField("source_commit_lsn")).isEqualTo(20L);
    assertThat(updated.getField("source_op")).isEqualTo("u");
    assertThat(updated.getField("source_ts_ms")).isEqualTo(TS);
    assertThat(updated.getField("is_snapshot")).isEqualTo(false);
    assertThat(updated.getField("is_deleted")).isEqualTo(false);
    assertThat(updated.getField("deleted_at")).isNull();
    assertThat(updated.getField("silver_updated_at")).isEqualTo(NOW);
    Record deleted = rows.get("p-2");
    assertThat(deleted.getField("is_deleted")).isEqualTo(true);
    assertThat(deleted.getField("source_lsn")).isEqualTo(21L);
    assertThat(deleted.getField("deleted_at"))
        .isEqualTo(Instant.ofEpochMilli(TS).atOffset(ZoneOffset.UTC));
    assertThat(deleted.getField("price_cents")).isEqualTo(200L);

    assertThat(deleteFiles(PRODUCTS))
        .isNotEmpty()
        .allSatisfy(file -> assertThat(file.content()).isEqualTo(FileContent.POSITION_DELETES));
  }

  @Test
  void aReplayedBatchCommitsNothing() throws IOException {
    SilverChange[] batch = {
      product("p-1", "c", 10, 100), product("p-1", "u", 20, 150), product("p-2", "d", 21, 1)
    };
    apply(PRODUCTS, batch);
    Map<Object, Record> before = rows(PRODUCTS, "product_id");

    SilverResult replayed = apply(PRODUCTS, batch);

    assertThat(replayed.committed()).isFalse();
    assertThat(replayed.outcomes())
        .containsExactly(Map.entry(ApplyOutcome.SKIPPED_DUPLICATE_LSN, 2L));
    assertThat(snapshots(PRODUCTS)).isEqualTo(1);
    assertThat(rows(PRODUCTS, "product_id")).isEqualTo(before);
  }

  @Test
  void aStaleSnapshotReadNeverOverwritesALiveRowOrResurrectsADeletedOne() throws IOException {
    apply(PRODUCTS, product("p-1", "u", 20, 150), product("p-2", "d", 21, 200));

    SilverResult stale = apply(PRODUCTS, product("p-1", "r", 20, 1), product("p-2", "r", 5, 1));

    assertThat(stale.outcomes())
        .containsExactly(Map.entry(ApplyOutcome.SKIPPED_SNAPSHOT_BEHIND_LIVE, 2L));
    Map<Object, Record> rows = rows(PRODUCTS, "product_id");
    assertThat(rows.get("p-1").getField("price_cents")).isEqualTo(150L);
    assertThat(rows.get("p-2").getField("is_deleted")).isEqualTo(true);

    apply(PRODUCTS, product("p-1", "r", 30, 175));
    Record refreshed = rows(PRODUCTS, "product_id").get("p-1");
    assertThat(refreshed.getField("price_cents")).isEqualTo(175L);
    assertThat(refreshed.getField("is_snapshot")).isEqualTo(true);
  }

  @Test
  void aTransactionThatWasOpenDuringTheSnapshotStillWins() throws IOException {
    // Written at LSN 50 and still open when the snapshot read the old price at 60; committed after.
    SilverChange read = product("p-1", "r", 60, 100);
    SilverChange late =
        new SilverChange("p-1", 50, 70, "u", TS, Map.of("product_id", "p-1", "price_cents", 777L));
    apply(PRODUCTS, read);

    assertThat(apply(PRODUCTS, late).committed()).isTrue();
    assertThat(prices()).containsExactly(Map.entry("p-1", 777L));

    // Replaying the stream changes nothing, also for a writer that reads the guard from the table.
    writer = new IcebergSilverWriter(catalog, 1, 1_000);
    assertThat(apply(PRODUCTS, read).outcomes())
        .containsExactly(Map.entry(ApplyOutcome.SKIPPED_SNAPSHOT_BEHIND_LIVE, 1L));
    assertThat(apply(PRODUCTS, late).committed()).isFalse();
    assertThat(prices()).containsExactly(Map.entry("p-1", 777L));
  }

  @Test
  void aRowThatMovesToAnotherPartitionLeavesNoOldVersion() throws IOException {
    apply(
        ORDERS,
        order("o-1", "c", 10, "2026-12-01T00:00:00Z"),
        order("o-2", "c", 11, "2026-12-01T01:00:00Z"));
    apply(
        ORDERS,
        order("o-1", "u", 20, "2026-12-05T00:00:00Z"),
        // Without a before image the delete has no created_at, so it lands in the null partition.
        new SilverChange("o-2", 21, 21, "d", TS, Map.of("order_id", "o-2")));

    Map<Object, Record> rows = rows(ORDERS, "order_id");
    assertThat(rows.get("o-1").getField("created_at"))
        .isEqualTo(OffsetDateTime.parse("2026-12-05T00:00:00Z"));
    assertThat(rows.get("o-2").getField("is_deleted")).isEqualTo(true);
    // Both old rows are in one partition, so one delete file covers them.
    assertThat(deleteFiles(ORDERS)).hasSize(1);
  }

  @Test
  void anUnpartitionedTableWithAnIntegerKeyKeepsOneRow() throws IOException {
    for (long beat = 1; beat <= 3; beat++) {
      apply(
          HEARTBEAT,
          new SilverChange(1, beat, beat, "u", TS + beat, Map.of("id", 1, "ts", NOW, "seq", beat)));
    }
    assertThat(rows(HEARTBEAT, "id").get(1).getField("seq")).isEqualTo(3L);
    try (CloseableIterable<FileScanTask> tasks =
        catalog.loadTable(HEARTBEAT).newScan().planFiles()) {
      assertThat(tasks)
          .allSatisfy(task -> assertThat(task.file().location()).doesNotContain("data//"));
    }
  }

  @Test
  void aRestartedWriterGuardsAgainstTheStoredRows() throws IOException {
    apply(PRODUCTS, product("p-1", "c", 10, 100), product("p-2", "c", 11, 200));
    apply(PRODUCTS, product("p-1", "u", 20, 150));

    writer = new IcebergSilverWriter(catalog, 1, 1_000);
    SilverResult result =
        apply(
            PRODUCTS,
            product("p-1", "u", 15, 1),
            product("p-2", "u", 25, 250),
            product("p-3", "c", 26, 300));

    assertThat(result.outcomes())
        .containsOnly(
            Map.entry(ApplyOutcome.SKIPPED_DUPLICATE_LSN, 1L),
            Map.entry(ApplyOutcome.UPSERTED, 2L));
    assertThat(prices())
        .containsOnly(Map.entry("p-1", 150L), Map.entry("p-2", 250L), Map.entry("p-3", 300L));
  }

  @Test
  void rowsDroppedFromABoundedIndexAreFoundInTheTable() throws IOException {
    writer = new IcebergSilverWriter(catalog, 1, 2);
    for (int i = 1; i <= 5; i++) {
      apply(PRODUCTS, product("p-" + i, "c", 10 + i, i));
    }
    // p-1 was dropped from the index long ago; p-9 is in neither place.
    SilverResult result =
        apply(
            PRODUCTS,
            product("p-1", "u", 11, -1),
            product("p-2", "u", 30, 20),
            product("p-5", "u", 31, 50),
            product("p-9", "c", 32, 9));
    assertThat(result.appliedKeys()).containsExactlyInAnyOrder("p-2", "p-5", "p-9");

    // A fresh index over more rows than it can hold behaves the same.
    writer = new IcebergSilverWriter(catalog, 1, 2);
    apply(PRODUCTS, product("p-3", "u", 40, 30), product("p-4", "u", 14, -1));
    assertThat(prices())
        .containsOnly(
            Map.entry("p-1", 1L),
            Map.entry("p-2", 20L),
            Map.entry("p-3", 30L),
            Map.entry("p-4", 4L),
            Map.entry("p-5", 50L),
            Map.entry("p-9", 9L));
  }

  @Test
  void commitsOfAnotherWriterAreSeenByTheNextBatch() throws IOException {
    apply(PRODUCTS, product("p-1", "c", 10, 100));
    new IcebergSilverWriter(catalog, 2, 1_000)
        .apply(PRODUCTS, List.of(product("p-1", "u", 30, 300)), NOW);

    SilverResult result = apply(PRODUCTS, product("p-1", "u", 20, 200));

    assertThat(result.committed()).isFalse();
    assertThat(prices()).containsExactly(Map.entry("p-1", 300L));
  }

  @Test
  void aCommitThatRacesWithTheGuardFailsAndTheRetryIsCorrect() throws IOException {
    apply(PRODUCTS, product("p-1", "c", 10, 100));
    IcebergSilverWriter rival = new IcebergSilverWriter(catalog, 2, 1_000);
    catalog.afterNextLoad =
        () ->
            rival.apply(
                PRODUCTS, List.of(product("p-1", "u", 30, 300), product("p-2", "c", 31, 31)), NOW);

    SilverChange[] batch = {product("p-1", "u", 20, 200), product("p-2", "c", 21, 21)};
    assertThatThrownBy(() -> apply(PRODUCTS, batch)).isInstanceOf(ValidationException.class);
    assertThat(apply(PRODUCTS, batch).committed()).isFalse();
    assertThat(prices()).containsOnly(Map.entry("p-1", 300L), Map.entry("p-2", 31L));
  }

  @Test
  void twoFirstWritersCannotBothInsertTheSameKey() throws IOException {
    IcebergSilverWriter rival = new IcebergSilverWriter(catalog, 2, 1_000);
    catalog.afterNextLoad = () -> rival.apply(PRODUCTS, List.of(product("p-1", "u", 30, 300)), NOW);

    assertThatThrownBy(() -> apply(PRODUCTS, product("p-1", "c", 10, 100)))
        .isInstanceOf(ValidationException.class);
    assertThat(prices()).containsExactly(Map.entry("p-1", 300L));
  }

  @Test
  void aColumnAddedWhileRunningIsFilledWithoutARestart() throws IOException {
    apply(PRODUCTS, product("p-1", "c", 10, 100));
    catalog
        .loadTable(PRODUCTS)
        .updateSchema()
        .addColumn("category", Types.StringType.get())
        .commit();

    assertThat(writer.schema(PRODUCTS).findField("category")).isNotNull();
    Map<String, Object> values = new HashMap<>(product("p-2", "c", 11, 5).domain());
    values.put("category", "toys");
    apply(PRODUCTS, new SilverChange("p-2", 11, 11, "c", TS, values), product("p-1", "u", 12, 110));

    Map<Object, Record> rows = rows(PRODUCTS, "product_id");
    assertThat(rows.get("p-2").getField("category")).isEqualTo("toys");
    assertThat(rows.get("p-1").getField("category")).isNull();
    assertThat(rows.get("p-1").getField("price_cents")).isEqualTo(110L);
  }

  @Test
  void rejectsInvalidArguments() {
    assertThatThrownBy(() -> new IcebergSilverWriter(catalog, 1, 0))
        .isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> writer.apply(PRODUCTS, List.of(), null))
        .isInstanceOf(NullPointerException.class);
    assertThat(writer.apply(PRODUCTS, List.of(), NOW).committed()).isFalse();
  }

  private SilverResult apply(TableIdentifier table, SilverChange... changes) {
    return writer.apply(table, List.of(changes), NOW);
  }

  private static SilverChange product(String id, String op, long lsn, long price) {
    return new SilverChange(id, lsn, lsn, op, TS, Map.of("product_id", id, "price_cents", price));
  }

  private static SilverChange order(String id, String op, long lsn, String createdAt) {
    return new SilverChange(
        id,
        lsn,
        lsn,
        op,
        TS,
        Map.of("order_id", id, "created_at", OffsetDateTime.parse(createdAt)));
  }

  private Map<Object, Object> prices() throws IOException {
    Map<Object, Object> prices = new HashMap<>();
    rows(PRODUCTS, "product_id").forEach((k, row) -> prices.put(k, row.getField("price_cents")));
    return prices;
  }

  /** The table's rows by key; fails if a key has more than one row. */
  private Map<Object, Record> rows(TableIdentifier id, String key) throws IOException {
    Map<Object, Record> rows = new HashMap<>();
    try (CloseableIterable<Record> scan = IcebergGenerics.read(catalog.loadTable(id)).build()) {
      for (Record row : scan) {
        assertThat(rows.put(row.getField(key), row)).as("duplicate %s", row).isNull();
      }
    }
    return rows;
  }

  private int snapshots(TableIdentifier id) {
    List<Object> all = new ArrayList<>();
    catalog.loadTable(id).snapshots().forEach(all::add);
    return all.size();
  }

  /** The delete files a reader of the table has to apply. */
  private Collection<DeleteFile> deleteFiles(TableIdentifier id) throws IOException {
    Map<String, DeleteFile> files = new HashMap<>();
    try (CloseableIterable<FileScanTask> tasks = catalog.loadTable(id).newScan().planFiles()) {
      tasks.forEach(task -> task.deletes().forEach(file -> files.put(file.location(), file)));
    }
    return files.values();
  }

  /** Runs an action right after a table is loaded, to interleave another writer's commit. */
  private static final class HookedCatalog extends InMemoryCatalog {

    private Runnable afterNextLoad;

    @Override
    public Table loadTable(TableIdentifier identifier) {
      Table table = super.loadTable(identifier);
      Runnable hook = afterNextLoad;
      if (hook != null) {
        afterNextLoad = null;
        // The caller must keep the state it loaded.
        table.currentSnapshot();
        hook.run();
      }
      return table;
    }
  }
}
