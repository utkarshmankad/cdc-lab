package com.cdclab.sink.maintenance;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.cdclab.sink.bronze.CdcEnvelope;
import com.cdclab.sink.bronze.IcebergBronzeWriter;
import com.cdclab.sink.lakehouse.LakehouseBootstrap;
import com.cdclab.sink.lakehouse.LiveRows;
import com.cdclab.sink.metrics.SinkMetrics;
import com.cdclab.sink.silver.ApplyOutcome;
import com.cdclab.sink.silver.IcebergSilverWriter;
import com.cdclab.sink.silver.SilverChange;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TableMaintenanceTest {

  private static final TableIdentifier PRODUCTS = TableIdentifier.of("retail_silver", "products");
  private static final TableIdentifier BRONZE = TableIdentifier.of("retail_bronze", "products_raw");
  private static final OffsetDateTime NOW =
      OffsetDateTime.of(2026, 12, 12, 10, 0, 0, 0, ZoneOffset.UTC);

  private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
  private final SinkMetrics metrics = new SinkMetrics(registry);
  private final Ticker clock = new Ticker();
  private InMemoryCatalog catalog;
  private IcebergSilverWriter writer;
  private long lsn;

  @BeforeEach
  void open() {
    catalog = new InMemoryCatalog();
    catalog.initialize("test", Map.of());
    new LakehouseBootstrap().bootstrap(catalog);
    writer = new IcebergSilverWriter(catalog, 1, 1_000);
  }

  @AfterEach
  void close() throws IOException {
    catalog.close();
  }

  @Test
  void compactionKeepsEveryRowAndDropsTheDeletes() throws IOException {
    fragment(40);
    put("p-1", "d", 0);
    Map<Object, List<Object>> before = contents(PRODUCTS, "product_id");
    assertThat(files().deletes()).isGreaterThan(40);

    maintenance(PRODUCTS, 10).run();

    assertThat(contents(PRODUCTS, "product_id")).isEqualTo(before);
    assertThat(rows(PRODUCTS, "product_id").get("p-1").getField("is_deleted")).isEqualTo(true);
    // One file per non-empty bucket of products, which has four.
    assertThat(files().data()).isBetween(1, 4);
    assertThat(files().deletes()).isZero();
    assertThat(gauge("data")).isEqualTo(files().data());
    assertThat(gauge("delete")).isZero();
    assertThat(
            registry
                .get("cdc.sink.maintenance.duration")
                .tag("table", PRODUCTS.toString())
                .timer()
                .count())
        .isEqualTo(1);
  }

  @Test
  void theGuardStaysCorrectAfterRowsHaveMoved() throws IOException {
    fragment(20);
    long stale = lsn - 10;
    maintenance(PRODUCTS, 10).run();

    assertThat(writer.apply(PRODUCTS, List.of(change("p-1", "u", stale, 1)), NOW).outcomes())
        .containsExactly(Map.entry(ApplyOutcome.SKIPPED_DUPLICATE_LSN, 1L));
    put("p-1", "u", 4_711);
    put("p-new", "c", 5);
    assertThat(price("p-1")).isEqualTo(4_711L);
    // rows() fails on a key with two live versions, which a wrong row position would cause.
    assertThat(rows(PRODUCTS, "product_id")).hasSize(6);

    // A writer that reads the guard from the compacted table agrees.
    writer = new IcebergSilverWriter(catalog, 1, 1_000);
    assertThat(writer.apply(PRODUCTS, List.of(change("p-1", "u", lsn - 1, 1)), NOW).committed())
        .isFalse();
  }

  @Test
  void aBoundedIndexSurvivesCompaction() throws IOException {
    writer = new IcebergSilverWriter(catalog, 1, 2);
    fragment(20);
    maintenance(PRODUCTS, 10).run();
    for (int key = 1; key <= 5; key++) {
      put("p-" + key, "u", 100 + key);
    }
    assertThat(rows(PRODUCTS, "product_id")).hasSize(5);
    for (int key = 1; key <= 5; key++) {
      assertThat(price("p-" + key)).isEqualTo(100L + key);
    }
  }

  @Test
  void rowsFromBeforeAColumnWasAddedAreRewritten() throws IOException {
    fragment(10);
    catalog
        .loadTable(PRODUCTS)
        .updateSchema()
        .addColumn("category", Types.StringType.get())
        .commit();
    Map<String, Object> values = new HashMap<>(change("p-9", "c", ++lsn, 9).domain());
    values.put("category", "toys");
    writer.apply(PRODUCTS, List.of(new SilverChange("p-9", lsn, lsn, "c", lsn, values)), NOW);

    maintenance(PRODUCTS, 10).run();

    assertThat(rows(PRODUCTS, "product_id").get("p-9").getField("category")).isEqualTo("toys");
    assertThat(rows(PRODUCTS, "product_id").get("p-1").getField("category")).isNull();
  }

  @Test
  void bronzeKeepsEveryEventInFewerFiles() throws IOException {
    IcebergBronzeWriter bronze = new IcebergBronzeWriter(catalog, 1);
    for (int i = 0; i < 12; i++) {
      bronze.append(BRONZE, List.of(envelope(i)), NOW);
    }
    Map<Object, Record> before = rows(BRONZE, "event_id");
    maintenance(BRONZE, 10).run();
    assertThat(rows(BRONZE, "event_id")).hasSize(12).isEqualTo(before);
    assertThat(tasks(BRONZE)).hasSize(1);
  }

  @Test
  void mediumFilesAreMergedOnlyWhenEnoughHavePiledUp() throws IOException {
    IcebergBronzeWriter bronze = new IcebergBronzeWriter(catalog, 1);
    bronze.append(BRONZE, List.of(envelope(0)), NOW);
    long size = tasks(BRONZE).getFirst().file().fileSizeInBytes();
    // With this target every file of one event is medium: not small, and below the target.
    TableCompactor compactor = new TableCompactor(1, size * 2);
    for (int i = 1; i < 15; i++) {
      bronze.append(BRONZE, List.of(envelope(i)), NOW);
    }
    assertThat(compactor.compact(catalog.loadTable(BRONZE), RowRelocation.NONE)).isFalse();

    bronze.append(BRONZE, List.of(envelope(15)), NOW);
    assertThat(compactor.compact(catalog.loadTable(BRONZE), RowRelocation.NONE)).isTrue();
    assertThat(tasks(BRONZE)).hasSizeLessThan(16);
    assertThat(rows(BRONZE, "event_id")).hasSize(16);
  }

  @Test
  void oldSnapshotsAreDroppedAndTheTableStaysReadable() throws IOException {
    fragment(30);
    clock.now = Instant.now().plus(Duration.ofHours(1));
    maintenance(PRODUCTS, 10).run();
    assertThat(catalog.loadTable(PRODUCTS).snapshots()).hasSize(10);
    assertThat(rows(PRODUCTS, "product_id")).hasSize(5);
  }

  @Test
  void aTableIsLeftAloneUntilItHasGrownAndTimeHasPassed() throws IOException {
    TableMaintenance maintenance = maintenance(PRODUCTS, 30);
    fragment(5);
    maintenance.run();
    assertThat(runs()).isZero();

    fragment(40);
    maintenance.run();
    assertThat(runs()).as("looked at less than 10 s ago").isZero();
    clock.advance(TableMaintenance.CHECK_INTERVAL);
    maintenance.run();
    assertThat(runs()).isEqualTo(1);

    fragment(40);
    clock.advance(TableMaintenance.CHECK_INTERVAL);
    maintenance.run();
    assertThat(runs()).as("compacted less than 30 s ago").isEqualTo(1);
    // Far longer than ten times the duration of the first run.
    clock.advance(Duration.ofHours(1));
    maintenance.run();
    assertThat(runs()).isEqualTo(2);
  }

  @Test
  void theTableThatHasGrownMostGoesFirst() throws IOException {
    TableMaintenance both =
        new TableMaintenance(
            catalog,
            writer,
            metrics,
            List.of(PRODUCTS, BRONZE),
            1,
            10,
            Duration.ofMinutes(5),
            clock);
    both.run();
    both.run();
    IcebergBronzeWriter bronze = new IcebergBronzeWriter(catalog, 1);
    for (int i = 0; i < 100; i++) {
      bronze.append(BRONZE, List.of(envelope(i)), NOW);
    }
    clock.advance(TableMaintenance.CHECK_INTERVAL);
    both.run();
    both.run();
    assertThat(tasks(BRONZE)).as("the only table that is due").hasSize(1);

    // Bronze grows again. It was compacted just now, so it has to wait, but its need is noted.
    for (int i = 100; i < 200; i++) {
      bronze.append(BRONZE, List.of(envelope(i)), NOW);
    }
    clock.advance(TableMaintenance.CHECK_INTERVAL);
    both.run();
    both.run();
    assertThat(tasks(BRONZE)).hasSize(101);

    // Products is due and has the first turn, but lets the needier table go first.
    fragment(5);
    clock.advance(TableMaintenance.MIN_INTERVAL);
    both.run();
    assertThat(files().deletes()).isPositive();
    both.run();
    assertThat(tasks(BRONZE)).hasSize(1);

    clock.advance(Duration.ofHours(1));
    both.run();
    assertThat(files().deletes()).isZero();
  }

  @Test
  void aFailureIsCountedAndChangesNothing() throws IOException {
    fragment(20);
    Map<Object, Record> before = rows(PRODUCTS, "product_id");
    IcebergSilverWriter rival = new IcebergSilverWriter(catalog, 2, 1_000);
    RowRelocation racing =
        new RowRelocation() {
          private boolean raced;

          @Override
          public void wrote(Record row, long position) {}

          @Override
          public void closed(org.apache.iceberg.DataFile file) {
            if (!raced) {
              raced = true;
              for (int key = 1; key <= 5; key++) {
                rival.apply(PRODUCTS, List.of(change("p-" + key, "u", lsn + 100, 77)), NOW);
              }
            }
          }

          @Override
          public void committed(long snapshotId) {
            throw new AssertionError("must not commit over another writer's deletes");
          }
        };
    Table table = catalog.loadTable(PRODUCTS);
    assertThatThrownBy(() -> new TableCompactor(1, 1 << 24).compact(table, racing))
        .hasCauseInstanceOf(org.apache.iceberg.exceptions.ValidationException.class);
    assertThat(rows(PRODUCTS, "product_id")).hasSameSizeAs(before);
    assertThat(price("p-1")).isEqualTo(77L);

    catalog.dropTable(PRODUCTS, false);
    maintenance(PRODUCTS, 2).run();
    assertThat(registry.get("cdc.sink.maintenance.failures").counter().count()).isEqualTo(1);
  }

  @Test
  void nothingToDoWithoutTablesOrRows() {
    new TableMaintenance(catalog, writer, metrics, List.of(), 1, 2, Duration.ofMinutes(5), clock)
        .run();
    Table empty = catalog.loadTable(PRODUCTS);
    assertThat(new TableCompactor(1, 1).compact(empty, RowRelocation.NONE)).isFalse();
    put("p-1", "c", 1);
    Table one = catalog.loadTable(PRODUCTS);
    assertThat(new TableCompactor(1, 1 << 24).compact(one, RowRelocation.NONE)).isFalse();
  }

  /** The regression of incident #16: reads must grow with the files, not with their product. */
  @Test
  void everyFileIsOpenedOnce() throws IOException {
    fragment(40);
    List<FileScanTask> tasks = tasks(PRODUCTS);
    int references = tasks.stream().mapToInt(task -> task.deletes().size()).sum();
    int distinct = tasks.size() + LiveRows.deleteFiles(tasks).size();
    List<String> opened = new ArrayList<>();
    List<Object> keys = new ArrayList<>();

    LiveRows.read(
        counting(catalog.loadTable(PRODUCTS), opened),
        tasks,
        catalog.loadTable(PRODUCTS).schema().select("product_id"),
        Expressions.alwaysTrue(),
        (file, position, row) -> keys.add(row.getField("product_id")));

    assertThat(keys).containsExactlyInAnyOrder("p-1", "p-2", "p-3", "p-4", "p-5");
    assertThat(opened).hasSize(distinct).doesNotHaveDuplicates();
    assertThat(references).as("what the generic reader opens").isGreaterThan(2 * distinct);
  }

  @Test
  void readingStopsWhenTheVisitorHasEnough() throws IOException {
    fragment(5);
    List<Object> keys = new ArrayList<>();
    Table table = catalog.loadTable(PRODUCTS);
    LiveRows.read(
        table,
        tasks(PRODUCTS),
        table.schema().select("product_id"),
        Expressions.alwaysTrue(),
        (file, position, row) -> {
          keys.add(row.getField("product_id"));
          return false;
        });
    assertThat(keys).hasSize(1);
  }

  private static Table counting(Table table, List<String> opened) {
    FileIO io = table.io();
    FileIO counted =
        new FileIO() {
          @Override
          public InputFile newInputFile(String path) {
            opened.add(path);
            return io.newInputFile(path);
          }

          @Override
          public OutputFile newOutputFile(String path) {
            return io.newOutputFile(path);
          }

          @Override
          public void deleteFile(String path) {
            io.deleteFile(path);
          }
        };
    return (Table)
        Proxy.newProxyInstance(
            Table.class.getClassLoader(),
            new Class<?>[] {Table.class},
            (proxy, method, arguments) -> {
              if (method.getName().equals("io")) {
                return counted;
              }
              try {
                return method.invoke(table, arguments);
              } catch (InvocationTargetException failure) {
                throw failure.getCause();
              }
            });
  }

  private TableMaintenance maintenance(TableIdentifier table, int minNewFiles) {
    return new TableMaintenance(
        catalog, writer, metrics, List.of(table), 1, minNewFiles, Duration.ofMinutes(5), clock);
  }

  /** Commits batches that each change all five keys, as the sink does under load. */
  private void fragment(int batches) {
    for (int i = 0; i < batches; i++) {
      List<SilverChange> batch = new ArrayList<>();
      for (int key = 1; key <= 5; key++) {
        // The keys are last changed in different batches, so a delete file covers several files.
        if ((i + key) % 3 != 0 || i == 0) {
          batch.add(change("p-" + key, "u", ++lsn, i));
        }
      }
      writer.apply(PRODUCTS, batch, NOW);
    }
  }

  private void put(String key, String op, long price) {
    lsn++;
    writer.apply(PRODUCTS, List.of(change(key, op, lsn, price)), NOW);
  }

  private static SilverChange change(String key, String op, long lsn, long price) {
    return new SilverChange(
        key, lsn, lsn, op, lsn, Map.of("product_id", key, "price_cents", price));
  }

  private static CdcEnvelope envelope(int offset) {
    return new CdcEnvelope(
        "cdc.public.products:0:" + offset,
        "{}",
        "c",
        offset,
        1L,
        1L,
        false,
        "cdc.public.products",
        0,
        offset,
        null,
        "{}");
  }

  private long runs() {
    var timer = registry.find("cdc.sink.maintenance.duration").timer();
    return timer == null ? 0 : timer.count();
  }

  private double gauge(String content) {
    return registry
        .get("cdc.sink.iceberg.files")
        .tags("table", PRODUCTS.toString(), "content", content)
        .gauge()
        .value();
  }

  private Object price(String key) throws IOException {
    return rows(PRODUCTS, "product_id").get(key).getField("price_cents");
  }

  private Map<Object, Record> rows(TableIdentifier id, String key) throws IOException {
    Map<Object, Record> rows = new HashMap<>();
    try (CloseableIterable<Record> scan = IcebergGenerics.read(catalog.loadTable(id)).build()) {
      for (Record row : scan) {
        assertThat(rows.put(row.getField(key), row)).as("duplicate %s", row).isNull();
      }
    }
    return rows;
  }

  /** The table's columns by key, without the internal ones a reader may append. */
  private Map<Object, List<Object>> contents(TableIdentifier id, String key) throws IOException {
    Map<Object, List<Object>> contents = new HashMap<>();
    var columns = catalog.loadTable(id).schema().columns();
    rows(id, key)
        .forEach((k, row) ->
            contents.put(k, columns.stream().map(column -> row.getField(column.name())).toList()));
    return contents;
  }

  private List<FileScanTask> tasks(TableIdentifier id) throws IOException {
    List<FileScanTask> all = new ArrayList<>();
    try (CloseableIterable<FileScanTask> tasks = catalog.loadTable(id).newScan().planFiles()) {
      tasks.forEach(all::add);
    }
    return all;
  }

  private record Files(int data, int deletes) {}

  private Files files() throws IOException {
    List<FileScanTask> tasks = tasks(PRODUCTS);
    return new Files(tasks.size(), LiveRows.deleteFiles(tasks).size());
  }

  private static final class Ticker extends Clock {
    private Instant now = Instant.parse("2026-12-12T10:00:00Z");

    void advance(Duration by) {
      now = now.plus(by);
    }

    @Override
    public Instant instant() {
      return now;
    }

    @Override
    public ZoneId getZone() {
      return ZoneOffset.UTC;
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }
  }
}
