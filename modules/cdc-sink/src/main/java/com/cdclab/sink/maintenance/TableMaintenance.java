package com.cdclab.sink.maintenance;

import com.cdclab.sink.lakehouse.LakehouseTables;
import com.cdclab.sink.metrics.SinkMetrics;
import com.cdclab.sink.silver.SilverWriter;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Queue;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps the lakehouse tables healthy while the sink writes them: merges small files and drops old
 * snapshots (architecture.md section 4.2, Decision D17). Without it every micro-batch makes the
 * tables slower to read, until the sink cannot start any more (incident #16).
 *
 * <p>The sink loop calls {@link #run()} after a batch whose offsets are committed. Each call looks
 * at one table, so the pause stays short, and all runs together get at most about a sixth of the
 * time. The loop is the only writer of the tables, so a rewrite cannot race with a batch. A failure
 * is logged and counted, never thrown: the data is already safe, and the next call tries again.
 */
public final class TableMaintenance {

  private static final Logger LOG = LoggerFactory.getLogger(TableMaintenance.class);

  /** Shortest time between two looks at the same table. */
  static final Duration CHECK_INTERVAL = Duration.ofSeconds(10);

  /** Shortest time between two compactions of the same table. */
  static final Duration MIN_INTERVAL = Duration.ofSeconds(30);

  /** After a run that took {@code t}, no table is maintained for {@code PAUSE_FACTOR * t}. */
  static final int PAUSE_FACTOR = 5;

  private static final int MIN_SNAPSHOTS = 10;
  private static final long TARGET_FILE_BYTES = 16L * 1024 * 1024;

  private final Catalog catalog;
  private final SilverWriter silver;
  private final SinkMetrics metrics;
  private final int minNewFiles;
  private final Duration snapshotMaxAge;
  private final Clock clock;
  private final TableCompactor compactor;
  private final Queue<TableIdentifier> turn;
  private final Map<TableIdentifier, State> states = new HashMap<>();
  private Instant quietUntil = Instant.MIN;

  /**
   * When a table may be looked at and compacted next, how many files the last pass left, and how
   * many had been added when it was last looked at.
   */
  private record State(Instant nextCheck, Instant nextCompaction, long baseline, long growth) {}

  /**
   * Creates the maintenance of some tables.
   *
   * @param catalog the lakehouse catalog
   * @param silver remembers where Silver rows are, and must learn when they move
   * @param metrics records file counts and maintenance runs
   * @param tables the tables to maintain
   * @param partitionId distinguishes file names of concurrent writer processes
   * @param minNewFiles data and delete files added since the last pass that make a table due
   * @param snapshotMaxAge snapshots older than this are dropped
   * @param clock source of time
   */
  public TableMaintenance(
      Catalog catalog,
      SilverWriter silver,
      SinkMetrics metrics,
      Collection<TableIdentifier> tables,
      int partitionId,
      int minNewFiles,
      Duration snapshotMaxAge,
      Clock clock) {
    this.catalog = Objects.requireNonNull(catalog, "catalog");
    this.silver = Objects.requireNonNull(silver, "silver");
    this.metrics = Objects.requireNonNull(metrics, "metrics");
    this.turn = new ArrayDeque<>(tables);
    this.minNewFiles = minNewFiles;
    this.snapshotMaxAge = Objects.requireNonNull(snapshotMaxAge, "snapshotMaxAge");
    this.clock = Objects.requireNonNull(clock, "clock");
    this.compactor = new TableCompactor(partitionId, TARGET_FILE_BYTES);
  }

  /** Looks at the next table and maintains it if it is due. */
  public void run() {
    TableIdentifier table = turn.poll();
    if (table == null) {
      return;
    }
    turn.add(table);
    Instant now = clock.instant();
    State state = states.getOrDefault(table, new State(Instant.MIN, Instant.MIN, 0, 0));
    if (now.isBefore(state.nextCheck())) {
      return;
    }
    Instant nextCheck = now.plus(CHECK_INTERVAL);
    State next;
    try {
      Table current = catalog.loadTable(table);
      long files = record(table, current);
      long growth = files - state.baseline();
      next = new State(nextCheck, state.nextCompaction(), state.baseline(), growth);
      if (growth >= minNewFiles
          && !now.isBefore(state.nextCompaction())
          && !now.isBefore(quietUntil)
          && noneHasGrownMore(table, growth)) {
        long started = System.nanoTime();
        maintain(table, current);
        Duration took = Duration.ofNanos(System.nanoTime() - started);
        metrics.maintenance(table, took);
        long left = record(table, current);
        quietUntil = now.plus(took.multipliedBy(PAUSE_FACTOR + 1L));
        next = new State(nextCheck, now.plus(MIN_INTERVAL), left, 0);
        LOG.info("Maintained a table: {} files became {}", files, left);
      }
    } catch (RuntimeException failure) {
      metrics.maintenanceFailed(table);
      LOG.warn("Table maintenance failed; it will be tried again", failure);
      // No growth: a table that cannot be maintained must not hold up the others.
      next = new State(nextCheck, now.plus(MIN_INTERVAL), state.baseline(), 0);
    }
    states.put(table, next);
  }

  /** Tables share the time, so the one that needs it most goes first and none is starved. */
  private boolean noneHasGrownMore(TableIdentifier table, long growth) {
    return states.entrySet().stream()
        .allMatch(other -> other.getKey().equals(table) || other.getValue().growth() <= growth);
  }

  private void maintain(TableIdentifier id, Table table) {
    boolean isSilver = LakehouseTables.SILVER.equals(id.namespace());
    compactor.compact(table, isSilver ? silver.relocation(id, table) : RowRelocation.NONE);
    table
        .expireSnapshots()
        .expireOlderThan(clock.instant().minus(snapshotMaxAge).toEpochMilli())
        .retainLast(MIN_SNAPSHOTS)
        .commit();
  }

  private long record(TableIdentifier id, Table table) {
    Snapshot snapshot = table.currentSnapshot();
    long data = total(snapshot, "total-data-files");
    long deletes = total(snapshot, "total-delete-files");
    metrics.tableFiles(id, data, deletes);
    return data + deletes;
  }

  private static long total(Snapshot snapshot, String property) {
    return snapshot == null ? 0 : Long.parseLong(snapshot.summary().getOrDefault(property, "0"));
  }
}
