"""Experiment 4: snapshot reads never overwrite newer live changes of the same rows."""
import subprocess
import threading
import time

import experiment as lab
import perf_metrics as metrics

TABLE = "products"
TOPIC = "cdc.public." + TABLE
# Debezium reads 1,024 rows per chunk, so the snapshot takes about ten chunks.
SEEDED = 10_000
HOT = 100
DOOMED = 20
PER_TICK = 10
# Changed rows that were also read. Debezium drops a read if the row changes within its chunk window.
MIN_OVERLAP = 20
LIVE = {"c", "u", "d"}


class Session:
    """An interactive psql session, so that a transaction can stay open."""

    def __init__(self):
        self.process = subprocess.Popen(["docker", *metrics.PSQL], text=True, stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE)

    def run(self, sql):
        self.process.stdin.write(sql + "\n\\echo done\n")
        self.process.stdin.flush()
        if self.process.stdout.readline() != "done\n":
            raise RuntimeError("a source session failed")

    def close(self):
        """End the session. psql exits at the end of its input and rolls back an open transaction."""
        self.process.stdin.close()
        self.process.wait(timeout=15)


class HotRows(threading.Thread):
    """Changes the same rows again and again, and deletes some rows, while the snapshot reads them."""

    def __init__(self, hot, doomed):
        super().__init__(daemon=True)
        self.hot, self.doomed = hot, list(doomed)
        self.deleting = threading.Event()
        self.stopping = threading.Event()
        self.error = None

    def run(self):
        session = Session()
        try:
            tick = 0
            while not self.stopping.wait(0.1):
                first = tick * PER_TICK % len(self.hot)
                session.run(f"UPDATE {TABLE} SET price_cents=price_cents+1, updated_at=now() "
                            f"WHERE product_id IN ({literals(self.hot[first:first + PER_TICK])});")
                if self.deleting.is_set() and self.doomed:
                    session.run(f"DELETE FROM {TABLE} WHERE product_id='{self.doomed.pop()}';")
                tick += 1
        except (RuntimeError, OSError) as error:
            self.error = error
        finally:
            session.close()

    def check(self):
        if self.error:
            raise RuntimeError(f"the concurrent changes stopped: {self.error}")

    def finish(self):
        self.stopping.set()
        self.join(30)
        self.check()
        if self.is_alive() or self.doomed:
            raise RuntimeError("the concurrent changes did not finish")


def literals(keys):
    return ",".join(f"'{key}'" for key in keys)


def seed():
    """Insert rows spread over the whole key range, in random order."""
    return metrics.postgres(f"""
INSERT INTO {TABLE}(product_id,sku,name,price_cents,stock_qty)
SELECT key, 'snap-' || key, 'Snapshot product', 10000, 100
FROM (SELECT gen_random_uuid() AS key FROM generate_series(1, {SEEDED})) AS keys
RETURNING product_id;""").splitlines()


def seeded(start):
    """The seeded rows are in Kafka and the sink has caught up."""
    _, end = lab.offsets()
    produced = sum(end[key] - start[key] for key in end if key[0] == TOPIC)
    return produced >= SEEDED and metrics.lag_now() < 500


# Evidence --------------------------------------------------------------------------------------


def silver_positions(rows):
    return {key: int(position) for kind, key, position in rows if kind == "silver"}


def never_decreases(before, after):
    """No Silver row disappears or moves back in commit order."""
    lost = before.keys() - after.keys()
    back = [key for key, position in before.items() if after.get(key, position) < position]
    if lost or back:
        raise RuntimeError(f"{len(lost)} Silver rows lost, {len(back)} moved back in commit order")


def overlap(events):
    """Keys that the snapshot read and that also changed live."""
    reads = {key for key, op, _, _ in events if op == "r"}
    return reads & {key for key, op, _, _ in events if op in LIVE}


def committed_after_read(events, key, operation):
    """The change was written before the snapshot read of its row and streamed after it (D16).

    Its LSN is lower than that of the read, so a comparison of LSNs alone would lose it."""
    reads = [(int(offset), int(lsn)) for k, op, lsn, offset in events if k == key and op == "r"]
    changes = [(int(offset), int(lsn)) for k, op, lsn, offset in events
               if k == key and op == operation]
    if not reads or len(changes) != 1:
        raise RuntimeError(f"expected snapshot reads and one '{operation}' of the held row, "
                           f"found {len(reads)} and {len(changes)}")
    (changed_at, lsn), (read_at, read_lsn) = changes[0], max(reads)
    if not (read_at < changed_at and lsn < read_lsn):
        raise RuntimeError("the held transaction was not streamed after the snapshot read")


def snapshot(source, duckdb, rows, summary, check):
    """Snapshot the table through the API until Bronze holds a read of every expected row."""
    expected, held = rows
    _, start = lab.offsets()
    window = lab.windows({key: value for key, value in start.items() if key[0] == TOPIC})[TOPIC]
    response = lab.post(f"/sources/{source}/snapshots", {"dataCollections": ["public." + TABLE]}, 202)
    started = time.monotonic()
    lab.log(f"Snapshot {response['snapshotId']} requested")
    sql = (f"SELECT DISTINCT 'read',record_key,0 FROM {lab.bronze_table(TOPIC)} "
           f"WHERE {window} AND source_op='r' UNION ALL "
           f"SELECT 'silver',product_id,source_commit_lsn FROM lake.retail_silver.{TABLE}")
    positions, samples = {}, 0

    def complete():
        nonlocal positions, samples
        result = lab.query(duckdb, sql)
        latest = silver_positions(result)
        never_decreases(positions, latest)
        positions, samples = latest, samples + 1
        return expected | held <= {key for kind, key, _ in result if kind == "read"}

    # The table grows with every run: three rounds on a GitHub runner took up to 133 s.
    lab.wait_for(complete, 300, "the snapshot did not read every row", 0, check)
    summary["snapshot_s"] = time.monotonic() - started
    _, end = lab.offsets()
    orders = sum(end[key] - start[key] for key in end if key[0] == "cdc.public.orders")
    summary["live_orders_during_snapshot"] = orders
    if orders < 5 * summary["snapshot_s"]:
        raise RuntimeError(f"the snapshot blocked the stream: only {orders} live orders arrived")
    lab.log(f"Every row read within {summary['snapshot_s']:.1f} s, {orders} live orders meanwhile")
    return window, positions, samples


def verify(duckdb, window, positions, samples, held, summary):
    """After the load has stopped and Silver equals the source: prove that the rows overlapped."""
    final = silver_positions(lab.query(
        duckdb, f"SELECT 'silver',product_id,source_commit_lsn FROM lake.retail_silver.{TABLE}"))
    never_decreases(positions, final)
    events = lab.query(duckdb, "SELECT record_key,source_op,source_lsn,kafka_offset "
                               f"FROM {lab.bronze_table(TOPIC)} WHERE {window}")
    updated, deleted = held
    committed_after_read(events, updated, "u")
    committed_after_read(events, deleted, "d")
    both = overlap(events)
    if len(both) < MIN_OVERLAP:
        raise RuntimeError(f"only {len(both)} rows were read and changed during the snapshot")
    summary.update(snapshot_reads=sum(op == "r" for _, op, _, _ in events),
                   overlapping_rows=len(both), silver_samples=samples + 1)
    lab.log(f"{len(both)} rows were both read and changed, {samples + 1} Silver samples in order")


def run():
    source, duckdb = lab.prepare()
    record = lab.Recording("incremental_snapshot", source)
    load = lab.Load(record.summary)
    writer = held_open = None
    status = "FAILED"
    try:
        start, _ = lab.offsets()
        keys = seed()
        hot, doomed, held = keys[:HOT], keys[HOT:HOT + DOOMED], keys[HOT + DOOMED:][:2]
        quiet = set(keys[HOT + DOOMED + 2:])
        load.start()
        lab.wait_for(lambda: seeded(start), 120, "the seeded rows did not arrive", check=load.check)
        skipped = lab.silver_outcome("skipped_snapshot_behind_live", TABLE)
        # This transaction writes before the snapshot reads its rows and commits after that.
        held_open = Session()
        held_open.run(f"BEGIN; UPDATE {TABLE} SET price_cents=1 WHERE product_id='{held[0]}'; "
                      f"DELETE FROM {TABLE} WHERE product_id='{held[1]}';")
        writer = HotRows(hot, doomed)
        writer.start()
        time.sleep(2)
        writer.deleting.set()

        def check():
            load.check()
            writer.check()

        window, positions, samples = snapshot(source, duckdb, (quiet, set(held)), record.summary, check)
        held_open.run("COMMIT;")
        held_open.close()
        writer.finish()
        load.stop()
        deleted = {(TABLE, key) for key in (*doomed, held[1])}
        lab.settle(duckdb, start, deleted, record.summary)
        verify(duckdb, window, positions, samples, held, record.summary)
        record.summary["skipped_snapshot_behind_live"] = (
            lab.silver_outcome("skipped_snapshot_behind_live", TABLE) - skipped)
        status = "COMPLETED"
    finally:
        try:
            if writer:
                writer.stopping.set()
                writer.join(30)
            if held_open:
                held_open.close()
        finally:
            try:
                load.stop()
            finally:
                record.finish(status)
    lab.log("Incremental snapshot experiment passed")
