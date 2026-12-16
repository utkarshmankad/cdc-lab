"""Phase 15 assertions. Only synthetic keys and numeric fields cross the database boundary."""
import math
import re
import time
from urllib.parse import urlencode
from uuid import uuid4

import smoke

# Key and compared values of each table. The expressions mean the same in PostgreSQL and DuckDB.
TABLES = {
    "products": ("product_id", "price_cents||':'||stock_qty"),
    "orders": ("order_id", "total_cents||':'||status"),
    "order_items": ("order_item_id", "unit_price_cents||':'||quantity"),
    "price_changes": ("price_change_id", "old_price_cents||':'||new_price_cents"),
}
TOPICS = {f"cdc.public.{table}" for table in (*TABLES, "cdc_heartbeat")}
# psql as the load role. The password is expanded inside the container.
PSQL = ("exec", "-i", "postgres-source", "sh", "-ec",
        'export PGPASSWORD="$CDC_TRAFFIC_GEN_PASSWORD"; '
        'exec psql -XqAt -v ON_ERROR_STOP=1 -h 127.0.0.1 -U traffic_gen_user -d retail')


def threshold(value, limit, label):
    if not math.isfinite(value) or not 0 <= value < limit:
        raise RuntimeError(f"{label} {value} must be in [0, {limit})")
    print(f"{label}: {value:.3f}", flush=True)


def p95(samples):
    if not samples or any(not math.isfinite(x) or x < 0 for x in samples):
        raise RuntimeError("missing or invalid API samples")
    return sorted(samples)[math.ceil(len(samples) * 0.95) - 1]


def baseline_freshness(end):
    query = ('histogram_quantile(0.95, sum by (le) (rate('
             'cdc_end_to_end_freshness_seconds_bucket{table!="cdc_heartbeat"}[120s])))')
    params = urlencode({"query": query, "time": end})
    data = smoke.request("http://127.0.0.1:9090/api/v1/query?" + params)
    result, = data["data"]["result"]
    threshold(float(result["value"][1]), 10, "baseline p95 freshness (s)")


def offsets(text):
    # Read directly during cooldown, avoiding stale pre-burst Prometheus samples.
    lag, dlq = {}, {}
    for line in text.splitlines():
        metric, _, labels = line.partition("{")
        if metric not in ("kafka_consumergroup_lag", "kafka_topic_partition_current_offset"):
            continue
        fields = dict(re.findall(r'(\w+)="([^"]*)"', labels))
        topic = fields["topic"]
        partition = int(fields["partition"])
        value = int(line.split()[-1])
        if metric == "kafka_consumergroup_lag":
            if fields["consumergroup"] == "cdc-sink" and topic in TOPICS:
                lag[topic, partition] = max(0, value)
        elif topic == "cdc.dlq":
            dlq[partition] = value
    if dlq != {0: 0, 1: 0, 2: 0}:
        raise RuntimeError("nonempty or missing DLQ partitions")
    if set(lag) != {(topic, p) for topic in TOPICS for p in range(3)}:
        raise RuntimeError("incomplete sink partition metrics")
    return sum(lag.values())


def exporter():
    return smoke.docker("exec", "kafka-exporter", "wget", "-qO-",
                        "http://127.0.0.1:9308/metrics", timeout=8)


def lag_now():
    return offsets(exporter())


def postgres(sql):
    return smoke.docker(*PSQL, data=sql)


def delete_probes():
    # Exercise all three mutable tables without touching any pre-existing rows.
    product, order, item = (uuid4() for _ in range(3))
    postgres(f"""
BEGIN;
INSERT INTO products(product_id,sku,name,price_cents)
VALUES ('{product}','probe-{product}','Deletion probe',100);
INSERT INTO orders(order_id,customer_ref,status,total_cents)
VALUES ('{order}','probe','CREATED',100);
INSERT INTO order_items(order_item_id,order_id,product_id,quantity,unit_price_cents)
VALUES ('{item}','{order}','{product}',1,100);
COMMIT;
BEGIN;
DELETE FROM order_items WHERE order_item_id='{item}';
DELETE FROM orders WHERE order_id='{order}';
DELETE FROM products WHERE product_id='{product}';
COMMIT;
""")
    return {("products", str(product)), ("orders", str(order)), ("order_items", str(item))}


def source_rows():
    sql = " UNION ALL ".join(
        f"SELECT '{table}',{key},{values} FROM {table}" for table, (key, values) in TABLES.items())
    raw = postgres(sql + ";")
    return {(table, key): value for table, key, value in
            (line.split("|") for line in raw.splitlines())}


def compare(source, deleted, rows):
    live, retained = {}, set()
    for line in rows:
        if line == "true":  # DuckDB CREATE SECRET status
            continue
        table, key, values, flag, lsn = line.split(",")
        pk = table, key
        if pk in live or pk in retained or int(lsn) <= 0:
            raise RuntimeError(f"duplicate Silver key or invalid LSN in {table}")
        if flag == "true":
            retained.add(pk)
        elif flag == "false":
            live[pk] = values
        else:
            raise RuntimeError("missing Silver deletion flag")
    if not deleted.issubset(retained):
        raise RuntimeError("missing Silver soft deletes")
    if live != source or {table for table, _ in live} != set(TABLES):
        raise RuntimeError(f"key or value mismatch: source={len(source)} Silver={len(live)}")
    print(f"DuckDB parity: {len(live)} live rows, {len(deleted)} verified deletions", flush=True)


def parity(duckdb, deleted):
    command, setup, env = duckdb
    sql = " UNION ALL ".join(
        f"SELECT '{table}',{key},{values},is_deleted,source_lsn FROM lake.retail_silver.{table}"
        for table, (key, values) in TABLES.items())
    source = source_rows()
    deadline = time.monotonic() + 60
    while True:
        rows = smoke.docker(*command, env=env, data=setup + sql + ";\n").splitlines()
        try:
            compare(source, deleted, rows)
            return len(source)
        except RuntimeError:
            # A final source transaction may still be in a Silver commit.
            if time.monotonic() >= deadline:
                raise
            time.sleep(2)
