"""Experiment 3: a compatible column streams without downtime, an incompatible one never starts."""
from copy import deepcopy
import json
import os
import time
from urllib.error import HTTPError
from uuid import uuid4

import experiment as lab
import perf_metrics as metrics
import smoke

TABLE = "products"
COLUMN = "category"
SUBJECT = f"cdc.public.{TABLE}-value"
CHECK = f"/schemas/{SUBJECT}/compatibility-check"
OPTIONAL = {"type": ["null", "string"], "default": None}
ROWS = 20
# Load after the evolution: long enough for the sink to compact files with and without the column.
HOLD = 60
MODES = ("BACKWARD", "FORWARD", "FULL", "NONE",
         "BACKWARD_TRANSITIVE", "FORWARD_TRANSITIVE", "FULL_TRANSITIVE")
# The modes that must reject each candidate. The last one is compatible with the latest version,
# which has the column, but cannot read data of the version before it.
REJECTED_BY = {
    "optional column added": set(),
    "required column added": {"BACKWARD", "FULL", "BACKWARD_TRANSITIVE", "FULL_TRANSITIVE"},
    "required column removed": {"FORWARD", "FULL", "FORWARD_TRANSITIVE", "FULL_TRANSITIVE"},
    "default of the new column removed": {"BACKWARD_TRANSITIVE", "FULL_TRANSITIVE"},
}
# psql as the owner of the retail tables, only to undo an earlier evolution.
EVOLVER = ("exec", "-i", "postgres-source", "sh", "-ec",
           'export PGPASSWORD="$CDC_SCHEMA_EVOLVER_PASSWORD"; '
           'exec psql -XqAt -v ON_ERROR_STOP=1 -h 127.0.0.1 -U schema_evolver -d retail')


# Schemas ---------------------------------------------------------------------------------------


def row_fields(envelope):
    """Columns of the row image. The envelope declares it in "before" and reuses it in "after"."""
    before, = [field for field in envelope["fields"] if field["name"] == "before"]
    row, = [branch for branch in before["type"] if isinstance(branch, dict)]
    return row["fields"]


def edited(envelope, remove=None, add=None):
    """A copy of the envelope schema without one column, then with another one at the end."""
    copy = deepcopy(envelope)
    fields = row_fields(copy)
    if remove:
        fields.remove(next(field for field in fields if field["name"] == remove))
    if add:
        fields.append(add)
    return copy


def has_column(envelope):
    return COLUMN in {field["name"] for field in row_fields(envelope)}


def evolved(envelope):
    """What Debezium must register once the source has the new column."""
    return envelope if has_column(envelope) else edited(envelope, add={"name": COLUMN, **OPTIONAL})


def candidates(envelope):
    schemas = (edited(envelope, add={"name": "season", **OPTIONAL}),
               edited(envelope, add={"name": "season", "type": "string"}),
               edited(envelope, remove="sku"),
               edited(envelope, remove=COLUMN, add={"name": COLUMN, "type": OPTIONAL["type"]}))
    return dict(zip(REJECTED_BY, schemas, strict=True))


def registry(path):
    return json.loads(smoke.docker("exec", "schema-registry", "curl", "-fsS",
                                   f"http://localhost:8081/subjects/{SUBJECT}/versions{path}"))


def latest():
    return json.loads(registry("/latest")["schema"])


# Compatibility checks --------------------------------------------------------------------------


def set_mode(mode):
    lab.post(f"/schemas/{SUBJECT}/compatibility", {"compatibility": mode}, method="PUT",
             role="admin" if mode == "NONE" else "operator")


def accepted(schema):
    """The verdict of the API on a candidate. Only a 422 with the right error code is a rejection."""
    try:
        return lab.post(CHECK, {"schema": json.dumps(schema)})["compatible"] is True
    except HTTPError as error:
        code = json.load(error).get("errorCode")
        if (error.code, code) != (422, "SCHEMA_INCOMPATIBLE"):
            raise RuntimeError(f"compatibility check failed: HTTP {error.code} {code}") from error
        return False


def check_modes(schemas):
    """Check every candidate in every mode. Returns the number of accepted and rejected ones."""
    counts = {True: 0, False: 0}
    for mode in MODES:
        set_mode(mode)
        for name, schema in schemas.items():
            verdict = accepted(schema)
            if verdict == (mode in REJECTED_BY[name]):
                raise RuntimeError(f"{mode} {'accepted' if verdict else 'rejected'}: {name}")
            counts[verdict] += 1
        lab.log(f"{mode}: rejected {[name for name, by in REJECTED_BY.items() if mode in by]}")
    return counts[True], counts[False]


# Source and lakehouse --------------------------------------------------------------------------


def columns():
    return metrics.postgres("SELECT attname, format_type(atttypid, atttypmod), attnotnull "
                            f"FROM pg_attribute WHERE attrelid='public.{TABLE}'::regclass "
                            "AND attnum>0 AND NOT attisdropped ORDER BY attnum;").splitlines()


def undo():
    """Drop the column of an earlier run, so that every run evolves the source and the stream.

    The values become NULL first. Dropping a column emits no change events, so Silver would keep them.
    The column stays in Silver, which is only ever expanded."""
    if not any(column.startswith(COLUMN + "|") for column in columns()):
        return
    metrics.postgres(f"UPDATE {TABLE} SET {COLUMN}=NULL WHERE {COLUMN} IS NOT NULL;")
    lab.wait_for(lambda: metrics.lag_now() < 50, 60, "the sink lags after clearing the column")
    smoke.docker(*EVOLVER, data=f"ALTER TABLE {TABLE} DROP COLUMN {COLUMN};")
    lab.log("Dropped the column of an earlier run from the source")


def evolve(mode):
    """Run the CLI in a container of its own: the load generator fills its memory limit.

    Only this container gets the credentials. They are passed by name, so no argument shows them."""
    env = dict(os.environ, CDC_OPERATOR_CLIENT_SECRET="operator-secret",  # As in smoke.bearer.
               CDC_SCHEMA_EVOLVER_PASSWORD=smoke.docker("exec", "postgres-source", "printenv",
                                                        "CDC_SCHEMA_EVOLVER_PASSWORD"))
    output = smoke.docker(*lab.COMPOSE, "run", "--rm", "--no-deps", "-T",
                          "-e", "CDC_SCHEMA_EVOLVER_PASSWORD", "-e", "CDC_OPERATOR_CLIENT_SECRET",
                          "traffic-generator", "schema-evolve", env=env, timeout=120).splitlines()
    if (len(output) != 3 or output[0] not in ("LAKEHOUSE added", "LAKEHOUSE present")
            or output[1:] != ["COMPATIBLE " + mode, "SOURCE added"]):
        raise RuntimeError(f"unexpected result of schema-evolve: {output}")
    lab.log("; ".join(output))


def insert(keys, category=None):
    names, values = (f",{COLUMN}", f",'{category}'") if category else ("", "")
    rows = ",".join(f"('{key}','evolve-{key}','Evolution product',100{values})" for key in keys)
    metrics.postgres(f"INSERT INTO {TABLE}(product_id,sku,name,price_cents{names}) VALUES {rows};")


def silver_categories(duckdb):
    return {key: value for key, value in lab.query(
        duckdb, f"SELECT product_id,{COLUMN} FROM lake.retail_silver.{TABLE} "
                f"WHERE NOT is_deleted AND {COLUMN} IS NOT NULL")}


def source_categories():
    return dict(line.split("|") for line in metrics.postgres(
        f"SELECT product_id,{COLUMN} FROM {TABLE} WHERE {COLUMN} IS NOT NULL;").splitlines())


# Experiment ------------------------------------------------------------------------------------


def evolve_under_load(duckdb, mode, summary):
    """Evolve the live stream and wait until new values arrive in Silver. Returns the new schema."""
    before, versions = latest(), registry("")
    old = [str(uuid4()) for _ in range(2 * ROWS)]
    insert(old)
    started = time.monotonic()
    evolve(mode)
    summary["evolve_s"] = time.monotonic() - started
    new = [str(uuid4()) for _ in range(ROWS)]
    started = time.monotonic()
    insert(new, "new-row")
    # Half of the existing rows get a value, the others must keep reading as NULL.
    keys = ",".join(f"'{key}'" for key in old[:ROWS])
    metrics.postgres(f"UPDATE {TABLE} SET {COLUMN}='old-row' WHERE product_id IN ({keys});")
    expected = {**dict.fromkeys(new, "new-row"), **dict.fromkeys(old[:ROWS], "old-row")}
    lab.wait_for(lambda: silver_categories(duckdb) == expected, 30,
                 "the new column did not arrive in Silver", 0.5)
    summary["column_visible_s"] = time.monotonic() - started
    lab.log(f"New column in Silver after {summary['column_visible_s']:.1f} s")
    after = latest()
    if after != evolved(before):
        raise RuntimeError("Debezium registered another schema than the one that was checked")
    if len(registry("")) != len(versions) + (not has_column(before)):
        raise RuntimeError("unexpected number of registered schema versions")
    return after


def run():
    source, duckdb = lab.prepare()
    original = lab.get("/schemas/" + SUBJECT)["compatibilityLevel"]
    record = lab.Recording("schema_evolution", source)
    load = lab.Load(record.summary)
    status = "FAILED"
    try:
        undo()
        start, _ = lab.offsets()
        load.start()
        started, (_, produced) = time.monotonic(), lab.offsets()
        schema = evolve_under_load(duckdb, original, record.summary)
        load.check()
        source_columns, versions = columns(), registry("")
        accepted_count, rejected_count = check_modes(candidates(schema))
        record.summary.update(schemas_accepted=accepted_count, schemas_rejected=rejected_count,
                              schema_versions=len(versions))
        if columns() != source_columns or registry("") != versions:
            raise RuntimeError("a compatibility check changed the source or the registry")
        lab.log(f"Load continues for {HOLD} s")
        until = time.monotonic() + HOLD
        lab.wait_for(lambda: time.monotonic() >= until, HOLD + 5, "load", check=load.check)
        elapsed, (committed, _) = time.monotonic() - started, lab.offsets()
        orders = sum(committed[key] - produced[key] for key in produced if key[0] == "cdc.public.orders")
        record.summary["live_orders_per_s"] = orders / elapsed
        if orders < 5 * elapsed:
            raise RuntimeError(f"the stream was interrupted: {orders} orders in {elapsed:.0f} s")
        load.stop()
        lab.settle(duckdb, start, set(), record.summary)
        if silver_categories(duckdb) != source_categories():
            raise RuntimeError("the new column differs between the source and Silver")
        if not lab.connector_running(source):
            raise RuntimeError("the connector is not RUNNING")
        lab.no_alert_since(record.started)
        status = "COMPLETED"
    finally:
        try:
            set_mode(original)
        finally:
            try:
                load.stop()
            finally:
                record.finish(status)
    lab.log("Schema evolution experiment passed")
