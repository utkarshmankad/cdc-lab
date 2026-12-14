#!/usr/bin/env bats
load test_helper

probe() {
  python3 -I -c '
import sys
sys.path.insert(0, sys.argv[1])
from smoke import *
states = dict.fromkeys(CORE, ("running", "healthy", False, 0))
usage = dict.fromkeys(CORE, "0B / 1GiB")
targets = [{"health": "up", "labels": {"job": job, "instance": str(i)}}
           for i, job in enumerate(JOBS.elements())]
exec(sys.argv[2])' "$CI_DIR/lib" "$1"
}

@test "stats reads only usage in Docker binary units and includes exactly 8192 MiB" {
  probe '
assert memory_mib("1.5GiB / 4GiB") == 1536
assert memory_mib("1024KiB") == memory_mib("1048576B") == 1
assert len(CORE) == 22
usage["kafka-2"] = "8GiB"
check_resources(states, usage)'
}

@test "over budget, missing samples and malformed memory readings fail closed" {
  probe '
for reading in ("8.001GiB", "n/a", "-1MiB", "12MB", None):
    if reading is None:
        del usage["grafana"]
    else:
        usage["grafana"] = reading
    try:
        check_resources(states, usage)
    except (ValueError, RuntimeError):
        continue
    raise AssertionError(reading)'
}

@test "OOM, restarts, missing replicas and unhealthy services fail the run" {
  probe '
for state in (("running","healthy",True,0), ("running","healthy",False,1),
              ("running","unhealthy",False,0), None):
    if state is None:
        del states["connect-3"]
    else:
        states["connect-3"] = state
    try:
        check_resources(states, usage)
    except RuntimeError:
        continue
    raise AssertionError(state)'
}

@test "Prometheus needs all 19 unique targets UP, including both MinIO jobs" {
  probe '
assert len(targets) == 19 and targets_up(targets)
assert not targets_up([]) and not targets_up(targets[1:])
assert not targets_up(targets[1:]+[targets[1]])
targets[-1]["health"] = "down"
assert not targets_up(targets)'
}

@test "DuckDB rejects corrupt release archives before extraction" {
  run probe 'verify_archive(Path(__import__("smoke").__file__), "0"*64)'
  [ "$status" -ne 0 ]
  [[ "$output" == *"failed SHA-256"* ]]
}

@test "each fresh fixture key is checked in Bronze and Silver including order links" {
  probe '
ids = [uuid4() for _ in range(4)]
sql = assertions(ids)
for key in ids:
    assert str(key) in fixture(ids) and sql.count(str(key)) >= 2
assert sql.count("lake.retail_bronze.") == sql.count("lake.retail_silver.") == 4
assert sql.count("NOT is_deleted") == sql.count("HAVING count(*)=1") == 4'
}

@test "DuckDB setup output cannot stand in for a missing Iceberg table" {
  probe '
rows = ["true"] + [layer+"."+table for layer in ("bronze", "silver")
                   for table in ("products", "orders", "order_items", "price_changes")]
assert complete(rows) and complete(rows[1:])
assert not complete(rows[:-1]) and not complete(rows[:-1]+[rows[1]])'
}
