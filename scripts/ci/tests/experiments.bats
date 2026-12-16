#!/usr/bin/env bats
# Pure logic of the failure experiments (plan.md M13 to M15). The scripts themselves need the live stack.
load test_helper

probe() {
  python3 -I -c '
import sys
sys.path[:0] = [sys.argv[1] + "/scripts/experiments/lib", sys.argv[1] + "/scripts/ci/lib"]
import experiment as lab
import perf_metrics as metrics
def rejects(fn, *args, **kwargs):
    try:
        fn(*args, **kwargs)
    except (RuntimeError, ValueError):
        return
    raise AssertionError(fn)
exec(sys.argv[2])' "$REPO_ROOT" "$1"
}

@test "timestamps of the API and Alertmanager parse with any precision" {
  probe '
assert lab.epoch("2026-12-15T00:00:10Z") - lab.epoch("2026-12-15T00:00:00Z") == 10
assert abs(lab.epoch("2026-12-15T00:00:00.123456789Z") - lab.epoch("2026-12-15T00:00:00Z") - 0.123457) < 1e-5
for bad in ("2026-12-15T00:00:00+05:30", "2026-12-15", ""):
    rejects(lab.epoch, bad)'
}

@test "only active mandatory alerts count as firing" {
  probe '
def alert(name, state="active"):
    return {"labels": {"alertname": name}, "startsAt": "2026-12-15T00:00:00Z", "status": {"state": state}}
found = lab.firing([alert("CdcConnectorDown"), alert("CdcSinkRestarting"),
                    alert("CdcWalRetentionHigh", "suppressed")])
assert set(found) == {"CdcConnectorDown"}'
}

@test "the alert history needs firing and resolved events of this outage" {
  probe '
def event(name, status, stamp="2026-12-15T01:00:00Z"):
    return {"alertName": name, "status": status, "startsAt": stamp}
since = lab.epoch("2026-12-15T00:30:00Z")
both = [event(name, status) for name in lab.ALERTS for status in ("firing", "resolved")]
assert lab.recorded(both, since) == set(lab.ALERTS)
assert lab.recorded(both[:-1], since) == set(lab.ALERTS[:-1])
old = [event(name, status, "2026-12-15T00:00:00Z") for name in lab.ALERTS for status in ("firing", "resolved")]
assert lab.recorded(old, since) == set()'
}

@test "waiting stops on success, on timeout and on a failed check" {
  probe '
answers = iter([0, None, 7])
assert lab.wait_for(lambda: next(answers), 5, "sample", interval=0) == 7
rejects(lab.wait_for, lambda: False, 0, "sample", interval=0)
def broken():
    raise RuntimeError("load stopped")
rejects(lab.wait_for, lambda: True, 5, "sample", check=broken)'
}

@test "offsets need every partition and treat a missing commit as zero" {
  probe '
def sample(skip=None):
    lines = []
    for topic in metrics.TOPICS:
        for partition in range(3):
            if (partition, topic) == skip:
                continue
            labels = f"""partition="{partition}",topic="{topic}" """.strip()
            lines.append(f"""kafka_consumergroup_current_offset{{consumergroup="cdc-sink",{labels}}} {partition - 1}""")
            lines.append(f"""kafka_consumergroup_current_offset{{consumergroup="other",{labels}}} 99""")
            lines.append(f"""kafka_topic_partition_current_offset{{{labels}}} {partition + 5}""")
    return "\n".join(lines)
committed, end = lab.parse_offsets(sample())
assert committed["cdc.public.orders", 0] == 0 and committed["cdc.public.orders", 2] == 1
assert end["cdc.public.orders", 2] == 7
rejects(lab.parse_offsets, sample((1, "cdc.public.orders")))'
}

@test "Bronze must hold every offset of the window, and copies are counted" {
  probe '
start = {("cdc.public.orders", 0): 10, ("cdc.public.orders", 1): 0}
end = {("cdc.public.orders", 0): 15, ("cdc.public.orders", 1): 0}
assert lab.bronze_gaps(start, end, [["cdc.public.orders", "0", "7", "5"]]) == (0, 5, 2)
assert lab.bronze_gaps(start, end, [["cdc.public.orders", "0", "7", "4"]])[0] == 1
assert lab.bronze_gaps(start, end, [])[0] == 5
rejects(lab.bronze_gaps, end, start, [])
query = lab.bronze_query(start, end)
assert "retail_bronze.orders_raw" in query and "kafka_offset>=10 AND kafka_offset<15" in query'
}

@test "a committed offset that moves backwards fails the sink outage" {
  probe '
before = {("cdc.public.orders", 0): 10, ("cdc.public.orders", 1): 3}
lab.monotonic(before, dict(before))
lab.monotonic(before, {key: value + 1 for key, value in before.items()})
rejects(lab.monotonic, before, {**before, ("cdc.public.orders", 1): 2})'
}

@test "the load restarts only after a pacing abort and a bounded number of times" {
  probe '
class Fake(lab.Load):
    text = "Workload missed its pacing deadline"
    def start(self):
        self.container = "next"
    def output(self):
        return self.text
state = "running"
lab.smoke.docker = lambda *args, **kwargs: state
summary = {}
load = Fake(summary)
load.check()  # Not started yet.
load.start()
load.check()
assert summary == {"load_restarts": 0}
state = "exited"
for _ in range(3):
    load.check()
assert summary == {"load_restarts": 3}
rejects(load.check)
summary["load_restarts"] = 0
load.text = "Retail workload transaction failed"
rejects(load.check)'
}

@test "a tolerated fault must not raise a mandatory alert" {
  probe '
events, active = [], {}
lab.alert_history = lambda: events
lab.alerts_now = lambda: active
def event(stamp):
    return {"alertName": "CdcConnectorDown", "status": "resolved", "startsAt": stamp}
since = lab.epoch("2026-12-15T01:00:00Z")
events.append(event("2026-12-15T00:59:59Z"))
lab.no_alert_since(since)
active["CdcFreshnessP95Breach"] = since
rejects(lab.no_alert_since, since)
active.clear()
events.append(event("2026-12-15T01:00:00Z"))
rejects(lab.no_alert_since, since)'
}

@test "an open Kafka window has no upper bound" {
  probe '
start = {("cdc.public.orders", 1): 7, ("cdc.public.orders", 0): 3}
assert lab.windows(start) == {"cdc.public.orders":
    "((kafka_partition=1 AND kafka_offset>=7) OR (kafka_partition=0 AND kafka_offset>=3))"}'
}

@test "the sink counter is read for one outcome and one table" {
  probe '
def line(outcome, table, value):
    return f"""cdc_sink_silver_apply_total{{outcome="{outcome}",table="{table}"}} {value}"""
sample = [line("upserted", "orders", "9.0"), line("skipped_duplicate_lsn", "orders", "1.2E3"),
          line("skipped_duplicate_lsn", "order_items", "5.0")]
lab.smoke.docker = lambda *args, **kwargs: "\n".join(sample)
assert lab.silver_outcome("skipped_duplicate_lsn", "orders") == 1200
rejects(lab.silver_outcome, "skipped_duplicate_lsn", "products")'
}

@test "a task has an owner only while the connector and its one task run" {
  probe '
import worker_crash as crash
def detail(connector="RUNNING", tasks=(("RUNNING", "connect-2:8083"),)):
    return {"connectCluster": {"connectorState": connector,
                               "tasks": [{"state": state, "workerId": worker} for state, worker in tasks]}}
assert crash.owner(detail()) == "connect-2"
assert crash.owner(detail(connector="UNASSIGNED")) is None
assert crash.owner(detail(tasks=(("UNASSIGNED", "connect-1:8083"),))) is None
assert crash.owner(detail(tasks=())) is None'
}

@test "only lost workers excuse a missing task owner" {
  probe '
import worker_crash as crash
from urllib.error import HTTPError
def answer(code):
    def fail(path):
        raise HTTPError(path, code, "", {}, None)
    return fail
for code in (502, 503):
    lab.get = answer(code)
    assert crash.current_owner("source") is None
lab.get = answer(401)
try:
    crash.current_owner("source")
except HTTPError:
    pass
else:
    raise AssertionError("401 was hidden")'
}

@test "a ZooKeeper quorum is one leader and otherwise followers" {
  probe '
import worker_crash as crash
modes = {"a": "follower", "b": "leader", "c": "follower"}
crash.mode = modes.get
assert crash.quorum({"a", "b", "c"}) == "b"
assert crash.quorum({"a", "b"}) == "b"
assert crash.quorum({"a", "c"}) is None
modes["c"] = None
assert crash.quorum({"a", "b", "c"}) is None
modes["c"] = "leader"
assert crash.quorum({"a", "b", "c"}) is None'
}

@test "the replication state covers every partition" {
  probe '
import worker_crash as crash
text = """# TYPE kafka_brokers gauge
kafka_brokers 2
kafka_topic_partition_leader{partition="0",topic="a"} 2
kafka_topic_partition_leader{partition="0",topic="b"} 3
kafka_topic_partition_leader_is_preferred{partition="0",topic="b"} 1
kafka_topic_partition_in_sync_replica{partition="0",topic="a"} 3
kafka_topic_partition_in_sync_replica{partition="0",topic="b"} 2"""
assert crash.replication(text) == (2, {2, 3}, 2)
assert crash.replication("") == (0, set(), 0)'
}

@test "a killed node is started again when the cluster does not take over" {
  probe '
import worker_crash as crash
calls = []
lab.smoke.docker = lambda *args, **kwargs: calls.append(args)
lab.start_service = lambda name: calls.append(("start", name))
crash.TAKEOVER = 0
class Load:
    def check(self):
        pass
rejects(crash.fault, "kafka-1", Load(), 50, lambda: False, lambda: True)
assert calls == [("kill", "kafka-1"), ("start", "kafka-1")]'
}

@test "Silver rows may neither disappear nor move back in commit order" {
  probe '
import incremental_snapshot as snap
snap.never_decreases({}, {"a": 5})
snap.never_decreases({"a": 5}, {"a": 5, "b": 1})
rejects(snap.never_decreases, {"a": 5}, {"a": 4})
rejects(snap.never_decreases, {"a": 5}, {"b": 9})
assert snap.silver_positions([["read", "a", "0"], ["silver", "a", "7"]]) == {"a": 7}'
}

@test "the snapshot overlap needs a read and a live change of one row" {
  probe '
import incremental_snapshot as snap
events = [["a", "r", "10", "1"], ["a", "u", "9", "2"], ["b", "r", "10", "3"], ["c", "u", "8", "4"],
          ["d", "d", "8", "5"], ["d", "r", "7", "6"]]
assert snap.overlap(events) == {"a", "d"}'
}

@test "the held transaction has a lower LSN and a later offset than the read" {
  probe '
import incremental_snapshot as snap
read, change = ["a", "r", "10", "1"], ["a", "u", "9", "2"]
snap.committed_after_read([read, change, ["b", "u", "1", "9"]], "a", "u")
rejects(snap.committed_after_read, [change], "a", "u")
rejects(snap.committed_after_read, [read], "a", "u")
rejects(snap.committed_after_read, [read, change], "a", "d")
rejects(snap.committed_after_read, [read, ["a", "u", "11", "2"]], "a", "u")
rejects(snap.committed_after_read, [read, ["a", "u", "9", "0"]], "a", "u")'
}

@test "concurrent changes report a failed source session" {
  probe '
import incremental_snapshot as snap
class Broken:
    def run(self, sql):
        raise RuntimeError("a source session failed")
    def close(self):
        pass
snap.Session = Broken
writer = snap.HotRows(["a"], [])
writer.start()
writer.join(5)
rejects(writer.check)
rejects(writer.finish)'
}

envelope='
import json
import schema_evolution as evolution
def envelope(*extra):
    row = [{"name": "product_id", "type": "string"}, {"name": "sku", "type": "string"}, *extra]
    return {"type": "record", "name": "Envelope", "namespace": "cdc.public.products", "fields": [
        {"name": "before", "type": ["null", {"type": "record", "name": "Value", "fields": row}], "default": None},
        {"name": "after", "type": ["null", "Value"], "default": None}]}
def names(schema):
    return [field["name"] for field in evolution.row_fields(schema)]
v1 = envelope()
v2 = evolution.evolved(v1)
'

@test "the evolved schema adds one optional column and leaves the original alone" {
  probe "$envelope"'
assert names(v1) == ["product_id", "sku"] and names(v2) == ["product_id", "sku", "category"]
assert evolution.row_fields(v2)[-1] == {"name": "category", "type": ["null", "string"], "default": None}
assert evolution.evolved(v2) == v2
rejects(evolution.row_fields, {"fields": []})'
}

@test "every candidate differs from the latest schema in exactly one way" {
  probe "$envelope"'
found = evolution.candidates(v2)
assert list(found) == list(evolution.REJECTED_BY)
optional, required, removed, default = found.values()
assert names(optional) == names(required) == names(v2) + ["season"]
assert "default" in evolution.row_fields(optional)[-1] and "default" not in evolution.row_fields(required)[-1]
assert names(removed) == ["product_id", "category"]
assert names(default) == names(v2) and "default" not in evolution.row_fields(default)[-1]
assert names(v2) == ["product_id", "sku", "category"]
assert all(modes <= set(evolution.MODES) - {"NONE"} for modes in evolution.REJECTED_BY.values())'
}

@test "the mode check needs the expected verdict of every candidate in all 7 modes" {
  probe "$envelope"'
state = {}
evolution.set_mode = lambda mode: state.update(mode=mode)
evolution.accepted = lambda name: state["mode"] not in evolution.REJECTED_BY[name]
schemas = {name: name for name in evolution.REJECTED_BY}
assert evolution.check_modes(schemas) == (18, 10)
evolution.accepted = lambda name: True
rejects(evolution.check_modes, schemas)
evolution.accepted = lambda name: False
rejects(evolution.check_modes, schemas)'
}

@test "only 422 SCHEMA_INCOMPATIBLE counts as a rejected schema" {
  probe "$envelope"'
import io
from urllib.error import HTTPError
def answer(code, error):
    def post(*args, **kwargs):
        raise HTTPError("http://api", code, "", {}, io.BytesIO(json.dumps({"errorCode": error}).encode()))
    lab.post = post
answer(422, "SCHEMA_INCOMPATIBLE")
assert evolution.accepted(v1) is False
for code, error in ((422, "UNSUPPORTED_COLLECTION"), (400, "VALIDATION_ERROR"), (503, "SCHEMA_REGISTRY_UNREACHABLE")):
    answer(code, error)
    rejects(evolution.accepted, v1)
lab.post = lambda *args, **kwargs: {"compatible": True}
assert evolution.accepted(v1) is True'
}

@test "the experiment accepts only a run of the CLI that altered the source" {
  probe '
import schema_evolution as evolution
def cli(text):
    lab.smoke.docker = lambda *args, **kwargs: text
cli("LAKEHOUSE present\nCOMPATIBLE FULL\nSOURCE added")
evolution.evolve("FULL")
rejects(evolution.evolve, "BACKWARD")
cli("LAKEHOUSE added\nCOMPATIBLE FULL\nSOURCE present")
rejects(evolution.evolve, "FULL")
cli("LAKEHOUSE added")
rejects(evolution.evolve, "FULL")'
}

@test "the credentials of schema-evolve reach only its own container" {
  probe '
import schema_evolution as evolution
calls = []
def docker(*args, env=None, **kwargs):
    calls.append((args, env))
    return "owner-pw" if "printenv" in args else "LAKEHOUSE added\nCOMPATIBLE FULL\nSOURCE added"
lab.smoke.docker = docker
evolution.evolve("FULL")
args, env = calls[-1]
assert env["CDC_SCHEMA_EVOLVER_PASSWORD"] == "owner-pw" and "owner-pw" not in " ".join(args)'
  run sed -n '/^  traffic-generator:/,/^  # On demand/p' "$REPO_ROOT/docker-compose.yml"
  [[ "$output" == *CDC_TRAFFIC_GEN_PASSWORD* ]]
  [[ "$output" != *SCHEMA_EVOLVER* ]]
}

@test "the generator image starts the load or the schema evolution, and nothing else" {
  mkdir -p "$BATS_TEST_TMPDIR/bin"
  printf '#!/bin/sh\necho "java $*"\n' >"$BATS_TEST_TMPDIR/bin/java"
  chmod +x "$BATS_TEST_TMPDIR/bin/java"
  entrypoint="$REPO_ROOT/modules/traffic-generator/entrypoint.sh"
  JAVA_OPTS="-Xms48m -Xmx80m" PATH="$BATS_TEST_TMPDIR/bin:$PATH" run "$entrypoint" schema-evolve
  [ "$status" -eq 0 ]
  [ "$output" = "java -Xms48m -Xmx80m -cp generator.jar:lib/* com.cdclab.traffic.SchemaEvolve" ]
  run "$entrypoint" drop-table
  [ "$status" -eq 2 ]
}

# docker stub: answers the retained bytes of the slot and adds 100 bytes per batch.
ballast() { # retained bytes (empty: no slot), target
  mkdir -p "$BATS_TEST_TMPDIR/bin"
  cat >"$BATS_TEST_TMPDIR/bin/docker" <<'STUB'
#!/usr/bin/env bash
query="$(cat)"
case "$query" in
  *pg_wal_lsn_diff*) cat "$STUB_DIR/wal" ;;
  *"INSERT INTO wal_ballast"*) echo "$(($(cat "$STUB_DIR/wal") + 100))" >"$STUB_DIR/wal" ;;
  *) exit 9 ;;
esac
STUB
  printf '#!/bin/sh\n' >"$BATS_TEST_TMPDIR/bin/sleep"
  chmod +x "$BATS_TEST_TMPDIR/bin/docker" "$BATS_TEST_TMPDIR/bin/sleep"
  echo "$1" >"$BATS_TEST_TMPDIR/wal"
  STUB_DIR="$BATS_TEST_TMPDIR" PATH="$BATS_TEST_TMPDIR/bin:$PATH" \
    "$REPO_ROOT/scripts/experiments/wal-ballast.sh" "$2"
}

@test "wal-ballast writes until the slot retains more than the target" {
  run ballast 50 300
  [ "$status" -eq 0 ]
  [[ "$output" == *"350 bytes retained after 3 batches"* ]]
}

@test "wal-ballast refuses a missing slot and an invalid target" {
  run ballast "" 300
  [ "$status" -eq 1 ]
  [[ "$output" == *"does not exist"* ]]
  run ballast 50 1GiB
  [ "$status" -eq 2 ]
}

@test "wal-ballast gives up after a bounded number of batches" {
  run ballast 0 999999999
  [ "$status" -eq 1 ]
  [[ "$output" == *"target was not reached"* ]]
}
