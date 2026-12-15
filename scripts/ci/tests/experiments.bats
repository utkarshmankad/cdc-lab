#!/usr/bin/env bats
# Pure logic of the failure experiments (plan.md M13). The scripts themselves need the live stack.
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
assert lab.bronze_gaps(start, end, ["true", "cdc.public.orders,0,7,5"]) == (0, 5, 2)
assert lab.bronze_gaps(start, end, ["cdc.public.orders,0,7,4"])[0] == 1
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
