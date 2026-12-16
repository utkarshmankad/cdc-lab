"""Shared helpers of the failure experiments (testing.md section 8): load, alerts, lag, recording."""
from datetime import datetime
import json
import re
import signal
import subprocess
import sys
import time
from urllib.parse import urlencode
from uuid import uuid4

import perf_metrics as metrics
import smoke

ALERTS = ("CdcConnectorDown", "CdcWalRetentionHigh", "CdcFreshnessP95Breach")
SLOT = "debezium_retail_slot"
SERVICES = smoke.CORE | {"traffic-generator"}
COMPOSE = ("compose", "--profile", "load")
# Row changes per 120 s of the generator's second phase: 60 events/s, the steady state rate.
LOAD_EVENTS = 120 * 60


def log(message):
    print(f"{time.strftime('%H:%M:%S', time.gmtime())}Z {message}", flush=True)


def wait_for(probe, timeout, label, interval=2, check=None):
    """Poll until probe returns a true value. A failed check aborts the wait at once."""
    deadline = time.monotonic() + timeout
    while True:
        if check:
            check()
        result = probe()
        if result:
            return result
        if time.monotonic() >= deadline:
            raise RuntimeError(f"timed out after {timeout} s: {label}")
        time.sleep(interval)


def epoch(stamp):
    # Python 3.10 parses neither "Z" nor the nanoseconds that Alertmanager and the API may send.
    match = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?Z", stamp)
    if not match:
        raise ValueError(f"unexpected timestamp {stamp}")
    whole = datetime.fromisoformat(match[1] + "+00:00").timestamp()
    return whole + float("0." + (match[2] or "0"))


# Control-plane API -----------------------------------------------------------------------------


def post(path, body, expected=200, method="POST", role="operator"):
    # Tokens live for 15 minutes, less than an experiment, so every call gets a fresh one.
    headers = {"Content-Type": "application/json", "Idempotency-Key": str(uuid4())}
    return smoke.request(smoke.API + path, smoke.bearer(role), json.dumps(body).encode(),
                         headers, expected, method)


def get(path):
    return smoke.request(smoke.API + path, smoke.bearer("reader"))


def source_id():
    """The registered retail source. Registers it on a fresh stack."""
    for source in get("/sources?limit=100")["items"]:
        if source["connectorName"] == "retail-pg-source" and source["status"] != "DELETED":
            return source["sourceId"]
    return smoke.register()


def connector_running(source):
    detail = get("/sources/" + source)
    tasks = [task["state"] for task in detail["connectCluster"]["tasks"]]
    return (detail["status"] == detail["connectCluster"]["connectorState"] == "RUNNING"
            and tasks == ["RUNNING"])


class Recording:
    """Records the run in the control plane, which also drives the Grafana annotations."""

    def __init__(self, kind, source):
        self.summary = {}
        run = post("/experiments", {"experimentType": kind, "sourceId": source}, 201)
        self.id, self.started = run["experimentId"], epoch(run["startedAt"])
        log(f"Recorded {kind} run {self.id}")

    def finish(self, status):
        summary = {name: round(float(value), 3) for name, value in self.summary.items()}
        post("/experiments/" + self.id, {"status": status, "summary": summary}, method="PATCH")
        log(f"{status}: {json.dumps(summary)}")


# Alerts ----------------------------------------------------------------------------------------


def firing(alerts):
    """Start time of each active mandatory alert, from the Alertmanager API response."""
    return {alert["labels"]["alertname"]: epoch(alert["startsAt"]) for alert in alerts
            if alert["status"]["state"] == "active" and alert["labels"]["alertname"] in ALERTS}


def alerts_now():
    return firing(smoke.request("http://127.0.0.1:9093/api/v2/alerts?active=true"))


def wait_firing(name, since, timeout, check=None):
    """Wait for an alert and return the seconds from the fault to its start time."""
    started = wait_for(lambda: alerts_now().get(name), timeout, f"{name} is not firing", check=check)
    if started < since:
        raise RuntimeError(f"{name} fired before the fault")
    log(f"{name} fired {started - since:.1f} s after the fault")
    return started - since


def recorded(events, since):
    """Mandatory alerts that the control plane saw both fire and resolve since the fault."""
    seen = {status: {event["alertName"] for event in events
                     if event["status"] == status and epoch(event["startsAt"]) >= since}
            for status in ("firing", "resolved")}
    return seen["firing"] & seen["resolved"] & set(ALERTS)


def alert_history():
    return [event for name in ALERTS for event in get(f"/alerts?alertName={name}&limit=100")["items"]]


def no_alert_since(since):
    """A fault that the cluster tolerates must not raise a mandatory alert."""
    raised = {event["alertName"] for event in alert_history() if epoch(event["startsAt"]) >= since}
    raised |= set(alerts_now())
    if raised:
        raise RuntimeError(f"mandatory alerts fired during the experiment: {sorted(raised)}")


# Metrics ---------------------------------------------------------------------------------------


def prometheus(query):
    data = smoke.request("http://127.0.0.1:9090/api/v1/query?" + urlencode({"query": query}))
    result, = data["data"]["result"]
    return float(result["value"][1])


def heartbeat_age():
    return prometheus("time() - max(last_over_time(cdc_sink_heartbeat_last_source_ts_seconds[1h]))")


def silver_outcome(outcome, table):
    """Current count of one LSN-guard outcome, read from the sink without waiting for a scrape."""
    text = smoke.docker("exec", "cdc-sink", "wget", "-qO-", "-T", "5", "http://127.0.0.1:8080/metrics")
    value, = [line.split()[-1] for line in text.splitlines()
              if line.startswith("cdc_sink_silver_apply_total{")
              and f'outcome="{outcome}"' in line and f'table="{table}"' in line]
    return int(float(value))


def retained_wal():
    return int(metrics.postgres("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint "
                                f"FROM pg_replication_slots WHERE slot_name='{SLOT}';"))


def parse_offsets(text):
    """Committed sink offset and log end offset of every captured partition."""
    found = {"kafka_consumergroup_current_offset": {}, "kafka_topic_partition_current_offset": {}}
    for line in text.splitlines():
        metric, _, labels = line.partition("{")
        if metric not in found:
            continue
        fields = dict(re.findall(r'(\w+)="([^"]*)"', labels))
        if fields["topic"] in metrics.TOPICS and fields.get("consumergroup", "cdc-sink") == "cdc-sink":
            # The exporter reports -1 for a partition without a commit.
            found[metric][fields["topic"], int(fields["partition"])] = max(0, int(line.split()[-1]))
    committed, end = found.values()
    expected = {(topic, partition) for topic in metrics.TOPICS for partition in range(3)}
    if set(committed) != expected or set(end) != expected:
        raise RuntimeError("incomplete sink partition offsets")
    return committed, end


def offsets():
    return parse_offsets(metrics.exporter())


def steady_lag():
    """Highest lag of 20 s under load: the level to which an experiment has to return."""
    samples = []
    for _ in range(10):
        samples.append(metrics.lag_now())
        time.sleep(2)
    return max(50, *samples)


def prime():
    """Write one change per retail table: Debezium creates a topic only with its first event."""
    metrics.postgres(smoke.fixture([uuid4() for _ in range(4)]))

    def complete():
        try:
            return offsets()
        except RuntimeError:
            return None

    wait_for(complete, 60, "the sink does not consume every captured topic")


# Load ------------------------------------------------------------------------------------------


class Load:
    """Continuous retail load of 60 events/s from the traffic-generator service.

    The generator gives up when one commit stalls for more than a second, because Phase 15 needs an
    exact rate. The WAL ballast can stall a slow disk for longer. The load then starts again, at most
    MAX_RESTARTS times, and the summary reports it. Any other exit fails the experiment.
    """

    MAX_RESTARTS = 3

    def __init__(self, summary):
        self.container = None
        self.summary = summary
        summary["load_restarts"] = 0

    @staticmethod
    def recreate():
        smoke.docker(*COMPOSE, "up", "-d", "--no-build", "--no-deps", "--force-recreate", "--wait",
                     "--timeout", "0", "traffic-generator", timeout=120)
        return smoke.docker(*COMPOSE, "ps", "-q", "traffic-generator")

    def start(self):
        container = self.recreate()
        # One invocation lasts 5 minutes; the feeder blocks on the pipe until the next can start.
        smoke.docker("exec", "-d", container, "sh", "-c",
                     f"while :; do echo {LOAD_EVENTS} > /tmp/flash-sale; sleep 1; done")
        self.container = container
        wait_for(lambda: "BASELINE" in smoke.docker("logs", container), 30, "the load did not start",
                 check=self.check)
        log("Load running")

    def check(self):
        if not self.container or smoke.docker("inspect", "--format", "{{.State.Status}}",
                                              self.container) == "running":
            return
        tail = self.output()
        if ("missed its pacing deadline" not in tail
                or self.summary["load_restarts"] >= self.MAX_RESTARTS):
            raise RuntimeError(f"the traffic generator exited:\n{tail}")
        self.summary["load_restarts"] += 1
        log("The source stalled for more than a second and ended the load; starting it again")
        self.start()

    def output(self):
        # The stack trace is on stderr, which smoke.docker does not capture.
        return subprocess.run(["docker", "logs", "--tail", "15", self.container], check=True, text=True,
                              timeout=10, stdout=subprocess.PIPE, stderr=subprocess.STDOUT).stdout

    def stop(self):
        """Stop writing. An idle generator stays, and no transaction is left in the source."""
        if not self.container:
            return
        self.container = None
        self.recreate()
        wait_for(lambda: metrics.postgres("SELECT count(*) FROM pg_stat_activity WHERE "
                                          "usename=current_user AND pid<>pg_backend_pid();") == "0",
                 30, "generator sessions are still open")
        log("Load stopped")


# Data checks -----------------------------------------------------------------------------------


def query(duckdb, sql):
    """Rows of a read-only lakehouse query, split into columns."""
    command, setup, env = duckdb
    output = smoke.docker(*command, env=env, data=setup + sql + ";\n").splitlines()
    return [line.split(",") for line in output if line != "true"]  # CREATE SECRET prints "true".


def bronze_table(topic):
    return f"lake.retail_bronze.{topic.rpartition('.')[2]}_raw"


def windows(start, end=None):
    """SQL condition per topic for the Kafka offsets of [start, end), or of everything since start."""
    ranges = {}
    for (topic, partition), first in start.items():
        until = f" AND kafka_offset<{end[topic, partition]}" if end else ""
        ranges.setdefault(topic, []).append(
            f"(kafka_partition={partition} AND kafka_offset>={first}{until})")
    return {topic: f"({' OR '.join(parts)})" for topic, parts in sorted(ranges.items())}


def bronze_query(start, end):
    return " UNION ALL ".join(
        f"SELECT '{topic}',kafka_partition,count(*),count(DISTINCT kafka_offset) "
        f"FROM {bronze_table(topic)} WHERE {window} GROUP BY kafka_partition"
        for topic, window in windows(start, end).items())


def replayed_query(start, end):
    """Change events that the connector produced to Kafka more than once."""
    return "SELECT sum(events) FROM (" + " UNION ALL ".join(
        "SELECT count(DISTINCT (kafka_partition,kafka_offset))"
        "-count(DISTINCT (record_key,source_op,source_lsn)) AS events "
        f"FROM {bronze_table(topic)} WHERE {window}"
        for topic, window in windows(start, end).items()) + ")"


def bronze_gaps(start, end, rows):
    """Offsets of [start, end) missing from Bronze, all offsets, and redelivered rows."""
    stored, copies = {}, 0
    for topic, partition, total, distinct in rows:
        stored[topic, int(partition)] = int(distinct)
        copies += int(total) - int(distinct)
    expected = {key: end[key] - first for key, first in start.items()}
    if any(count < 0 for count in expected.values()):
        raise RuntimeError("a topic end offset moved backwards")
    missing = sum(count - stored.get(key, 0) for key, count in expected.items())
    return missing, sum(expected.values()), copies


def no_offset_lost(duckdb, start, end):
    """Every Kafka offset produced since start is in Bronze."""
    def probe():
        result = bronze_gaps(start, end, query(duckdb, bronze_query(start, end)))
        return result if result[0] == 0 else None

    _, total, copies = wait_for(probe, 60, "Kafka offsets are missing from Bronze")
    log(f"Bronze holds all {total} Kafka offsets, {copies} redelivered")
    return total, copies


def monotonic(before, after):
    """Committed offsets may only move forward."""
    moved = [key for key, offset in before.items() if after[key] < offset]
    if moved:
        raise RuntimeError(f"committed offsets moved backwards: {sorted(moved)}")


# Lifecycle -------------------------------------------------------------------------------------


def start_service(name):
    """Start a stopped service and wait until it is healthy."""
    smoke.docker("compose", "up", "-d", "--no-build", "--no-deps", "--wait", name, timeout=180)


def prepare():
    """Check the steady state and return the source id and the DuckDB probe."""
    services = json.loads(smoke.docker("compose", "config", "--format", "json"))["services"]
    smoke.resources(SERVICES)
    duckdb = smoke.prepare_duckdb(services)
    source = source_id()
    wait_for(lambda: connector_running(source), 60, "the connector is not RUNNING")
    prime()
    # On a fresh stack the alerts fire until the first scrape after the registration. After an
    # earlier experiment they resolve once the slow events leave the 5 minute window.
    wait_for(lambda: not alerts_now(), 480, "mandatory alerts are active before the experiment", 5)
    wait_for(lambda: metrics.lag_now() < 50, 120, "the sink lags before the experiment")
    log("Steady state: connector RUNNING, no mandatory alert, lag below 50")
    return source, duckdb


def settle(duckdb, start, deleted, summary):
    """After the load has stopped: no backlog, no lost or duplicated change. Returns the end offsets."""
    wait_for(lambda: metrics.lag_now() < 50, 180, "the lag did not drain below 50")
    _, end = offsets()
    summary["kafka_records"], summary["redelivered_records"] = no_offset_lost(duckdb, start, end)
    summary["silver_live_rows"] = metrics.parity(duckdb, deleted)
    summary["lag_after"] = metrics.lag_now()  # Also requires an empty DLQ.
    smoke.resources(SERVICES)
    return end


def main(run):
    # Cancelling must still run the recovery in the finally blocks.
    signal.signal(signal.SIGTERM, lambda *_: sys.exit("experiment: terminated"))
    try:
        run()
    except (RuntimeError, ValueError, KeyError, OSError, subprocess.SubprocessError) as error:
        sys.exit(f"experiment: {error}")
