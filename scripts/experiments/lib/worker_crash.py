"""Experiment 2: losing one Connect worker, one ZooKeeper node or one broker loses no change."""
import subprocess
import time
from urllib.error import HTTPError

import experiment as lab
import perf_metrics as metrics
import smoke

TAKEOVER = 30
# A killed broker can rejoin only after its 18 s ZooKeeper session has expired.
HOLD = 45
# About 5 s of load: enough to show that new changes pass the whole pipeline.
FRESH_EVENTS = 300
RETAIL = {f"cdc.public.{table}" for table in metrics.TABLES}


# State of the cluster --------------------------------------------------------------------------


def owner(detail):
    """Connect worker that runs the task, or None while the connector or its task does not run."""
    cluster = detail["connectCluster"]
    tasks = cluster["tasks"]
    if cluster["connectorState"] != "RUNNING" or [task["state"] for task in tasks] != ["RUNNING"]:
        return None
    return tasks[0]["workerId"].partition(":")[0]


def current_owner(source):
    try:
        return owner(lab.get("/sources/" + source))
    except HTTPError as error:
        if error.code in (502, 503):  # No worker can answer during a rebalance.
            return None
        raise


def mode(node):
    """Role of a ZooKeeper node, or None while it has no quorum."""
    try:
        reply = smoke.docker("exec", node, "bash", "-c",
                             "exec 3<>/dev/tcp/127.0.0.1/2181; printf srvr >&3; timeout 5 cat <&3")
    except subprocess.CalledProcessError:
        return None
    return next((line.split()[1] for line in reply.splitlines() if line.startswith("Mode:")), None)


def quorum(nodes):
    """The leader, if the given nodes are one leader and otherwise followers."""
    modes = {node: mode(node) for node in nodes}
    if sorted(map(str, modes.values())) != ["follower"] * (len(modes) - 1) + ["leader"]:
        return None
    return next(node for node, role in modes.items() if role == "leader")


def controller():
    """The broker that is the active controller."""
    data = smoke.request("http://127.0.0.1:9090/api/v1/query?"
                         "query=kafka_controller_kafkacontroller_activecontrollercount==1")
    result, = data["data"]["result"]
    return result["metric"]["instance"]


def replication(text):
    """Broker count, the leaders in use and the smallest ISR, over every partition of the cluster."""
    brokers, leaders, isr = 0, set(), []
    for line in text.splitlines():
        metric, value = line.partition("{")[0].partition(" ")[0], line.rpartition(" ")[2]
        if metric == "kafka_brokers":
            brokers = int(value)
        elif metric == "kafka_topic_partition_leader":
            leaders.add(int(value))
        elif metric == "kafka_topic_partition_in_sync_replica":
            isr.append(int(value))
    return brokers, leaders, min(isr, default=0)


def exporter():
    """Kafka metrics, or an empty text while the exporter cannot answer."""
    try:
        return metrics.exporter()
    except subprocess.SubprocessError:
        return ""


# Checks ----------------------------------------------------------------------------------------


def retail_total(offsets):
    return sum(value for (topic, _), value in offsets.items() if topic in RETAIL)


def progress():
    """Retail changes committed by the sink and produced to Kafka, or None while incomplete."""
    try:
        committed, end = lab.parse_offsets(exporter())
    except RuntimeError:
        return None
    return retail_total(committed), retail_total(end)


def flowing(load, label):
    """Changes produced from now on reach the lakehouse."""
    _, produced = lab.wait_for(progress, 30, "the Kafka offsets are not available", check=load.check)
    lab.wait_for(lambda: (progress() or (0,))[0] >= produced + FRESH_EVENTS, 90,
                 f"no new changes reach the lakehouse {label}", check=load.check)


def fault(victim, load, steady, tolerated, restored):
    """Kill one container under load. Returns the seconds until the cluster had taken over."""
    smoke.docker("kill", victim)
    killed = time.monotonic()
    lab.log(f"{victim} killed")
    try:
        lab.wait_for(tolerated, TAKEOVER, f"the cluster did not take over from {victim}", 1, load.check)
        takeover = time.monotonic() - killed
        metrics.threshold(takeover, TAKEOVER, f"takeover from {victim} (s)")
        flowing(load, f"without {victim}")
        lab.log(f"New changes reach the lakehouse without {victim}")
        while time.monotonic() - killed < HOLD:
            load.check()
            time.sleep(2)
        if not tolerated():
            raise RuntimeError(f"the cluster did not stay available without {victim}")
    finally:
        lab.start_service(victim)
    lab.wait_for(restored, 120, f"the cluster is not complete after the return of {victim}",
                 check=load.check)
    lab.wait_for(lambda: metrics.lag_now() <= steady, 120, f"the lag did not return to {steady}",
                 check=load.check)
    lab.log(f"{victim} is back, lag at most {steady}")
    return takeover


# Faults ----------------------------------------------------------------------------------------


def crash_worker(victim, source, load, steady):
    return fault(victim, load, steady,
                 tolerated=lambda: current_owner(source) not in (None, victim),
                 restored=lambda: current_owner(source))


def crash_workers(source, load, steady, summary):
    """Kill connect-1, and also the worker that runs the task if that is another one."""
    first = current_owner(source)
    takeover = crash_worker("connect-1", source, load, steady)
    if first != "connect-1":
        lab.log(f"The task ran on {first}, so that worker is killed as well")
        takeover = crash_worker(lab.wait_for(lambda: current_owner(source), 30, "no task owner"),
                                source, load, steady)
    summary["task_takeover_s"] = takeover


def crash_zookeeper(load, steady, summary):
    nodes = {f"zookeeper-{n}" for n in (1, 2, 3)}
    leader = lab.wait_for(lambda: quorum(nodes), 30, "ZooKeeper has no complete quorum")
    summary["zookeeper_election_s"] = fault(
        leader, load, steady, tolerated=lambda: quorum(nodes - {leader}),
        restored=lambda: quorum(nodes))


def crash_broker(load, steady, summary):
    broker = controller()
    number = int(broker.rpartition("-")[2])

    def tolerated():
        brokers, leaders, isr = replication(exporter())
        return brokers == 2 and number not in leaders and isr == 2

    summary["broker_failover_s"] = fault(
        broker, load, steady, tolerated,
        restored=lambda: replication(exporter())[0::2] == (3, 3))


def run():
    source, duckdb = lab.prepare()
    record = lab.Recording("worker_crash", source)
    load = lab.Load(record.summary)
    status = "FAILED"
    try:
        start, _ = lab.offsets()
        skipped = sum(lab.silver_outcome("skipped_duplicate_lsn", table) for table in metrics.TABLES)
        load.start()
        time.sleep(15)
        steady = lab.steady_lag()
        crash_workers(source, load, steady, record.summary)
        crash_zookeeper(load, steady, record.summary)
        crash_broker(load, steady, record.summary)
        # These rows pass the recovered cluster last.
        deleted = metrics.delete_probes()
        load.stop()
        end = lab.settle(duckdb, start, deleted, record.summary)
        (replayed,), = lab.query(duckdb, lab.replayed_query(start, end))
        record.summary["replayed_events"] = int(replayed)
        record.summary["skipped_duplicate_lsn"] = sum(
            lab.silver_outcome("skipped_duplicate_lsn", table) for table in metrics.TABLES) - skipped
        lab.wait_for(lambda: lab.heartbeat_age() < 60, 60, "the freshness did not recover")
        lab.no_alert_since(record.started)
        status = "COMPLETED"
    finally:
        try:
            load.stop()
        finally:
            record.finish(status)
    lab.log("Worker crash experiment passed")
