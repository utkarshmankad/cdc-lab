"""Measure a five-minute workload on an isolated Phase 15 Compose stack."""
from concurrent.futures import ThreadPoolExecutor
import json
import threading
import time

import perf_metrics as metrics
import smoke


def service_id():
    cid = smoke.docker("compose", "--profile", "load", "ps", "-q", "traffic-generator")
    if not cid:
        raise RuntimeError("start the load profile first")
    return cid


def poll_status(stop, url, reader):
    samples = []
    while not stop.is_set():
        start = time.monotonic()
        detail = smoke.request(url, reader)
        samples.append((time.monotonic() - start) * 1000)
        if detail["status"] != "RUNNING":
            raise RuntimeError("connector lost RUNNING state")
        stop.wait(1)
    return samples


def watch_resources(stop):
    while not stop.is_set():
        smoke.resources(smoke.CORE | {"traffic-generator"})
        stop.wait(10)


def markers(text, burst_events):
    expected = {"BASELINE": [], "BURST": [7200], "COOLDOWN": [burst_events, 500],
                "COMPLETE": [1800]}
    times = {}
    for line in text.splitlines():
        name, stamp, *counts = line.split()
        if name != list(expected)[len(times)] or list(map(int, counts)) != expected[name]:
            raise RuntimeError("unexpected phase or committed event count")
        times[name] = int(stamp) / 1000
    for first, second, seconds in (("BASELINE", "BURST", 120), ("BURST", "COOLDOWN", 120),
                                    ("COOLDOWN", "COMPLETE", 60)):
        if second in times and abs(times[second] - times[first] - seconds) > 1:
            raise RuntimeError(f"invalid {first} pacing")
    return times


def monitor(cid, burst_events, workers):
    # Limit logs to this invocation. Use the generator clock for the cooldown boundary.
    since = smoke.docker("exec", cid, "date", "+%s")
    smoke.docker("exec", cid, "sh", "-ec", 'echo "$1" > /tmp/flash-sale',
                 "trigger", str(burst_events), timeout=10)
    deadline = time.monotonic() + 330
    previous = {}
    drained = False
    while time.monotonic() < deadline:
        for worker in workers:
            if worker.done():
                worker.result()
                raise RuntimeError("monitor stopped before completion")
        if smoke.docker("inspect", "--format", "{{.State.Status}}", cid) != "running":
            raise RuntimeError("generator exited")
        phases = markers(smoke.docker("logs", "--since", since, cid), burst_events)
        for name in phases.keys() - previous.keys():
            print(f"{name} at {phases[name]}", flush=True)
        if "BURST" in phases and "BURST" not in previous:
            metrics.baseline_freshness(phases["BURST"])
        if "COOLDOWN" in phases and not drained:
            lag = metrics.lag_now()
            elapsed = time.time() - phases["COOLDOWN"]
            if lag < 50 and 0 <= elapsed <= 60:
                print(f"Cooldown lag {lag} after {elapsed:.2f}s", flush=True)
                drained = True
            elif elapsed > 60:
                raise RuntimeError("lag did not drain below 50 within 60 seconds")
        if "COMPLETE" in phases:
            if not drained:
                raise RuntimeError("no successful cooldown measurement")
            return
        previous = phases
        time.sleep(1)
    raise RuntimeError("generator timed out")


def run():
    # The 500 launch inserts are additional to the 300/s stream (testing.md §7.1).
    burst_events = 120 * 300
    cid = service_id()
    services = json.loads(smoke.docker("compose", "config", "--format", "json"))["services"]
    duckdb = smoke.prepare_duckdb(services)
    source_id = smoke.register()
    reader = smoke.bearer("reader")
    deleted = metrics.delete_probes()
    stop = threading.Event()
    with ThreadPoolExecutor(max_workers=3) as pool:
        status = [pool.submit(poll_status, stop, smoke.API + "/sources/" + source_id, reader)
                  for _ in range(2)]
        resources = pool.submit(watch_resources, stop)
        try:
            monitor(cid, burst_events, [*status, resources])
        finally:
            stop.set()
        resources.result()
        samples = [worker.result() for worker in status]
    if any(len(batch) < 120 for batch in samples):
        raise RuntimeError("insufficient concurrent status samples")
    metrics.threshold(metrics.p95(samples[0] + samples[1]), 250, "API p95 (ms)")
    metrics.parity(duckdb, deleted)
    metrics.lag_now()  # Also requires zero end offsets on all three DLQ partitions.
    smoke.resources(smoke.CORE | {"traffic-generator"})
    print("Phase 15 passed", flush=True)
