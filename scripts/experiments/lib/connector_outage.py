"""Experiment 1: a paused connector raises all three mandatory alerts and loses no data."""
import subprocess
import time

import experiment as lab
import perf_metrics as metrics

MIN_PAUSE = 180
DRAINED_WAL = 256 * 1024 ** 2


def change_state(source, action, reason):
    """Pause or resume through the API. Returns the time of the change on the stack's clock."""
    return lab.epoch(lab.post(f"/sources/{source}/{action}", {"reason": reason})["updatedAt"])


def outage(source, load, summary):
    """Pause the connector until every mandatory alert fires. Returns the pause time and probes."""
    before = lab.retained_wal()
    paused = change_state(source, "pause", "Controlled connector outage experiment #1")
    lab.log("Connector paused")
    # These inserts and deletes exist only in the retained WAL until the connector resumes.
    deleted = metrics.delete_probes()
    down = lab.wait_firing("CdcConnectorDown", paused, 150, load.check)
    metrics.threshold(down, 120, "CdcConnectorDown delay (s)")
    retail = lab.retained_wal()
    if retail <= before:
        raise RuntimeError(f"retained WAL did not grow during the outage: {before} to {retail}")
    lab.log(f"Retained WAL grew from {before} to {retail} bytes under retail load")
    subprocess.run(["scripts/experiments/wal-ballast.sh"], check=True, timeout=300)
    summary.update(connector_down_alert_s=down, retained_wal_before_bytes=before,
                   retained_wal_peak_bytes=lab.retained_wal())
    summary["wal_retention_alert_s"] = lab.wait_firing("CdcWalRetentionHigh", paused, 150, load.check)
    # Heartbeat age passes 300 s, then "for: 1m" and one scrape, evaluation and notification.
    summary["freshness_alert_s"] = lab.wait_firing("CdcFreshnessP95Breach", paused, 450, load.check)
    summary["heartbeat_age_peak_s"] = lab.heartbeat_age()
    if set(lab.alerts_now()) != set(lab.ALERTS):
        raise RuntimeError(f"expected all mandatory alerts at once, found {sorted(lab.alerts_now())}")
    return paused, deleted


def recover(source, load, paused, summary):
    resumed = change_state(source, "resume", "Recovering connector after outage experiment")
    if resumed - paused < MIN_PAUSE:
        raise RuntimeError(f"the pause lasted only {resumed - paused:.0f} s")
    summary["pause_s"] = resumed - paused
    started = time.monotonic()
    lab.log(f"Connector resumed after {resumed - paused:.0f} s")
    lab.wait_for(lambda: lab.connector_running(source), 60, "the connector did not resume")
    lab.wait_for(lambda: lab.retained_wal() < DRAINED_WAL, 300, "the slot did not drain",
                 check=load.check)
    summary["slot_drain_s"] = time.monotonic() - started
    lab.log(f"Slot drained to {lab.retained_wal()} bytes in {summary['slot_drain_s']:.0f} s")
    return started


def resolve(paused, resumed, summary):
    # The p95 looks back 5 minutes, so the late events keep the freshness alert active that long.
    lab.wait_for(lambda: not lab.alerts_now(), 600, "mandatory alerts did not resolve", 5)
    summary["alerts_resolved_s"] = time.monotonic() - resumed
    lab.log(f"All alerts resolved {summary['alerts_resolved_s']:.0f} s after the resume")
    lab.wait_for(lambda: lab.recorded(lab.alert_history(), paused) == set(lab.ALERTS), 60,
                 "the control plane did not record every alert as fired and resolved")


def run():
    source, duckdb = lab.prepare()
    record = lab.Recording("connector_outage", source)
    load = lab.Load(record.summary)
    status = "FAILED"
    try:
        start, _ = lab.offsets()
        load.start()
        time.sleep(30)  # Changes flow end to end before the fault.
        try:
            paused, deleted = outage(source, load, record.summary)
        except BaseException:
            change_state(source, "resume", "Aborted connector outage experiment")
            raise
        resumed = recover(source, load, paused, record.summary)
        load.stop()
        lab.settle(duckdb, start, deleted, record.summary)
        resolve(paused, resumed, record.summary)
        status = "COMPLETED"
    finally:
        try:
            load.stop()
        finally:
            record.finish(status)
    lab.log("Connector outage experiment passed")
