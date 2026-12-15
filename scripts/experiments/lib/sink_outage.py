"""Experiment 5: a stopped sink resumes from its committed offsets and catches up idempotently."""
import time

import experiment as lab
import perf_metrics as metrics
import smoke

OUTAGE = 60
# At least half of the 60 events/s has to arrive while the sink is away.
MIN_BACKLOG = OUTAGE * 30


def stopped_offsets():
    """Committed offsets, once two samples agree that the last commit is visible."""
    previous = None
    for _ in range(10):
        committed, _ = lab.offsets()
        if committed == previous:
            return committed
        previous = committed
        time.sleep(2)
    raise RuntimeError("the stopped sink still commits offsets")


def outage(load, summary):
    """Stop the sink and hold. Returns its committed offsets and the deletion probes."""
    smoke.docker("compose", "stop", "cdc-sink", timeout=90)
    stopped = time.monotonic()
    committed = stopped_offsets()
    before = metrics.lag_now()
    lab.log(f"cdc-sink stopped, lag {before}")
    deleted = metrics.delete_probes()
    while time.monotonic() - stopped < OUTAGE:
        load.check()
        time.sleep(5)
    after = metrics.lag_now()
    if after - before < MIN_BACKLOG:
        raise RuntimeError(f"lag grew only from {before} to {after}")
    if lab.offsets()[0] != committed:
        raise RuntimeError("offsets changed while the sink was stopped")
    lab.log(f"Lag grew from {before} to {after}")
    summary.update(lag_at_stop=before, lag_peak=after, outage_s=time.monotonic() - stopped)
    return committed, deleted


def start_sink():
    smoke.docker("compose", "up", "-d", "--no-build", "--no-deps", "--wait", "cdc-sink", timeout=120)


def recover(load, committed, steady, summary):
    started = time.monotonic()
    start_sink()
    lab.log(f"cdc-sink healthy after {time.monotonic() - started:.1f} s")

    def caught_up():
        lab.monotonic(committed, lab.offsets()[0])
        return metrics.lag_now() <= steady

    # The load continues: the sink has to be faster than the stream, not just outlive it.
    lab.wait_for(caught_up, 180, f"the lag did not return to {steady}", check=load.check)
    summary["catch_up_s"] = time.monotonic() - started
    lab.log(f"Caught up under load {summary['catch_up_s']:.0f} s after the restart")


def run():
    source, duckdb = lab.prepare()
    record = lab.Recording("sink_outage", source)
    load = lab.Load(record.summary)
    status = "FAILED"
    try:
        start, _ = lab.offsets()
        load.start()
        time.sleep(15)
        samples = []
        for _ in range(10):
            samples.append(metrics.lag_now())
            time.sleep(2)
        steady = max(50, *samples)
        try:
            committed, deleted = outage(load, record.summary)
        except BaseException:
            start_sink()
            raise
        recover(load, committed, steady, record.summary)
        load.stop()
        lab.settle(duckdb, start, deleted, record.summary)
        status = "COMPLETED"
    finally:
        try:
            load.stop()
        finally:
            record.finish(status)
    lab.log("Sink outage experiment passed")
