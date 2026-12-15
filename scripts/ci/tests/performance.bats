#!/usr/bin/env bats
load test_helper

probe() {
  python3 -I -c '
import sys
sys.path.insert(0, sys.argv[1])
import perf_metrics as metrics
import flash_sale
def rejects(fn, *args):
    try:
        fn(*args)
    except (RuntimeError, ValueError):
        return
    raise AssertionError(fn.__name__)
exec(sys.argv[2])' "$CI_DIR/lib" "$1"
}

@test "p95 uses nearest rank and strict finite upper limits" {
  probe '
assert metrics.p95([999]+[249]*19) == 249
rejects(metrics.p95, [])
rejects(metrics.p95, [1,float("nan")])
for limit in (10,250):
    metrics.threshold(limit-0.1,limit,"sample")
    for value in (limit,limit+1,float("nan"),float("inf"),-1):
        rejects(metrics.threshold,value,limit,"sample")'
}

@test "consumer lag includes every partition and DLQ must exist and be empty" {
  probe '
lag = [f"""kafka_consumergroup_lag{{consumergroup="cdc-sink",topic="{t}",partition="{p}"}} {p-1}"""
       for t in metrics.TOPICS for p in range(3)]
dlq = [f"""kafka_topic_partition_current_offset{{topic="cdc.dlq",partition="{p}"}} 0""" for p in range(3)]
assert metrics.offsets("\n".join(lag+dlq)) == 5
rejects(metrics.offsets,"\n".join(lag[1:]+dlq))
rejects(metrics.offsets,"\n".join(lag+dlq[:-1]))
rejects(metrics.offsets,"\n".join(lag+dlq)[:-1]+"1")'
}

@test "parity rejects price drift, lost deletes, duplicates and stale keys at equal counts" {
  probe '
source={(t,"key"):"10" for t in metrics.TABLES}
deleted={("products","gone")}
rows=[f"{t},key,10,false,42" for t in metrics.TABLES]+["products,gone,,true,43"]
metrics.compare(source,deleted,rows)
for bad in (rows[:-1],rows+rows[:1],rows[1:]+["products,key,11,false,42"],
            rows[1:]+["products,other,10,false,42"],rows[1:]+["products,key,10,false,0"]):
    rejects(metrics.compare,source,deleted,bad)'
}

@test "phase markers enforce order, count, launch quantity and elapsed time" {
  probe '
log="BASELINE 0\nBURST 120000 7200\nCOOLDOWN 240000 100 500\nCOMPLETE 300000 1800"
assert flash_sale.markers(log,100)["COMPLETE"] == 300
for bad in (log.replace("500","499"),log.replace("7200","7199"),log.replace("300000","295000"),log.split("\n",1)[1]):
    rejects(flash_sale.markers,bad,100)'
}
