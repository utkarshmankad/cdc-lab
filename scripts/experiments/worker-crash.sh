#!/usr/bin/env bash
# Experiment 2: kill a Kafka Connect worker, then one ZooKeeper node and one broker, under load.
# Needs the running stack with the load profile (README section 5). Criteria: testing.md section 8.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
exec python3 -I -u -c '
import sys
sys.path[:0] = ["scripts/experiments/lib", "scripts/ci/lib"]
import experiment
import worker_crash
experiment.main(worker_crash.run)
'
