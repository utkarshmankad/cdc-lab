#!/usr/bin/env bash
# Experiment 5: stop cdc-sink for 60 s under load, then recover.
# Needs the running stack with the load profile (README section 5). Criteria: testing.md section 8.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
exec python3 -I -u -c '
import sys
sys.path[:0] = ["scripts/experiments/lib", "scripts/ci/lib"]
import experiment
import sink_outage
experiment.main(sink_outage.run)
'
