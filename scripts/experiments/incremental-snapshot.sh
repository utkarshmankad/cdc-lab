#!/usr/bin/env bash
# Experiment 4: snapshot products through the API while overlapping rows change.
# Needs the running stack with the load profile (README section 5). Criteria: testing.md section 8.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
exec python3 -I -u -c '
import sys
sys.path[:0] = ["scripts/experiments/lib", "scripts/ci/lib"]
import experiment
import incremental_snapshot
experiment.main(incremental_snapshot.run)
'
