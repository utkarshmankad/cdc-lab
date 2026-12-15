#!/usr/bin/env bash
# Experiment 1: pause the connector until all three mandatory alerts fire, then recover.
# Needs the running stack with the load profile (README section 5). Criteria: testing.md section 8.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
exec python3 -I -u -c '
import sys
sys.path[:0] = ["scripts/experiments/lib", "scripts/ci/lib"]
import experiment
import connector_outage
experiment.main(connector_outage.run)
'
