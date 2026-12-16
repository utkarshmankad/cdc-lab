#!/usr/bin/env bash
# Experiment 3: add products.category under load, and check candidate schemas in all 7 modes.
# Needs the running stack with the load profile (README section 5). Criteria: testing.md section 8.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
exec python3 -I -u -c '
import sys
sys.path[:0] = ["scripts/experiments/lib", "scripts/ci/lib"]
import experiment
import schema_evolution
experiment.main(schema_evolution.run)
'
