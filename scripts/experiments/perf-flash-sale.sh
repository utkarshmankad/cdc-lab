#!/usr/bin/env bash
# Phase 15 uses the same isolated stack as CI, with the load profile already running.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
exec python3 -I -u -c '
import sys
sys.path.insert(0, "scripts/ci/lib")
from flash_sale import run
run()
'
