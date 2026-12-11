#!/usr/bin/env bash
# Phase 16 - aggregate phase results into the single required status check.
# Logic lives in lib/ci_gate.py (Python 3 standard library).
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec python3 -I "$here/lib/ci_gate.py" "$@"
