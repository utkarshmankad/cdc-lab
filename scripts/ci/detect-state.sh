#!/usr/bin/env bash
# Phase 1 - detect project state and phase applicability.
# Logic lives in lib/detect_state.py (Python 3 standard library).
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec python3 -I "$here/lib/detect_state.py" "$@"
