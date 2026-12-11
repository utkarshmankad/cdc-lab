#!/usr/bin/env bash
# Phase 3 - enforce workflow integrity rules (ci-cd-rules.md section 5).
# Logic lives in lib/workflow_guard.py (Python 3 standard library + PyYAML).
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec python3 -I "$here/lib/workflow_guard.py" "$@"
