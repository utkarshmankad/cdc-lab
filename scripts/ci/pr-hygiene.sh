#!/usr/bin/env bash
# Phase 2 - PR title, branch name, Verification section and plan.md checks.
# Logic lives in lib/pr_hygiene.py (Python 3 standard library).
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec python3 -I "$here/lib/pr_hygiene.py" "$@"
