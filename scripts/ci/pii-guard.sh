#!/usr/bin/env bash
# Phase 3 - scan tracked files for e-mail, phone and payment-card PII.
# Logic lives in lib/pii_guard.py (Python 3 standard library).
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec python3 -I "$here/lib/pii_guard.py" "$@"
