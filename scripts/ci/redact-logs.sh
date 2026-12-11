#!/usr/bin/env bash
# Redact secrets from CI logs/reports before artifact upload.
# Logic lives in lib/redact_logs.py (Python 3 standard library).
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
exec python3 -I "$here/lib/redact_logs.py" "$@"
