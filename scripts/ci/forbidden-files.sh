#!/usr/bin/env bash
# Phase 3 - reject tracked files that must never be committed (AGENTS.md sections 4.1 and 5.4).
set -euo pipefail
pattern='(^|/)\.env(\.[^/]+)?$|\.pem$|\.key$|\.p12$|\.jks$|(^|/)target/|(^|/)\.idea/|\.log$|(^|/)\.DS_Store$'
violations="$(git ls-files | grep -E "$pattern" | grep -vE '(^|/)\.env\.example$' || true)"
if [[ -n "$violations" ]]; then
  echo "Forbidden files are tracked:"
  while IFS= read -r file; do echo "  - $file"; done <<<"$violations"
  exit 1
fi
echo "Forbidden-files check passed."
