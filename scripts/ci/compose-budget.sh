#!/usr/bin/env bash
# Phase 3 - memory budget and HA topology guard for docker-compose.yml (all profiles).
# Logic lives in lib/compose_budget.py. Before M02 there is no compose file: nothing to check.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="${1:-.}"
if [[ ! -f "$root/docker-compose.yml" ]]; then
  echo "compose-budget: no docker-compose.yml (no-compose-stack); nothing to check."
  exit 0
fi
docker compose --project-directory "$root" --profile '*' config --format json \
  | REPO_ROOT="$root" python3 -I "$here/lib/compose_budget.py"
