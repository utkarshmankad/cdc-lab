#!/usr/bin/env bash
# Phase 3 - memory budget and HA topology guard for docker-compose.yml (all profiles), alone and with
# the TLS overlay docker-compose.tls.yml.
# Logic lives in lib/compose_budget.py. Before M02 there is no compose file: nothing to check.
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
root="${1:-.}"
if [[ ! -f "$root/docker-compose.yml" ]]; then
  echo "compose-budget: no docker-compose.yml (no-compose-stack); nothing to check."
  exit 0
fi
# Render with the committed synthetic template, not a developer's local .env: required
# variables (${VAR:?...}) then always resolve, and the result does not depend on local secrets.
env_args=()
if [[ -f "$root/.env.example" ]]; then
  env_args=(--env-file "$root/.env.example")
fi
check() { # COMPOSE-FILE...
  echo "compose-budget: $*"
  docker compose --project-directory "$root" "${env_args[@]}" "${@/#/--file=$root/}" --profile '*' config --format json \
    | REPO_ROOT="$root" python3 -I "$here/lib/compose_budget.py"
}
check docker-compose.yml
if [[ -f "$root/docker-compose.tls.yml" ]]; then
  check docker-compose.yml docker-compose.tls.yml
fi
