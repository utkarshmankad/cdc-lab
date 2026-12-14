#!/usr/bin/env bash
# Phase 14 uses the images supplied by Phase 12. Locally build them first (README).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
unset STACK_HEALTH_REPORT STACK_HEALTH_SAVE
docker compose up --no-build -d --wait --wait-timeout 300
scripts/ci/stack-health.sh
exec python3 -I scripts/ci/lib/smoke.py
