#!/usr/bin/env bash
# Smoke test of the TLS stack (plan.md M16.3, testing.md section 6.1).
#
# Creates new certificates, runs the Phase 14 smoke test on docker-compose.tls.yml, and then checks
# that unencrypted, unauthenticated and unauthorized access is refused. Start without a running
# stack: the default stack's volumes hold a connector that does not use TLS. Locally build the
# images first (README).
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
export COMPOSE_FILE=docker-compose.yml:docker-compose.tls.yml

if [[ -n "$(docker compose ps --all --quiet)" ]]; then
  echo "smoke-tls: a stack exists already; remove it first (docker compose --profile '*' down -v)" >&2
  exit 1
fi
scripts/dev/gen-local-pki.sh
scripts/ci/smoke.sh

setting() { docker compose config --format json | python3 -I -c '
import json, sys
print(json.load(sys.stdin)["services"][sys.argv[1]]["environment"][sys.argv[2]])' "$@"; }
SINK_PASSWORD="$(setting cdc-sink KAFKA_SASL_PASSWORD)"
CONTROL_PLANE_PASSWORD="$(setting control-plane-api KAFKA_SASL_PASSWORD)"
export SINK_PASSWORD CONTROL_PLANE_PASSWORD
docker run --rm --network cdc-net --memory 384m -e SINK_PASSWORD -e CONTROL_PLANE_PASSWORD \
  -e KAFKA_HEAP_OPTS="-Xms32m -Xmx128m" \
  -e KAFKA_JVM_PERFORMANCE_OPTS="-XX:MaxMetaspaceSize=96m -XX:+ExitOnOutOfMemoryError -XX:+UseSerialGC" \
  -v "$PWD/.pki/lab-admin:/pki/admin:ro" -v "$PWD/.pki/cdc-sink:/pki/service:ro" \
  -v "$PWD/scripts/ci/lib/tls_probe.sh:/opt/cdc-lab/tls_probe.sh:ro" \
  --entrypoint bash "$(docker inspect --format '{{.Config.Image}}' kafka-1)" /opt/cdc-lab/tls_probe.sh

echo "--- PostgreSQL"
for server in postgres-source postgres-control-plane; do
  # No TLS on the network: the server has no rule that would accept the connection.
  if answer="$(docker exec -e PGCONNECT_TIMEOUT=5 "$server" \
      psql -w "host=$server user=postgres dbname=postgres sslmode=disable" -c 'SELECT 1' 2>&1)" \
      || [[ "$answer" != *"no encryption"* ]]; then
    echo "FAIL  $server refuses a connection without TLS"
    exit 1
  fi
  echo "PASS  $server refuses a connection without TLS"
  # Every service that is connected right now, as the server sees it.
  sessions="$(docker exec "$server" psql -U postgres -d postgres -X -A -t -F ' ' -c "
    SELECT DISTINCT usename, coalesce(version, 'none') FROM pg_stat_activity JOIN pg_stat_ssl USING (pid)
    WHERE client_addr IS NOT NULL ORDER BY 1")"
  if [[ -z "$sessions" ]] || grep -qv ' TLSv1\.3$' <<<"$sessions"; then
    echo "FAIL  $server has sessions without TLS 1.3: $sessions"
    exit 1
  fi
  echo "PASS  $server: TLS 1.3 for $(cut -d' ' -f1 <<<"$sessions" | paste -sd, -)"
done
echo "TLS smoke test passed."
