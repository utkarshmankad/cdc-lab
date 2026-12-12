#!/usr/bin/env bash
# Health check of the running Compose stack (plan.md M02.3; reused by the M11 smoke test).
#
# Collects raw tool output from inside the cdc-net network and evaluates it with
# lib/stack_health.py. Collection runs in a short-lived container started from the
# brokers' own pinned image, so no extra JVM runs inside a memory-capped service
# container and no port has to be published to the host.
#
# Usage: stack-health.sh
# Environment:
#   STACK_HEALTH_REPORT   evaluate this previously collected report instead of collecting
#   STACK_HEALTH_SAVE     also write the collected report to this path
#   CDC_NETWORK           Docker network of the stack (default: cdc-net)
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if [[ -n "${STACK_HEALTH_REPORT:-}" ]]; then
  exec python3 -I "$here/lib/stack_health.py" "$STACK_HEALTH_REPORT"
fi

network="${CDC_NETWORK:-cdc-net}"
if ! image="$(docker inspect --format '{{.Config.Image}}' kafka-1 2>/dev/null)"; then
  echo "stack-health: container kafka-1 not found; start the stack with 'docker compose up -d --wait'" >&2
  exit 1
fi

# Runs inside the tool container. Every probe is bounded by a timeout, and a failed
# probe still prints its section, so the evaluator reports what is wrong.
# shellcheck disable=SC2016 # expanded by the bash inside the tool container
collector='
set -u
bootstrap="kafka-1:9092,kafka-2:9092,kafka-3:9092"
for n in 1 2 3; do
  echo "=== zookeeper-$n"
  ( exec 3<>"/dev/tcp/zookeeper-$n/2181" && printf srvr >&3 && timeout 5 cat <&3 ) 2>&1 \
    || echo "ERROR: zookeeper-$n unreachable"
done
echo "=== brokers"
timeout 60 kafka-broker-api-versions --bootstrap-server "$bootstrap" 2>&1 | grep -E "^[^ ]+ \(id: " \
  || echo "ERROR: no broker answered"
echo "=== consumer-offsets"
timeout 60 kafka-topics --bootstrap-server "$bootstrap" --describe --topic __consumer_offsets 2>&1 \
  || echo "ERROR: describe failed"
echo "=== schema-registry"
curl -s -o /dev/null -w "%{http_code}\n" --max-time 10 http://schema-registry:8081/subjects \
  || true
'

report="$(mktemp)"
trap 'rm -f "$report"' EXIT
docker run --rm --network "$network" --memory 384m \
  -e KAFKA_HEAP_OPTS="-Xms32m -Xmx128m" \
  -e KAFKA_JVM_PERFORMANCE_OPTS="-XX:MaxMetaspaceSize=96m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC" \
  --entrypoint bash "$image" -c "$collector" >"$report"

if [[ -n "${STACK_HEALTH_SAVE:-}" ]]; then
  cp "$report" "$STACK_HEALTH_SAVE"
fi
python3 -I "$here/lib/stack_health.py" "$report"
