#!/usr/bin/env bash
# Health check of the running Compose stack (plan.md M02.3 and M03.5; reused by the M11 smoke test).
#
# Collects raw tool output from inside the cdc-net network and evaluates it with
# lib/stack_health.py. Collection runs in short-lived containers started from the stack's own
# pinned images (the brokers' image for Kafka, ZooKeeper, Schema Registry and Connect probes; the
# postgres-source image for the database probe), so no extra JVM runs inside a memory-capped
# service container and no port has to be published to the host.
#
# On the TLS stack (docker-compose.tls.yml) the same probes run encrypted, with the lab-admin
# certificate of scripts/dev/gen-local-pki.sh. The brokers tell which stack it is.
#
# Usage: stack-health.sh
# Environment:
#   STACK_HEALTH_REPORT     evaluate this previously collected report instead of collecting
#   STACK_HEALTH_SAVE       also write the collected report to this path
#   CDC_NETWORK             Docker network of the stack (default: cdc-net)
#   CDC_SOURCE_DB_PASSWORD  debezium_replicator password; when unset it is read from the
#                           repository's .env (the value is passed to the probe container through
#                           its environment, never on a command line)
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo="$(cd "$here/../.." && pwd)"

if [[ -n "${STACK_HEALTH_REPORT:-}" ]]; then
  exec python3 -I "$here/lib/stack_health.py" "$STACK_HEALTH_REPORT"
fi

network="${CDC_NETWORK:-cdc-net}"
if ! image="$(docker inspect --format '{{.Config.Image}}' kafka-1 2>/dev/null)"; then
  echo "stack-health: container kafka-1 not found; start the stack with 'docker compose up -d --wait'" >&2
  exit 1
fi
if ! pg_image="$(docker inspect --format '{{.Config.Image}}' postgres-source 2>/dev/null)"; then
  echo "stack-health: container postgres-source not found; start the stack with 'docker compose up -d --wait'" >&2
  exit 1
fi
if [[ -z "${CDC_SOURCE_DB_PASSWORD:-}" && -f "$repo/.env" ]]; then
  CDC_SOURCE_DB_PASSWORD="$(sed -n 's/^CDC_SOURCE_DB_PASSWORD=//p' "$repo/.env" | tail -n 1)"
fi
if [[ -z "${CDC_SOURCE_DB_PASSWORD:-}" ]]; then
  echo "stack-health: CDC_SOURCE_DB_PASSWORD is not set and not found in .env" >&2
  exit 1
fi
export CDC_SOURCE_DB_PASSWORD

# Empty on the default stack.
tls="$(docker inspect --format '{{range .Config.Env}}{{println .}}{{end}}' kafka-1 | sed -n 's/^CDC_TLS_DIR=//p')"
pki=()
if [[ -n "$tls" ]]; then pki=(-v "$repo/.pki/lab-admin:/pki:ro"); fi

# Runs inside the Kafka tool container. Every probe is bounded by a timeout, and a failed
# probe still prints its section, so the evaluator reports what is wrong.
# shellcheck disable=SC2016 # expanded by the bash inside the tool container
collector='
set -u
if [[ -n "$TLS" ]]; then
  bootstrap="kafka-1:9093,kafka-2:9093,kafka-3:9093"
  zookeeper() { timeout 5 openssl s_client -quiet -tls1_3 -connect "$1:2281" -CAfile /pki/ca.pem \
    -cert /pki/tls.crt -key /pki/tls.key -verify_return_error -verify_hostname "$1" 2>/dev/null <<<srvr; }
  rest=(curl --cacert /pki/ca.pem --cert /pki/tls.crt --key /pki/tls.key)
  scheme=https
  printf "%s\n" security.protocol=SSL ssl.keystore.type=PKCS12 ssl.keystore.location=/pki/keystore.p12 \
    ssl.keystore.password=changeit ssl.truststore.type=PKCS12 ssl.truststore.location=/pki/truststore.p12 \
    ssl.truststore.password=changeit >/tmp/client.properties
else
  bootstrap="kafka-1:9092,kafka-2:9092,kafka-3:9092"
  zookeeper() { ( exec 3<>"/dev/tcp/$1/2181" && printf srvr >&3 && timeout 5 cat <&3 ); }
  rest=(curl)
  scheme=http
  : >/tmp/client.properties
fi
for n in 1 2 3; do
  echo "=== zookeeper-$n"
  zookeeper "zookeeper-$n" 2>&1 \
    || echo "ERROR: zookeeper-$n unreachable"
done
echo "=== brokers"
timeout 60 kafka-broker-api-versions --bootstrap-server "$bootstrap" --command-config /tmp/client.properties 2>&1 | grep -E "^[^ ]+ \(id: " \
  || echo "ERROR: no broker answered"
echo "=== consumer-offsets"
timeout 60 kafka-topics --bootstrap-server "$bootstrap" --command-config /tmp/client.properties --describe --topic __consumer_offsets 2>&1 \
  || echo "ERROR: describe failed"
echo "=== schema-registry"
"${rest[@]}" -s -o /dev/null -w "%{http_code}\n" --max-time 10 "$scheme"://schema-registry:8081/subjects \
  || true
echo "=== connect-group"
timeout 30 python3 -I /opt/cdc-lab/connect_group_probe.py cdc-connect-cluster "$bootstrap" $TLS 2>&1 \
  || echo "ERROR: group probe failed"
for n in 1 2 3; do
  echo "=== connect-$n-plugins"
  "${rest[@]}" -sS --max-time 10 "$scheme://connect-$n:8083/connector-plugins?connectorsOnly=true" 2>&1 \
    || echo "ERROR: connect-$n unreachable"
  echo
done
'

# Runs inside the postgres-source image: a logical-replication connection as debezium_replicator
# over cdc-net proves reachability, authentication and the REPLICATION attribute at once. The SQL
# checks arrive on stdin (pg_checks below). A failed probe still exits 0 so the evaluator reports it.
# shellcheck disable=SC2016 # expanded by the sh inside the probe container
pg_collector='
conn="host=postgres-source port=5432 dbname=retail user=debezium_replicator connect_timeout=10"
if [ -n "$TLS" ]; then conn="$conn sslmode=verify-full sslrootcert=/pki/ca.pem"; fi
echo "=== postgres-source"
psql "$conn replication=database" -X -A -t -F "|" -c "IDENTIFY_SYSTEM" 2>&1 | sed "s/^/identify_system=/"
psql "$conn" -X -A -t -f - 2>&1
exit 0
'
pg_checks="SELECT 'wal_level=' || current_setting('wal_level')
UNION ALL SELECT 'replication_role=' || rolreplication FROM pg_roles WHERE rolname = current_user
UNION ALL SELECT 'publication=' || coalesce(string_agg(tablename, ',' ORDER BY tablename), '')
  FROM pg_publication_tables WHERE pubname = 'cdc_retail_pub' AND schemaname = 'public';"

report="$(mktemp)"
trap 'rm -f "$report"' EXIT
docker run --rm --network "$network" --memory 384m -e TLS="$tls" ${pki[@]+"${pki[@]}"} \
  -e KAFKA_HEAP_OPTS="-Xms32m -Xmx128m" \
  -e KAFKA_JVM_PERFORMANCE_OPTS="-XX:MaxMetaspaceSize=96m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC" \
  -v "$here/lib/connect_group_probe.py:/opt/cdc-lab/connect_group_probe.py:ro" \
  --entrypoint bash "$image" -c "$collector" >"$report"
PGPASSWORD="$CDC_SOURCE_DB_PASSWORD" docker run --rm -i --network "$network" --memory 64m \
  -e PGPASSWORD -e TLS="$tls" ${pki[@]+"${pki[@]}"} --entrypoint sh "$pg_image" -c "$pg_collector" <<<"$pg_checks" >>"$report"

if [[ -n "${STACK_HEALTH_SAVE:-}" ]]; then
  cp "$report" "$STACK_HEALTH_SAVE"
fi
python3 -I "$here/lib/stack_health.py" "$report"
