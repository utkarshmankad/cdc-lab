#!/usr/bin/env bats
# Invariants of the M03 Kafka Connect image and reference connector config (plan.md M03.2-M03.4,
# architecture.md section 4.1, security.md section 4). Runs in Phase 4.

load test_helper

CONNECTOR="$REPO_ROOT/infra/kafka-connect/retail-pg-source.json"
DOCKERFILE="$REPO_ROOT/infra/kafka-connect/Dockerfile"
SCHEMA_SQL="$REPO_ROOT/infra/postgres-source/02-retail-schema.sql"

# value KEY -> the connector config value for KEY ("<missing>" when absent)
value() {
  python3 -I -c 'import json, sys; print(json.load(open(sys.argv[1]))["config"].get(sys.argv[2], "<missing>"))' \
    "$CONNECTOR" "$1"
}

@test "the reference connector sets the required Debezium options" {
  [ "$(value connector.class)" = "io.debezium.connector.postgresql.PostgresConnector" ]
  [ "$(value plugin.name)" = "pgoutput" ]
  [ "$(value topic.prefix)" = "cdc" ]
  [ "$(value slot.name)" = "debezium_retail_slot" ]
  [ "$(value publication.name)" = "cdc_retail_pub" ]
  [ "$(value publication.autocreate.mode)" = "disabled" ]
  [ "$(value tombstones.on.delete)" = "false" ]
  [ "$(value signal.enabled.channels)" = "source" ]
  [ "$(value signal.data.collection)" = "public.debezium_signal" ]
  [ "$(value heartbeat.interval.ms)" = "15000" ]
  [[ "$(value heartbeat.action.query)" == "UPDATE public.cdc_heartbeat "* ]]
}

@test "the database password is only an env config-provider placeholder" {
  [ "$(value database.password)" = '${env:CDC_SOURCE_DB_PASSWORD}' ]
  [ "$(value database.user)" = "debezium_replicator" ]
  # No other key may carry a literal credential.
  run python3 -I -c '
import json, re, sys
cfg = json.load(open(sys.argv[1]))["config"]
bad = [k for k, v in cfg.items() if re.search(r"password|secret|token", k) and not re.fullmatch(r"\$\{env:[A-Z_]+\}", v)]
print(bad)
sys.exit(1 if bad else 0)' "$CONNECTOR"
  [ "$status" -eq 0 ]
}

@test "the connector captures exactly the published tables, signal table included" {
  run python3 -I -c '
import json, re, sys
cfg = json.load(open(sys.argv[1]))["config"]
sql = open(sys.argv[2]).read()
pub = re.search(r"CREATE PUBLICATION cdc_retail_pub\s+FOR TABLE ([^;]+);", sql).group(1)
published = sorted("public." + t.strip() for t in pub.split(","))
included = sorted(cfg["table.include.list"].split(","))
print(published, included)
sys.exit(0 if published == included and "public.debezium_signal" in included and "public.wal_ballast" not in included else 1)
' "$CONNECTOR" "$SCHEMA_SQL"
  [ "$status" -eq 0 ]
}

@test "the snapshot skips the write-only heartbeat table" {
  # debezium_replicator has INSERT, UPDATE (no SELECT) on cdc_heartbeat (security.md section 4).
  snapshot="$(value snapshot.include.collection.list)"
  [[ ",$snapshot," != *",public.cdc_heartbeat,"* ]]
  [[ ",$snapshot," == *",public.products,"* ]]
  grep -q 'GRANT INSERT, UPDATE ON cdc_heartbeat TO debezium_replicator;' "$SCHEMA_SQL"
  run grep -E 'GRANT .*SELECT.* ON cdc_heartbeat' "$SCHEMA_SQL"
  [ "$status" -eq 1 ]
}

@test "the Connect image pins every base by digest and runs as a non-root user" {
  run grep -E '^FROM ' "$DOCKERFILE"
  [ "${#lines[@]}" -ge 1 ]
  for line in "${lines[@]}"; do
    [[ "$line" =~ @sha256:[0-9a-f]{64}( |$) ]]
  done
  [ "$(grep -E '^USER ' "$DOCKERFILE" | tail -n 1)" = "USER appuser" ]
}

@test "the Connect image verifies every download and the Avro converter by SHA-256" {
  # Each downloaded artifact and the shipped converter jar has a pinned 64-hex digest.
  for arg in DEBEZIUM_SHA256 GUAVA_SHA256 GUAVA_FA_SHA256 AVRO_CONVERTER_SHA256; do
    grep -Eq "^ARG ${arg}=[0-9a-f]{64}$" "$DOCKERFILE"
  done
  [ "$(grep -c 'sha256sum -c -' "$DOCKERFILE")" -ge 2 ]
  run grep -E 'curl [^|]*http://' "$DOCKERFILE"
  [ "$status" -eq 1 ]
}

@test "every Connect worker keeps the memory settings that fit its limit" {
  run docker compose --env-file "$REPO_ROOT/.env.example" -f "$REPO_ROOT/docker-compose.yml" config --format json
  [ "$status" -eq 0 ]
  python3 -I -c '
import json, sys
services = json.load(sys.stdin)["services"]
for n in (1, 2, 3):
    worker = services[f"connect-{n}"]
    assert int(worker["mem_limit"]) == 512 * 1024 ** 2
    assert worker["environment"]["KAFKA_HEAP_OPTS"] == "-Xms256m -Xmx256m"
    assert worker["environment"]["MALLOC_ARENA_MAX"] == "2"' <<<"$output"
}
