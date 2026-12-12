#!/usr/bin/env bats
# Invariants of the cdc-sink container (plan.md M05.4 and M05.6, architecture.md section 7,
# security.md section 4). Runs in Phase 4.

load test_helper

COMPOSE="$REPO_ROOT/docker-compose.yml"
DOCKERFILE="$REPO_ROOT/modules/cdc-sink/Dockerfile"
JVM_FLAGS="-Xms192m -Xmx256m -XX:MaxMetaspaceSize=96m -XX:ReservedCodeCacheSize=48m -XX:MaxDirectMemorySize=32m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC -Diceberg.worker.num-threads=2"

# sink KEY -> that key of the cdc-sink service as JSON
sink() {
  python3 -I -c '
import json, sys, yaml
service = yaml.safe_load(open(sys.argv[1]))["services"]["cdc-sink"]
value = service
for key in sys.argv[2].split("/"):
    value = value[key]
print(value if isinstance(value, str) else json.dumps(value, sort_keys=True))' "$COMPOSE" "$1"
}

@test "cdc-sink runs the project image within its memory budget" {
  [ "$(sink image)" = 'cdc-lab/cdc-sink:${CDC_IMAGE_TAG:-local}' ]
  [ "$(sink mem_limit)" = "512m" ]
  [ "$(sink environment/JAVA_OPTS)" = "$JVM_FLAGS" ]
  grep -qF "ENV JAVA_OPTS=\"$JVM_FLAGS\"" "$DOCKERFILE"
}

@test "cdc-sink uses only its least-privilege object-store account" {
  [ "$(sink environment/S3_ACCESS_KEY_ID)" = "cdc_sink_rw" ]
  [[ "$(sink environment/S3_SECRET_ACCESS_KEY)" == '${CDC_MINIO_SINK_SECRET:?'* ]]
  [[ "$(sink environment)" != *ROOT* ]]
}

@test "cdc-sink starts after its dependencies, restarts, and has time to finish a batch" {
  for service in kafka-1 kafka-2 kafka-3 schema-registry iceberg-rest; do
    [ "$(sink "depends_on/$service/condition")" = "service_healthy" ]
  done
  [ "$(sink restart)" = "unless-stopped" ]
  [ "$(sink stop_grace_period)" = "45s" ]
  [[ "$(sink healthcheck/test)" == *'/health'* ]]
}

@test "the cdc-sink image is digest-pinned, non-root and execs the JVM as PID 1" {
  run grep -E '^FROM ' "$DOCKERFILE"
  [ "${#lines[@]}" -eq 1 ]
  [[ "${lines[0]}" =~ @sha256:[0-9a-f]{64}$ ]]
  [[ "$(grep -E '^USER ' "$DOCKERFILE" | tail -n 1)" =~ ^USER\ [1-9][0-9]*:[1-9][0-9]*$ ]]
  grep -q '^ENTRYPOINT .*exec java \$JAVA_OPTS ' "$DOCKERFILE"
}
