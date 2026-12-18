#!/usr/bin/env bats
# Phase 3 guards: PII, forbidden files, workflow integrity, compose budget, log redaction.
# PII fixtures are assembled at runtime so this file itself never contains PII-shaped strings.

load test_helper
bats_require_minimum_version 1.5.0

# --- PII guard -------------------------------------------------------------

@test "pii-guard passes on the repository itself" {
  cd "$REPO_ROOT"
  run "$CI_DIR/pii-guard.sh"
  [ "$status" -eq 0 ]
}

@test "pii-guard allows synthetic example.com / example.org addresses" {
  f="$BATS_TEST_TMPDIR/ok.txt"
  printf 'contact %s@%s and %s@%s\n' ops example.com bot mail.example.org >"$f"
  run "$CI_DIR/pii-guard.sh" "$f"
  [ "$status" -eq 0 ]
}

@test "pii-guard rejects a real-looking e-mail without echoing it" {
  f="$BATS_TEST_TMPDIR/bad.txt"
  addr="$(printf '%s@%s' jane.doe corpmail.io)"
  printf 'owner: %s\n' "$addr" >"$f"
  run "$CI_DIR/pii-guard.sh" "$f"
  [ "$status" -eq 1 ]
  [[ "$output" == *"e-mail address"* ]]
  [[ "$output" != *"$addr"* ]]
}

@test "pii-guard rejects a phone number" {
  f="$BATS_TEST_TMPDIR/bad.txt"
  area=415
  printf 'call %s-%s-%s\n' "$area" 555 0199 >"$f"
  run "$CI_DIR/pii-guard.sh" "$f"
  [ "$status" -eq 1 ]
  [[ "$output" == *"phone number"* ]]
}

@test "pii-guard rejects a Luhn-valid card number but not other long digit runs" {
  f="$BATS_TEST_TMPDIR/bad.txt"
  lead=4111
  printf 'pan %s %s %s %s\n' "$lead" 1111 1111 1111 >"$f"
  run "$CI_DIR/pii-guard.sh" "$f"
  [ "$status" -eq 1 ]
  [[ "$output" == *"payment card number"* ]]
  printf 'bytes %s\n' 1234567890123456 >"$f"
  run "$CI_DIR/pii-guard.sh" "$f"
  [ "$status" -eq 0 ]
}

@test "pii-guard honours an explicit allow marker" {
  f="$BATS_TEST_TMPDIR/allowed.txt"
  printf 'pan %s%s # pii-guard: allow (published test card)\n' 41111111 11111111 >"$f"
  run "$CI_DIR/pii-guard.sh" "$f"
  [ "$status" -eq 0 ]
  [[ "$output" == *"allowed by marker"* ]]
}

# --- Forbidden files ---------------------------------------------------------

forbidden_repo() {
  cd "$BATS_TEST_TMPDIR" && git init -q repo && cd repo || return 1
  touch .env.example README.md
}

@test "forbidden-files passes with .env.example only" {
  forbidden_repo
  git add -A
  run "$CI_DIR/forbidden-files.sh"
  [ "$status" -eq 0 ]
}

@test "forbidden-files rejects .env, keys, logs and build output" {
  for path in .env .env.local server.pem tls.key build.log modules/x/target/a.jar .idea/ws.xml .DS_Store; do
    forbidden_repo
    mkdir -p "$(dirname "$path")" && touch "$path"
    git add -f -A
    run "$CI_DIR/forbidden-files.sh"
    [ "$status" -eq 1 ] || { echo "not rejected: $path"; return 1; }
    cd "$BATS_TEST_TMPDIR" && rm -rf repo
  done
}

# --- Workflow guard ----------------------------------------------------------

guard_copy() { # sed expression applied to a copy of ci.yml
  mkdir -p "$BATS_TEST_TMPDIR/wf/.github/workflows"
  sed -e "$1" "$REPO_ROOT/.github/workflows/ci.yml" >"$BATS_TEST_TMPDIR/wf/.github/workflows/ci.yml"
  "$CI_DIR/workflow-guard.sh" "$BATS_TEST_TMPDIR/wf"
}

@test "workflow-guard passes on the repository workflows" {
  run "$CI_DIR/workflow-guard.sh" "$REPO_ROOT"
  [ "$status" -eq 0 ]
}

@test "workflow-guard rejects continue-on-error" {
  run guard_copy 's/^    timeout-minutes: 15$/    timeout-minutes: 15\n    continue-on-error: true/'
  [ "$status" -eq 1 ]
  [[ "$output" == *"continue-on-error is prohibited"* ]]
}

@test "workflow-guard rejects an action pinned to a tag" {
  run guard_copy 's#actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1#actions/checkout@v7#'
  [ "$status" -eq 1 ]
  [[ "$output" == *"must be pinned to a full 40-char commit SHA"* ]]
}

@test "workflow-guard rejects untrusted event data inside run:" {
  # shellcheck disable=SC2016  # the literal ${{ }} expression is the point of this test
  run guard_copy 's#run: scripts/ci/pr-hygiene.sh#run: echo "${{ github.event.pull_request.title }}"#'
  [ "$status" -eq 1 ]
  [[ "$output" == *"untrusted github.event"* ]]
}

@test "workflow-guard rejects skip flags outside Phase 5" {
  run guard_copy 's#run: ./mvnw -B -ntp test#run: ./mvnw -B -ntp -Djacoco.skip=true test#'
  [ "$status" -eq 1 ]
  [[ "$output" == *"skip flag"* ]]
}

@test "workflow-guard rejects a phase that ignores Phase 1 applicability" {
  run guard_copy "s#needs.phase-01-detect.outputs.run_09 == 'true'#true#"
  [ "$status" -eq 1 ]
  [[ "$output" == *"must read needs.phase-01-detect.outputs.run_09"* ]]
}

@test "workflow-guard rejects a renamed required check" {
  run guard_copy 's#name: Phase 16 / CI gate#name: CI gate#'
  [ "$status" -eq 1 ]
  [[ "$output" == *"name must be exactly 'Phase 16 / CI gate'"* ]]
}

@test "workflow-guard limits the nightly jobs to nightly and manual runs" {
  run guard_copy "s#github.event_name == 'workflow_dispatch') \&\&#github.event_name == 'pull_request') \&\&#"
  [ "$status" -eq 1 ]
  [[ "$output" == *"nightly-experiments: must run"* ]]
  [[ "$output" == *"nightly-tls-smoke: must run"* ]]
  [[ "$output" == *"must run on schedule and workflow_dispatch only"* ]]
}

@test "workflow-guard grants issues: write only to the nightly failure issue job" {
  run guard_copy '/^  nightly-experiments:/,/^      contents: read$/ s/^      contents: read$/      contents: read\n      issues: write/'
  [ "$status" -eq 1 ]
  [[ "$output" == *"nightly-experiments: permission 'issues: write' is not allowed here"* ]]
}

@test "workflow-guard lets no other job open an issue" {
  run guard_copy 's#run: scripts/ci/pr-hygiene.sh#run: gh issue create --title x --body y#'
  [ "$status" -eq 1 ]
  [[ "$output" == *"phase-02-pr-hygiene: only nightly-failure-issue may open issues"* ]]
}

@test "workflow-guard requires the issue job to wait for every other job" {
  run guard_copy '/^      - nightly-tls-smoke$/d'
  [ "$status" -eq 1 ]
  [[ "$output" == *"nightly-failure-issue: needs must list every other job"* ]]
}

@test "workflow-guard requires the issue job to run after any failure" {
  run guard_copy 's#{{ always() \&\& github.event_name#{{ !failure() \&\& github.event_name#'
  [ "$status" -eq 1 ]
  [[ "$output" == *"nightly-failure-issue: if: must be always()"* ]]
}

@test "workflow-guard keeps manual runs from opening a nightly failure issue" {
  run guard_copy "s#always() \&\& github.event_name == 'schedule' \&\&#always() \&\& (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch') \&\&#"
  [ "$status" -eq 1 ]
  [[ "$output" == *"nightly-failure-issue: must run on schedule only"* ]]
}

@test "workflow-guard requires the nightly failure issue job" {
  run guard_copy '/^  nightly-failure-issue:$/,$d'
  [ "$status" -eq 1 ]
  [[ "$output" == *"nightly-failure-issue: missing"* ]]
}

@test "workflow-guard lets only Phase 4 save the Maven cache" {
  run guard_copy '/cache-read-only: true/d'
  [ "$status" -eq 1 ]
  [[ "$output" == *"phase-05-build: only phase-04-format may save the Maven cache"* ]]
  [[ "$output" != *"phase-04-format: only"* ]]
}

@test "workflow-guard rejects the Maven of the runner, which cannot use the cache" {
  run guard_copy 's#run: ./mvnw -B -ntp test#run: mvn -B -ntp test#'
  [ "$status" -eq 1 ]
  [[ "$output" == *"phase-06-unit: use ./mvnw"* ]]
}

@test "workflow-guard rejects a job with its own Maven cache key" {
  run guard_copy '/cache-dependency-path:/d'
  [ "$status" -eq 1 ]
  [[ "$output" == *"phase-13-coverage: the Maven cache key must come from"* ]]
}

@test "workflow-guard rejects pull_request_target" {
  run guard_copy 's#^  pull_request:$#  pull_request_target:#'
  [ "$status" -eq 1 ]
  [[ "$output" == *"pull_request_target"* ]]
}

@test "workflow-guard rejects a lowered JaCoCo threshold in pom.xml" {
  guard_copy 's/x/x/' >/dev/null
  printf '<project><minimum>0.70</minimum></project>\n' >"$BATS_TEST_TMPDIR/wf/pom.xml"
  run "$CI_DIR/workflow-guard.sh" "$BATS_TEST_TMPDIR/wf"
  [ "$status" -eq 1 ]
  [[ "$output" == *"below 0.80"* ]]
}

# --- Compose budget ----------------------------------------------------------

compose_fixture() { # extra python statements mutating `model`
  python3 -I - "$1" >"$BATS_TEST_TMPDIR/compose.json" <<'PY'
import json, sys
jvm = "-Xms64m -Xmx128m -XX:MaxMetaspaceSize=64m -XX:+ExitOnOutOfMemoryError -XX:+UseG1GC"
model = {"services": {}}
def svc(name, mem, env=None):
    model["services"][name] = {"mem_limit": str(mem * 1024 * 1024), "environment": env or {}}
for i in (1, 2, 3):
    svc(f"zookeeper-{i}", 192, {"KAFKA_HEAP_OPTS": jvm})
    svc(f"kafka-{i}", 512, {"KAFKA_HEAP_OPTS": jvm, "KAFKA_DEFAULT_REPLICATION_FACTOR": "3",
                           "KAFKA_MIN_INSYNC_REPLICAS": "2", "KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE": "false"})
    svc(f"connect-{i}", 512, {"KAFKA_HEAP_OPTS": jvm})
svc("cdc-sink", 512, {"JAVA_OPTS": jvm})
svc("grafana", 256)
exec(sys.argv[1])
print(json.dumps(model))
PY
  COMPOSE_JSON_FILE="$BATS_TEST_TMPDIR/compose.json" REPO_ROOT="$BATS_TEST_TMPDIR" \
    python3 -I "$CI_DIR/lib/compose_budget.py"
}

no_connect='for i in (1, 2, 3): del model["services"][f"connect-{i}"]'

@test "compose-budget passes a compliant HA topology" {
  run compose_fixture "pass"
  [ "$status" -eq 0 ]
}

@test "compose-budget rejects a total above 8,192 MiB" {
  run compose_fixture 'svc("big", 4096)'
  [ "$status" -eq 1 ]
  [[ "$output" == *"8,192 MiB ceiling"* ]]
}

@test "compose-budget rejects a reduced replica count" {
  run compose_fixture 'del model["services"]["kafka-3"]'
  [ "$status" -eq 1 ]
  [[ "$output" == *"exactly 3 'kafka-N'"* ]]
}

@test "compose-budget rejects unsafe Kafka settings" {
  run compose_fixture 'model["services"]["kafka-1"]["environment"]["KAFKA_MIN_INSYNC_REPLICAS"] = "1"'
  [ "$status" -eq 1 ]
  [[ "$output" == *"KAFKA_MIN_INSYNC_REPLICAS must be 2"* ]]
}

@test "compose-budget rejects a Java service missing JVM bounds" {
  run compose_fixture 'model["services"]["cdc-sink"]["environment"]["JAVA_OPTS"] = "-Xmx320m"'
  [ "$status" -eq 1 ]
  [[ "$output" == *"cdc-sink: missing JVM flag(s) -Xms"* ]]
}

@test "compose-budget rejects a service without a memory limit" {
  run compose_fixture 'model["services"]["grafana"].pop("mem_limit")'
  [ "$status" -eq 1 ]
  [[ "$output" == *"grafana: no memory limit"* ]]
}

@test "compose-budget defers the Connect tier before the Connect image exists (M02)" {
  run compose_fixture "$no_connect"
  [ "$status" -eq 0 ]
  [[ "$output" == *"Connect tier deferred"* ]]
}

@test "compose-budget requires 3 Connect workers once infra/kafka-connect/Dockerfile exists" {
  mkdir -p "$BATS_TEST_TMPDIR/infra/kafka-connect"
  touch "$BATS_TEST_TMPDIR/infra/kafka-connect/Dockerfile"
  run compose_fixture "$no_connect"
  [ "$status" -eq 1 ]
  [[ "$output" == *"exactly 3 'connect-N' services, found 0"* ]]
}

@test "compose-budget rejects a partial Connect tier even before the Connect image exists" {
  run compose_fixture 'del model["services"]["connect-3"]'
  [ "$status" -eq 1 ]
  [[ "$output" == *"exactly 3 'connect-N' services, found 2"* ]]
}

@test "compose-budget passes the repository's docker-compose.yml" {
  run "$CI_DIR/compose-budget.sh" "$REPO_ROOT"
  [ "$status" -eq 0 ]
  [[ "$output" == *"Compose budget passed."* ]]
}

@test "compose-budget wrapper is a no-op before docker-compose.yml exists" {
  run "$CI_DIR/compose-budget.sh" "$BATS_TEST_TMPDIR"
  [ "$status" -eq 0 ]
  [[ "$output" == *"no-compose-stack"* ]]
}

# --- Log redaction -----------------------------------------------------------

@test "redact-logs removes bearer tokens, JWTs, passwords and JDBC credentials" {
  f="$BATS_TEST_TMPDIR/app.log"
  jwt="$(printf 'eyJ%s.%s.%s' hdr payload sig)"
  {
    printf 'Authorization: Bearer %s\n' abc.def.ghi
    printf 'token=%s\n' "$jwt"
    printf 'db password=%s ok\n' hunter2
    printf 'url jdbc:postgresql://%s:%s@db:5432/retail\n' app s3cr3t
  } >"$f"
  run "$CI_DIR/redact-logs.sh" "$f"
  [ "$status" -eq 0 ]
  run ! grep -Eq 'abc\.def\.ghi|hunter2|s3cr3t|eyJhdr' "$f"
  grep -q '\[REDACTED\]' "$f"
}
