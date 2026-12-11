#!/usr/bin/env bats
# Phase 16 gate logic (ci-cd-rules.md section 2 and section 7 item 4).

load test_helper

gate() { # APPLICABILITY_JSON NEEDS_ARGS...
  local app="$1"; shift
  NEEDS="$(needs_json "$@")" APPLICABILITY="$app" "$CI_DIR/ci-gate.sh"
}

setup() {
  mkdir -p "$BATS_TEST_TMPDIR"/{contracts,modules/cdc-sink,scripts/ci,scripts/experiments}
  touch "$BATS_TEST_TMPDIR"/{pom.xml,docker-compose.yml,contracts/openapi.yaml,modules/cdc-sink/Dockerfile} \
    "$BATS_TEST_TMPDIR"/scripts/ci/smoke.sh "$BATS_TEST_TMPDIR"/scripts/experiments/perf-flash-sale.sh
}

@test "all phases successful passes" {
  app="$(applicability pull_request "modules/cdc-sink/src/Main.java")"
  run gate "$app"
  [ "$status" -eq 0 ]
  [[ "$output" == *"CI gate passed."* ]]
}

@test "docs-only skips are allowed" {
  app="$(applicability pull_request "README.md")"
  # shellcheck disable=SC2046
  run gate "$app" $(skipped_from "$app")
  [ "$status" -eq 0 ]
}

@test "unexpected skip of an applicable phase fails" {
  app="$(applicability pull_request "modules/cdc-sink/src/Main.java")"
  run gate "$app" 09=skipped
  [ "$status" -eq 1 ]
  [[ "$output" == *"phase 09: unexpected skip"* ]]
}

@test "cancelled phase fails the gate" {
  app="$(applicability pull_request "modules/cdc-sink/src/Main.java")"
  run gate "$app" 07=cancelled
  [ "$status" -eq 1 ]
  [[ "$output" == *"phase 07: result 'cancelled'"* ]]
}

@test "failed phase fails the gate" {
  app="$(applicability pull_request "README.md")"
  run gate "$app" 03=failure
  [ "$status" -eq 1 ]
}

@test "phase 1 failure fails the gate even without applicability output" {
  run gate "" 01=failure
  [ "$status" -eq 1 ]
  [[ "$output" == *"phase 01 must succeed"* ]]
}

@test "missing phase in needs fails the gate" {
  app="$(applicability pull_request "modules/cdc-sink/src/Main.java")"
  run gate "$app" 12=absent
  [ "$status" -eq 1 ]
  [[ "$output" == *"missing from needs: 12"* ]]
}

@test "PR hygiene skip is allowed on push (non-pr-event)" {
  app="$(applicability push "")"
  run gate "$app" 02=skipped
  [ "$status" -eq 0 ]
}

@test "pre-M01 project-state skips are allowed" {
  rm -r "$BATS_TEST_TMPDIR"/{pom.xml,docker-compose.yml,contracts,modules,scripts}
  app="$(applicability pull_request ".github/workflows/ci.yml")"
  # shellcheck disable=SC2046
  run gate "$app" $(skipped_from "$app")
  [ "$status" -eq 0 ]
}

@test "forged non-pr-event reason on a later phase fails" {
  app='{"event":"push","phases":{"02":{"applicable":false,"reason":"non-pr-event"},"05":{"applicable":false,"reason":"non-pr-event"}}}'
  run gate "$app" 02=skipped 05=skipped
  [ "$status" -eq 1 ]
  [[ "$output" == *"phase 05: non-pr-event skip is only valid"* ]]
}
