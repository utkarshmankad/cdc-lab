#!/usr/bin/env bats
# Phase 1 classification and applicability (ci-cd-rules.md sections 3.1-3.3).

load test_helper

phase() { # JSON PHASE FIELD
  python3 -I -c 'import json,sys; print(json.loads(sys.argv[1])["phases"][sys.argv[2]][sys.argv[3]])' "$1" "$2" "$3"
}

full_project() {
  mkdir -p "$BATS_TEST_TMPDIR"/{contracts,modules/cdc-sink,scripts/ci,scripts/experiments}
  touch "$BATS_TEST_TMPDIR"/{pom.xml,docker-compose.yml,contracts/openapi.yaml,modules/cdc-sink/Dockerfile} \
    "$BATS_TEST_TMPDIR"/scripts/ci/smoke.sh "$BATS_TEST_TMPDIR"/scripts/experiments/perf-flash-sale.sh
}

@test "docs-only PR runs only phases 1, 2, 3 and 16" {
  full_project
  run applicability pull_request $'README.md\nplan.md'
  [ "$status" -eq 0 ]
  for p in 01 02 03 16; do [ "$(phase "$output" "$p" applicable)" = "True" ]; done
  for p in 04 05 06 07 08 09 10 11 12 13 14 15; do
    [ "$(phase "$output" "$p" applicable)" = "False" ]
    [ "$(phase "$output" "$p" reason)" = "path-filter" ]
  done
}

@test "ci class forces every phase" {
  full_project
  run applicability pull_request ".github/workflows/ci.yml"
  [ "$status" -eq 0 ]
  for p in 01 02 03 04 05 06 07 08 09 10 11 12 13 14 15 16; do
    [ "$(phase "$output" "$p" applicable)" = "True" ]
  done
}

@test "unknown paths fail safe to the java class" {
  full_project
  run applicability pull_request "some/unknown/file.txt"
  [ "$status" -eq 0 ]
  [[ "$output" == *'"classes": ["java"]'* ]]
  [ "$(phase "$output" 13 applicable)" = "True" ]
}

@test "spec-contract change runs build and contract phases" {
  full_project
  run applicability pull_request "api.md"
  [ "$status" -eq 0 ]
  [ "$(phase "$output" 05 applicable)" = "True" ]
  [ "$(phase "$output" 08 applicable)" = "True" ]
  [ "$(phase "$output" 06 applicable)" = "False" ]
}

@test "before M01, Maven and Compose phases are not-applicable with project-state reasons" {
  run applicability pull_request ".github/workflows/ci.yml"
  [ "$status" -eq 0 ]
  for p in 05 06 07 08 09 12 13; do [ "$(phase "$output" "$p" reason)" = "no-maven-project" ]; done
  for p in 14 15; do [ "$(phase "$output" "$p" reason)" = "no-compose-stack" ]; done
  for p in 04 10 11; do [ "$(phase "$output" "$p" applicable)" = "True" ]; done
}

@test "phases switch on one at a time as their capability markers appear" {
  touch "$BATS_TEST_TMPDIR/pom.xml" "$BATS_TEST_TMPDIR/docker-compose.yml"
  run applicability pull_request ".github/workflows/ci.yml"
  [ "$status" -eq 0 ]
  for p in 05 06 07 09 13; do [ "$(phase "$output" "$p" applicable)" = "True" ]; done
  [ "$(phase "$output" 08 reason)" = "no-api-contract" ]
  [ "$(phase "$output" 12 reason)" = "no-container-images" ]
  [ "$(phase "$output" 14 reason)" = "no-smoke-harness" ]
  [ "$(phase "$output" 15 reason)" = "no-perf-harness" ]
  mkdir -p "$BATS_TEST_TMPDIR/infra/schema-evolve"
  touch "$BATS_TEST_TMPDIR/infra/schema-evolve/Dockerfile"
  run applicability pull_request ".github/workflows/ci.yml"
  [ "$(phase "$output" 12 applicable)" = "True" ]
}

@test "removing a capability marker that exists on the merge base fails Phase 1" {
  touch "$BATS_TEST_TMPDIR/pom.xml"
  run applicability pull_request "docker-compose.yml" $'pom.xml\ndocker-compose.yml'
  [ "$status" -eq 1 ]
  [[ "$output" == *"compose"* ]]
}

@test "removing the Kafka Connect image that exists on the merge base fails Phase 1" {
  full_project
  run applicability pull_request "infra/kafka-connect/Dockerfile" \
    $'pom.xml\ndocker-compose.yml\ninfra/kafka-connect/Dockerfile'
  [ "$status" -eq 1 ]
  [[ "$output" == *"connect_image"* ]]
}

@test "keeping every merge-base marker passes the one-way check" {
  full_project
  run applicability pull_request "README.md" $'pom.xml\ndocker-compose.yml\nscripts/ci/smoke.sh'
  [ "$status" -eq 0 ]
}

@test "push to main runs every phase except PR hygiene" {
  full_project
  run applicability push ""
  [ "$status" -eq 0 ]
  [ "$(phase "$output" 02 reason)" = "non-pr-event" ]
  for p in 01 03 04 05 06 07 08 09 10 11 12 13 14 15 16; do
    [ "$(phase "$output" "$p" applicable)" = "True" ]
  done
}

@test "writes run_NN and applicability to GITHUB_OUTPUT" {
  full_project
  export GITHUB_OUTPUT="$BATS_TEST_TMPDIR/out"
  run applicability pull_request "README.md"
  [ "$status" -eq 0 ]
  grep -qx 'run_03=true' "$GITHUB_OUTPUT"
  grep -qx 'run_05=false' "$GITHUB_OUTPUT"
  grep -q '^applicability={' "$GITHUB_OUTPUT"
}

@test "missing EVENT_NAME is an error" {
  run env -u EVENT_NAME "$CI_DIR/detect-state.sh"
  [ "$status" -eq 2 ]
}

@test "a rename out of a sensitive path is classified by both old and new paths" {
  full_project
  cd "$BATS_TEST_TMPDIR" && git init -q -b main r && cd r || return 1
  git config user.email ci@example.com && git config user.name ci
  mkdir -p .github/workflows && echo x >.github/workflows/ci.yml
  git add -A && git commit -qm base && base="$(git rev-parse HEAD)"
  mkdir -p docs && git mv .github/workflows/ci.yml docs/ci.md && git commit -qm rename
  run env EVENT_NAME=pull_request BASE_SHA="$base" HEAD_SHA="$(git rev-parse HEAD)" REPO_ROOT="$BATS_TEST_TMPDIR" "$CI_DIR/detect-state.sh"
  [ "$status" -eq 0 ]
  [[ "$output" == *'"ci"'* ]]
}
