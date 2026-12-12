#!/usr/bin/env bats
# stack-health.sh / lib/stack_health.py against reports recorded from the real M02 stack:
#   healthy.txt         all services up
#   broker-down.txt     after `docker kill kafka-2`
#   zookeeper-down.txt  after `docker kill zookeeper-1`

# shellcheck disable=SC2016 # sed scripts are single-quoted on purpose ($ is a sed address)
load test_helper
bats_require_minimum_version 1.5.0

FIXTURES="$BATS_TEST_DIRNAME/fixtures/stack-health"

evaluate() { python3 -I "$CI_DIR/lib/stack_health.py" "$1"; }

# variant SED_EXPRESSION -> path of a copy of healthy.txt edited with sed
variant() {
  sed -E "$1" "$FIXTURES/healthy.txt" >"$BATS_TEST_TMPDIR/report.txt"
  echo "$BATS_TEST_TMPDIR/report.txt"
}

@test "a healthy recorded stack passes every check" {
  run evaluate "$FIXTURES/healthy.txt"
  [ "$status" -eq 0 ]
  [ "$(grep -c '^PASS' <<<"$output")" -eq 4 ]
  [[ "$output" == *"Stack health passed."* ]]
}

@test "a killed broker fails the broker and __consumer_offsets ISR checks" {
  run evaluate "$FIXTURES/broker-down.txt"
  [ "$status" -eq 1 ]
  [[ "$output" == *"registered [1, 3], missing [2]"* ]]
  [[ "$output" == *"50 of 50 partition(s) without ISR 3"* ]]
  [[ "$output" == *"PASS  ZooKeeper quorum has 3 members"* ]]
}

@test "a killed ZooKeeper node fails the quorum check" {
  run evaluate "$FIXTURES/zookeeper-down.txt"
  [ "$status" -eq 1 ]
  [[ "$output" == *"zookeeper-1: no quorum mode reported"* ]]
  [[ "$output" == *"PASS  3 Kafka brokers registered"* ]]
}

@test "a quorum without exactly one leader fails" {
  run evaluate "$(variant 's/^Mode: leader$/Mode: follower/')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"must be 1 leader + 2 followers"* ]]
}

@test "a standalone ZooKeeper node fails" {
  run evaluate "$(variant 's/^Mode: leader$/Mode: standalone/')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"=standalone"* ]]
}

@test "an unexpected broker id fails" {
  run evaluate "$(variant 's/\(id: 3 rack/(id: 4 rack/')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"missing [3], unexpected [4]"* ]]
}

@test "a single partition with a shrunken ISR fails" {
  run evaluate "$(variant '/Partition: 7[[:space:]]/s/Isr: [0-9,]+/Isr: 2,1/')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"1 of 50 partition(s) without ISR 3: 7 (Isr: 2,1)"* ]]
}

@test "a missing __consumer_offsets topic fails" {
  run evaluate "$(variant '/Topic: __consumer_offsets/d')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"__consumer_offsets: topic not found"* ]]
}

@test "a Schema Registry error status fails" {
  run evaluate "$(variant '$s/^200$/503/')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"GET /subjects returned 503, expected 200"* ]]
}

@test "a report missing a section is malformed" {
  run evaluate "$(variant '/^=== schema-registry$/,$d')"
  [ "$status" -eq 2 ]
  [[ "$output" == *"missing section(s): schema-registry"* ]]
}

@test "the evaluator rejects a wrong argument count" {
  run python3 -I "$CI_DIR/lib/stack_health.py"
  [ "$status" -eq 2 ]
  [[ "$output" == *"usage:"* ]]
}

@test "the wrapper evaluates a saved report from STACK_HEALTH_REPORT" {
  STACK_HEALTH_REPORT="$FIXTURES/broker-down.txt" run "$CI_DIR/stack-health.sh"
  [ "$status" -eq 1 ]
  [[ "$output" == *"Stack health FAILED."* ]]
}

@test "the wrapper fails clearly when the stack is not running" {
  mkdir -p "$BATS_TEST_TMPDIR/bin"
  printf '#!/usr/bin/env bash\nexit 1\n' >"$BATS_TEST_TMPDIR/bin/docker"
  chmod +x "$BATS_TEST_TMPDIR/bin/docker"
  PATH="$BATS_TEST_TMPDIR/bin:$PATH" run "$CI_DIR/stack-health.sh"
  [ "$status" -eq 1 ]
  [[ "$output" == *"container kafka-1 not found"* ]]
}
