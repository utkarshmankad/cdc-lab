#!/usr/bin/env bats
# stack-health.sh / lib/stack_health.py against reports recorded from the real M03 stack
# (M02 streaming layer + postgres-source + connect-1..3):
#   healthy.txt         all services up
#   broker-down.txt     after `docker kill kafka-2`
#   zookeeper-down.txt  after `docker kill zookeeper-1`
#   connect-down.txt    after `docker kill connect-1`
#   postgres-down.txt   after `docker stop postgres-source`
# plus lib/connect_group_probe.py against a fake broker (connect_group_probe_test.py).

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
  [ "$(grep -c '^PASS' <<<"$output")" -eq 7 ]
  [[ "$output" == *"Stack health passed."* ]]
}

@test "a killed broker fails the broker and __consumer_offsets ISR checks" {
  run evaluate "$FIXTURES/broker-down.txt"
  [ "$status" -eq 1 ]
  [[ "$output" == *"registered [1, 3], missing [2]"* ]]
  [[ "$output" == *"50 of 50 partition(s) without ISR 3"* ]]
  [[ "$output" == *"PASS  ZooKeeper quorum has 3 members"* ]]
  [[ "$output" == *"PASS  3 Connect workers in group cdc-connect-cluster"* ]]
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
  run evaluate "$(variant '/^=== schema-registry$/{n;s/^200$/503/;}')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"GET /subjects returned 503, expected 200"* ]]
}

@test "a report missing a section is malformed" {
  run evaluate "$(variant '/^=== schema-registry$/,$d')"
  [ "$status" -eq 2 ]
  [[ "$output" == *"missing section(s): schema-registry, connect-group"* ]]
}

@test "a report missing the postgres-source section is malformed" {
  run evaluate "$(variant '/^=== postgres-source$/,$d')"
  [ "$status" -eq 2 ]
  [[ "$output" == *"missing section(s): postgres-source"* ]]
}

@test "a killed Connect worker fails the group and plugin checks only" {
  run evaluate "$FIXTURES/connect-down.txt"
  [ "$status" -eq 1 ]
  [[ "$output" == *"expected members ['connect-1', 'connect-2', 'connect-3'], got ['connect-2', 'connect-3']"* ]]
  [[ "$output" == *"connect-1: connector plugin list unavailable"* ]]
  [ "$(grep -c '^FAIL' <<<"$output")" -eq 2 ]
}

@test "a stopped source database fails the source check only" {
  run evaluate "$FIXTURES/postgres-down.txt"
  [ "$status" -eq 1 ]
  [[ "$output" == *"no logical-replication connection as debezium_replicator"* ]]
  [ "$(grep -c '^FAIL' <<<"$output")" -eq 1 ]
}

@test "a rebalancing Connect group fails" {
  run evaluate "$(variant 's/state=Stable protocol_type=connect/state=PreparingRebalance protocol_type=connect/')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"expected a Stable connect group, got state=PreparingRebalance"* ]]
}

@test "an unexpected Connect group member fails" {
  run evaluate "$(variant 's/client_id=connect-3 /client_id=connect-4 /')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"got ['connect-1', 'connect-2', 'connect-4']"* ]]
}

@test "a failed group probe fails" {
  run evaluate "$(variant 's/^group=.*$/ERROR: kafka-1:9092: timed out/; /^member client_id=/d')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"cdc-connect-cluster: group not described (ERROR: kafka-1:9092: timed out)"* ]]
}

@test "a worker without the Debezium plugin fails" {
  run evaluate "$(variant '/^=== connect-2-plugins$/{n;s/io\.debezium\.connector\.postgresql\.PostgresConnector/org.example.Other/;}')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"connect-2: plugin io.debezium.connector.postgresql.PostgresConnector not installed"* ]]
}

@test "a source without logical WAL fails" {
  run evaluate "$(variant 's/^wal_level=logical$/wal_level=replica/')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"wal_level is replica, expected logical"* ]]
}

@test "a replicator without the REPLICATION attribute fails" {
  run evaluate "$(variant 's/^replication_role=true$/replication_role=false/')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"lacks the REPLICATION attribute"* ]]
}

@test "a publication that captures wal_ballast fails" {
  run evaluate "$(variant 's/^publication=(.*)$/publication=\1,wal_ballast/')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"cdc_retail_pub publishes ["*",wal_ballast], expected ["* ]]
}

@test "a replication connection to another database fails" {
  run evaluate "$(variant 's/^(identify_system=.*)\|retail$/\1|postgres/')"
  [ "$status" -eq 1 ]
  [[ "$output" == *"no logical-replication connection as debezium_replicator"* ]]
}

@test "the Connect group probe encodes and decodes the Kafka protocol" {
  run python3 -I "$CI_DIR/tests/connect_group_probe_test.py"
  [ "$status" -eq 0 ]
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

@test "the wrapper fails clearly without the replicator password" {
  # Isolated copy: its repository root has no .env to fall back on.
  mkdir -p "$BATS_TEST_TMPDIR/repo/scripts/ci" "$BATS_TEST_TMPDIR/bin"
  cp -R "$CI_DIR/stack-health.sh" "$CI_DIR/lib" "$BATS_TEST_TMPDIR/repo/scripts/ci/"
  printf '#!/usr/bin/env bash\necho image:pinned\n' >"$BATS_TEST_TMPDIR/bin/docker"
  chmod +x "$BATS_TEST_TMPDIR/bin/docker"
  CDC_SOURCE_DB_PASSWORD="" PATH="$BATS_TEST_TMPDIR/bin:$PATH" run "$BATS_TEST_TMPDIR/repo/scripts/ci/stack-health.sh"
  [ "$status" -eq 1 ]
  [[ "$output" == *"CDC_SOURCE_DB_PASSWORD is not set and not found in .env"* ]]
}
