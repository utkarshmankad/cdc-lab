#!/usr/bin/env bats
# Keep package/version/date-scoped license exceptions under Phase 4 regression tests.

load test_helper

@test "dependency license policy enforces exact scope and expiry" {
  run python3 -I "$CI_DIR/tests/dependency_policy_test.py"
  [ "$status" -eq 0 ]
}

@test "dependency license policy rejects malformed reports" {
  printf '{}\n' >"$BATS_TEST_TMPDIR/report.json"
  run python3 -I "$CI_DIR/lib/dependency_policy.py" "$BATS_TEST_TMPDIR/report.json" "$REPO_ROOT/config/dependency-license-exceptions.json"
  [ "$status" -eq 1 ]
  [[ "$output" == *"invalid report or policy"* ]]
}
