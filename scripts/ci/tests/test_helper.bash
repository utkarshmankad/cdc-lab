# Shared helpers for scripts/ci bats suites.
REPO_ROOT="$(cd "$BATS_TEST_DIRNAME/../../.." && pwd)"
CI_DIR="$REPO_ROOT/scripts/ci"

# needs_json PHASE=RESULT ...  -> toJSON(needs)-shaped document for phases 01..15.
# Unlisted phases default to "success".
needs_json() {
  python3 -I - "$@" <<'PY'
import json, sys
ids = {
    "01": "phase-01-detect", "02": "phase-02-pr-hygiene", "03": "phase-03-repo-guards",
    "04": "phase-04-format", "05": "phase-05-build", "06": "phase-06-unit",
    "07": "phase-07-integration", "08": "phase-08-contract", "09": "phase-09-static-analysis",
    "10": "phase-10-codeql", "11": "phase-11-dependencies", "12": "phase-12-container",
    "13": "phase-13-coverage", "14": "phase-14-smoke", "15": "phase-15-performance",
}
results = {k: "success" for k in ids}
for arg in sys.argv[1:]:
    phase, result = arg.split("=")
    if result == "absent":
        results.pop(phase)
    else:
        results[phase] = result
print(json.dumps({ids[k]: {"result": v, "outputs": {}} for k, v in results.items()}))
PY
}

# applicability EVENT CHANGED_FILES [BASE_FILES]  -> Phase 1 JSON for that change set.
# The head tree is $BATS_TEST_TMPDIR; BASE_FILES lists the merge-base tree (default: empty).
applicability() {
  EVENT_NAME="$1" CHANGED_FILES="$2" BASE_FILES="${3-}" REPO_ROOT="$BATS_TEST_TMPDIR" "$CI_DIR/detect-state.sh"
}

# Phases that Phase 1 skipped, as "NN=skipped" arguments for needs_json.
skipped_from() {
  python3 -I -c '
import json, sys
doc = json.loads(sys.argv[1])
print(" ".join(f"{k}=skipped" for k, v in doc["phases"].items() if not v["applicable"] and k != "16"))
' "$1"
}
