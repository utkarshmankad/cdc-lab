"""Phase 16 - CI gate.

Implements .github/ci-cd-rules.md section 2: passes only if Phase 1 succeeded
and every phase 2..15 either succeeded, or was skipped *and* Phase 1 marked it
not-applicable with an allowed reason.

Inputs (environment):
  NEEDS          toJSON(needs) of the Phase 16 job: {"phase-01-detect": {"result": ...}, ...}
  APPLICABILITY  Phase 1 `applicability` output (JSON); may be empty if Phase 1 failed
"""

from __future__ import annotations

import json
import os
import re
import sys

JOB_RE = re.compile(r"^phase-(\d{2})-[a-z0-9-]+$")
ALLOWED_REASONS = {
    "path-filter",
    "non-pr-event",
    # capability markers, .github/ci-cd-rules.md section 3.2
    "no-maven-project",
    "no-api-contract",
    "no-container-images",
    "no-compose-stack",
    "no-smoke-harness",
    "no-perf-harness",
}


def evaluate(needs: dict, applicability: dict | None) -> list[str]:
    """Return a list of failure messages (empty list = gate passes)."""
    failures: list[str] = []

    results: dict[str, str] = {}
    for job_id, info in needs.items():
        match = JOB_RE.match(job_id)
        if not match:
            failures.append(f"unexpected job in needs: {job_id}")
            continue
        results[match.group(1)] = (info or {}).get("result", "")

    expected = [f"{n:02d}" for n in range(1, 16)]
    missing = [p for p in expected if p not in results]
    if missing:
        failures.append(f"phase(s) missing from needs: {', '.join(missing)}")

    if results.get("01") != "success":
        failures.append(f"phase 01 must succeed (result: {results.get('01') or 'absent'})")
        return failures

    if not applicability or "phases" not in applicability:
        failures.append("phase 01 produced no applicability output")
        return failures

    event = applicability.get("event", "")
    phases = applicability["phases"]
    for phase in expected[1:]:
        result = results.get(phase)
        if result is None:
            continue
        if result == "success":
            continue
        decision = phases.get(phase, {})
        reason = decision.get("reason")
        if result == "skipped" and not decision.get("applicable", True) and reason in ALLOWED_REASONS:
            if reason == "path-filter" and event != "pull_request":
                failures.append(f"phase {phase}: path-filter skip is only valid on pull_request")
            elif reason == "non-pr-event" and (phase != "02" or event == "pull_request"):
                failures.append(f"phase {phase}: non-pr-event skip is only valid for phase 02 outside PRs")
            continue
        if result == "skipped":
            failures.append(f"phase {phase}: unexpected skip (phase 01 marked it applicable)")
        else:
            failures.append(f"phase {phase}: result '{result}'")
    return failures


def main() -> int:
    try:
        needs = json.loads(os.environ.get("NEEDS") or "{}")
    except json.JSONDecodeError as exc:
        print(f"ci-gate: NEEDS is not valid JSON: {exc}", file=sys.stderr)
        return 1
    raw = os.environ.get("APPLICABILITY") or ""
    try:
        applicability = json.loads(raw) if raw.strip() else None
    except json.JSONDecodeError:
        applicability = None

    failures = evaluate(needs, applicability)
    for job_id in sorted(needs):
        print(f"{job_id}: {(needs[job_id] or {}).get('result', '')}")
    if failures:
        print("\nCI gate FAILED:")
        for failure in failures:
            print(f"  - {failure}")
        return 1
    print("\nCI gate passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
