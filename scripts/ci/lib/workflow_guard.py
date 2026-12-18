"""Phase 3 - Workflow integrity guard.

Enforces .github/ci-cd-rules.md section 5 on every file in .github/workflows/,
and the 16-job structure of section 4.3 on ci.yml. When pom.xml exists it also
rejects lowered JaCoCo / SpotBugs thresholds (section 5.1).

Usage: workflow_guard.py [REPO_ROOT]
"""

from __future__ import annotations

import glob
import os
import re
import sys

import yaml

SHA_PIN_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+@[0-9a-f]{40}$")
DOCKER_PIN_RE = re.compile(r"^docker://[^@\s]+@sha256:[0-9a-f]{64}$")
SKIP_FLAG_RE = re.compile(
    r"-D(?:skipTests|maven\.test\.skip|spotbugs\.skip|jacoco\.skip|checkstyle\.skip|spotless\.check\.skip)\b"
)
UNTRUSTED_EXPR_RE = re.compile(r"\$\{\{\s*github\.(?:event\.|head_ref)")

# Section 4.3: job id -> (exact name, timeout-minutes from section 4, needs)
PHASE_JOBS: dict[str, tuple[str, int, set[str]]] = {
    "phase-01-detect": ("Phase 1 / Detect project state", 5, set()),
    "phase-02-pr-hygiene": ("Phase 2 / PR hygiene", 5, {"phase-01-detect"}),
    "phase-03-repo-guards": ("Phase 3 / Repo guards (PII, secrets, workflows)", 10, {"phase-01-detect"}),
    "phase-04-format": ("Phase 4 / Format and style", 10, {"phase-01-detect", "phase-03-repo-guards"}),
    "phase-05-build": ("Phase 5 / Build and compile", 15, {"phase-01-detect", "phase-04-format"}),
    "phase-06-unit": ("Phase 6 / Unit tests", 15, {"phase-01-detect", "phase-05-build"}),
    "phase-07-integration": ("Phase 7 / Integration tests", 30, {"phase-01-detect", "phase-06-unit"}),
    "phase-08-contract": ("Phase 8 / Contract / OpenAPI and Avro schema check", 20, {"phase-01-detect", "phase-05-build"}),
    "phase-09-static-analysis": ("Phase 9 / Static analysis (SpotBugs + FindSecBugs)", 15, {"phase-01-detect", "phase-05-build"}),
    "phase-10-codeql": ("Phase 10 / CodeQL (SAST)", 30, {"phase-01-detect", "phase-05-build"}),
    "phase-11-dependencies": ("Phase 11 / Dependency vulnerabilities", 10, {"phase-01-detect", "phase-05-build"}),
    "phase-12-container": ("Phase 12 / Container build and image scan", 25, {"phase-01-detect", "phase-05-build"}),
    "phase-13-coverage": ("Phase 13 / Coverage gate", 10, {"phase-01-detect", "phase-07-integration"}),
    "phase-14-smoke": ("Phase 14 / Smoke test", 25, {"phase-01-detect", "phase-12-container"}),
    "phase-15-performance": ("Phase 15 / Performance test", 20, {"phase-01-detect", "phase-14-smoke"}),
    "phase-16-ci-gate": ("Phase 16 / CI gate", 5, set()),
}
NIGHTLY_JOBS = {"nightly-experiments", "nightly-tls-smoke"}
# Section 6: the only job that opens the ci-nightly-failure issue, after every other job of a scheduled run.
ISSUE_JOB = "nightly-failure-issue"
OPTIONAL_JOBS = NIGHTLY_JOBS | {ISSUE_JOB}
# The only job that fills and saves the Maven cache (section 4.4).
# The runner's own Maven rejects artifacts that the wrapper's Maven cached and downloads them again.
RUNNER_MAVEN_RE = re.compile(r"(?:^|[\s;&|(])mvn\s", re.M)
CACHE_WRITER = "phase-04-format"
CACHE_KEY_FILES = "${{ env.MAVEN_CACHE_KEY_FILES }}"
# Elevated permissions allowed per job (section 5.3); everything else must be read/none.
ELEVATED: dict[str, dict[str, str]] = {
    "phase-02-pr-hygiene": {"pull-requests": "read"},
    "phase-10-codeql": {"security-events": "write", "actions": "read"},
    "phase-11-dependencies": {"pull-requests": "read"},
    ISSUE_JOB: {"issues": "write"},
}


def triggers(doc: dict) -> dict:
    on = doc.get("on", doc.get(True))  # PyYAML (YAML 1.1) parses the key `on` as True
    if isinstance(on, str):
        return {on: None}
    if isinstance(on, list):
        return {k: None for k in on}
    return on or {}


def iter_runs(job: dict):
    for step in job.get("steps") or []:
        if isinstance(step, dict) and "run" in step:
            yield step, str(step["run"])


def check_permissions(where: str, perms, allowed_extra: dict[str, str]) -> list[str]:
    errors: list[str] = []
    if perms is None:
        return errors
    if isinstance(perms, str):
        return [f"{where}: permissions must be a mapping, not '{perms}'"]
    for scope, level in perms.items():
        if level == "none" or (scope == "contents" and level == "read"):
            continue
        granted = allowed_extra.get(scope)
        if granted == level or (level == "read" and granted == "write"):
            continue
        errors.append(f"{where}: permission '{scope}: {level}' is not allowed here (section 5.3)")
    return errors


def check_generic(path: str, doc: dict) -> list[str]:
    errors: list[str] = []
    on = triggers(doc)
    for forbidden in ("pull_request_target", "workflow_run"):
        if forbidden in on:
            errors.append(f"{path}: trigger '{forbidden}' is prohibited (section 5.1)")
    if doc.get("permissions") != {"contents": "read"}:
        errors.append(f"{path}: workflow-level permissions must be exactly 'contents: read' (section 5.3)")

    for job_id, job in (doc.get("jobs") or {}).items():
        where = f"{path}:{job_id}"
        if job.get("continue-on-error") not in (None, False):
            errors.append(f"{where}: continue-on-error is prohibited")
        if str(job.get("if", "")).strip() in ("false", "${{ false }}"):
            errors.append(f"{where}: 'if: false' is prohibited")
        errors.extend(check_permissions(where, job.get("permissions"), ELEVATED.get(job_id, {})))
        if job_id in PHASE_JOBS and "timeout-minutes" not in job:
            errors.append(f"{where}: timeout-minutes is required")
        uses = job.get("uses")
        if uses and not (uses.startswith("./") or SHA_PIN_RE.match(uses)):
            errors.append(f"{where}: reusable workflow '{uses}' must be pinned to a 40-char SHA")
        for step in job.get("steps") or []:
            if not isinstance(step, dict):
                continue
            label = f"{where}:{step.get('name') or step.get('uses') or 'step'}"
            if step.get("continue-on-error") not in (None, False):
                errors.append(f"{label}: continue-on-error is prohibited")
            if str(step.get("if", "")).strip() in ("false", "${{ false }}"):
                errors.append(f"{label}: 'if: false' is prohibited")
            step_uses = step.get("uses")
            if step_uses and not (
                step_uses.startswith("./") or SHA_PIN_RE.match(step_uses) or DOCKER_PIN_RE.match(step_uses)
            ):
                errors.append(f"{label}: action '{step_uses}' must be pinned to a full 40-char commit SHA")
        for step, script in iter_runs(job):
            label = f"{where}:{step.get('name') or 'run'}"
            if UNTRUSTED_EXPR_RE.search(script):
                errors.append(f"{label}: untrusted github.event/head_ref expression inside run: (pass via env:)")
            if SKIP_FLAG_RE.search(script):
                flags = set(SKIP_FLAG_RE.findall(script))
                if not (job_id == "phase-05-build" and flags == {"-DskipTests"}):
                    errors.append(f"{label}: skip flag(s) {sorted(flags)} are prohibited here (section 5.1)")
    return errors


def check_maven_cache(path: str, jobs: dict) -> list[str]:
    """A saved cache never changes, so a job that saves an incomplete one spoils it for all others."""
    errors: list[str] = []
    for job_id, job in jobs.items():
        if any(RUNNER_MAVEN_RE.search(script) for _, script in iter_runs(job)):
            errors.append(f"{path}:{job_id}: use ./mvnw, the runner's mvn cannot use the cache (section 4.4)")
        for step in job.get("steps") or []:
            options = step.get("with") or {}
            if options.get("cache") != "maven":
                continue
            where = f"{path}:{job_id}"
            if options.get("cache-dependency-path") != CACHE_KEY_FILES:
                errors.append(f"{where}: the Maven cache key must come from {CACHE_KEY_FILES} (section 4.4)")
            if job_id != CACHE_WRITER and options.get("cache-read-only") is not True:
                errors.append(f"{where}: only {CACHE_WRITER} may save the Maven cache (section 4.4)")
    return errors


def check_ci_structure(path: str, doc: dict) -> list[str]:
    jobs = doc.get("jobs") or {}
    errors = check_maven_cache(path, jobs)
    unknown = set(jobs) - set(PHASE_JOBS) - OPTIONAL_JOBS
    if unknown:
        errors.append(f"{path}: unexpected job(s) {sorted(unknown)}; ci.yml holds exactly the 16 phase jobs (section 4.3)")
    for job_id, (name, timeout, needs) in PHASE_JOBS.items():
        job = jobs.get(job_id)
        where = f"{path}:{job_id}"
        if job is None:
            errors.append(f"{where}: missing phase job")
            continue
        if job.get("name") != name:
            errors.append(f"{where}: name must be exactly '{name}'")
        if job.get("timeout-minutes") != timeout:
            errors.append(f"{where}: timeout-minutes must be {timeout}")
        if "permissions" not in job:
            errors.append(f"{where}: job-level permissions are required")
        job_needs = job.get("needs") or []
        job_needs = {job_needs} if isinstance(job_needs, str) else set(job_needs)
        condition = str(job.get("if", ""))
        number = job_id.split("-")[1]
        if job_id == "phase-16-ci-gate":
            expected = set(PHASE_JOBS) - {"phase-16-ci-gate"}
            if job_needs != expected:
                errors.append(f"{where}: needs must list exactly phases 1-15")
            if "always()" not in condition:
                errors.append(f"{where}: must run with if: always()")
        elif job_id != "phase-01-detect":
            if job_needs != needs:
                errors.append(f"{where}: needs must be {sorted(needs)}")
            if f"needs.phase-01-detect.outputs.run_{number}" not in condition:
                errors.append(f"{where}: if: must read needs.phase-01-detect.outputs.run_{number}")
            if "always()" in condition:
                errors.append(f"{where}: always() is only allowed on phase 16")
    for job_id in sorted(NIGHTLY_JOBS & set(jobs)):
        events = set(re.findall(r"github\.event_name == '(\w+)'", str(jobs[job_id].get("if", ""))))
        if events != {"schedule", "workflow_dispatch"}:
            errors.append(f"{path}:{job_id}: must run on schedule and workflow_dispatch only (section 6)")
    errors.extend(check_issue_job(path, jobs))
    return errors


def check_issue_job(path: str, jobs: dict) -> list[str]:
    """Section 6: a scheduled run that fails anywhere opens exactly one ci-nightly-failure issue."""
    where = f"{path}:{ISSUE_JOB}"
    job = jobs.get(ISSUE_JOB)
    if job is None:
        return [f"{where}: missing; a failed nightly run must open a ci-nightly-failure issue (section 6)"]
    errors: list[str] = []
    job_needs = job.get("needs") or []
    job_needs = {job_needs} if isinstance(job_needs, str) else set(job_needs)
    if job_needs != set(jobs) - {ISSUE_JOB}:
        errors.append(f"{where}: needs must list every other job of ci.yml (section 6)")
    condition = str(job.get("if", ""))
    events = set(re.findall(r"github\.event_name == '(\w+)'", condition))
    if events != {"schedule"}:
        errors.append(f"{where}: must run on schedule only (section 6)")
    if "always()" not in condition or "contains(needs.*.result, 'failure')" not in condition:
        errors.append(f"{where}: if: must be always() and check contains(needs.*.result, 'failure') (section 6)")
    if (job.get("permissions") or {}).get("issues") != "write":
        errors.append(f"{where}: needs permission 'issues: write' (section 6)")
    for other_id, other in jobs.items():
        if other_id == ISSUE_JOB:
            continue
        if any("gh issue create" in script for _, script in iter_runs(other)):
            errors.append(f"{path}:{other_id}: only {ISSUE_JOB} may open issues (section 6)")
    return errors


def check_pom(root: str) -> list[str]:
    pom = os.path.join(root, "pom.xml")
    if not os.path.isfile(pom):
        return []
    text = open(pom, encoding="utf-8").read()
    errors: list[str] = []
    for value in re.findall(r"<minimum>\s*(0?\.\d+)\s*</minimum>", text):
        if float(value) < 0.80:
            errors.append(f"pom.xml: JaCoCo minimum {value} is below 0.80 (section 5.1)")
    for value in re.findall(r"<threshold>\s*(\w+)\s*</threshold>", text):
        if value.lower() not in ("medium", "low"):
            errors.append(f"pom.xml: SpotBugs threshold '{value}' is weaker than Medium (section 5.1)")
    return errors


def main(argv: list[str]) -> int:
    root = argv[0] if argv else "."
    files = sorted(glob.glob(os.path.join(root, ".github", "workflows", "*.y*ml")))
    errors: list[str] = []
    if not files:
        errors.append(".github/workflows/ contains no workflow files")
    for path in files:
        rel = os.path.relpath(path, root)
        with open(path, encoding="utf-8") as fh:
            doc = yaml.safe_load(fh) or {}
        errors.extend(check_generic(rel, doc))
        if os.path.basename(path) == "ci.yml":
            errors.extend(check_ci_structure(rel, doc))
    if not any(os.path.basename(p) == "ci.yml" for p in files):
        errors.append(".github/workflows/ci.yml is missing (section 4.3)")
    errors.extend(check_pom(root))
    if errors:
        print("Workflow guard FAILED:")
        for error in errors:
            print(f"  - {error}")
        return 1
    print(f"Workflow guard passed ({len(files)} workflow file(s)).")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
