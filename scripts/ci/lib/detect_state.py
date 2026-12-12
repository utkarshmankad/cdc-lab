"""Phase 1 - Detect project state.

Classifies the change set (PR runs) and decides, per phase, whether it is
applicable. Implements .github/ci-cd-rules.md sections 1, 3.1, 3.2 and 3.3.

Inputs (environment):
  EVENT_NAME     github.event_name (pull_request, push, schedule, workflow_dispatch)
  BASE_SHA       PR base commit (pull_request only)
  HEAD_SHA       PR head commit (pull_request only)
  CHANGED_FILES  optional newline-separated override of the changed-file list
  BASE_FILES     optional newline-separated override of the merge-base file list
                 (used for the one-way marker check; default: `git ls-tree` of the merge base)
  REPO_ROOT      optional repository root (default: current directory)

Outputs:
  stdout                JSON document (see build_result)
  $GITHUB_OUTPUT        run_01..run_16=true|false, applicability=<json>, classes=<csv>
  $GITHUB_STEP_SUMMARY  Markdown table of the decision
"""

from __future__ import annotations

import fnmatch
import json
import os
import subprocess
import sys

CLASSES = ("docs", "spec-contract", "java", "infra", "scripts", "ci")
ALL = frozenset(CLASSES)

# Applicability matrix (ci-cd-rules.md section 3.3): phase -> classes that make it applicable.
MATRIX: dict[int, frozenset[str]] = {
    1: ALL,
    2: ALL,
    3: ALL,
    4: frozenset({"java", "infra", "scripts", "ci"}),
    5: frozenset({"spec-contract", "java", "infra", "scripts", "ci"}),
    6: frozenset({"java", "ci"}),
    7: frozenset({"java", "infra", "ci"}),
    8: frozenset({"spec-contract", "java", "infra", "ci"}),
    9: frozenset({"java", "ci"}),
    10: frozenset({"java", "ci"}),
    11: frozenset({"java", "infra", "ci"}),
    12: frozenset({"java", "infra", "scripts", "ci"}),
    13: frozenset({"java", "ci"}),
    14: frozenset({"java", "infra", "scripts", "ci"}),
    15: frozenset({"java", "infra", "scripts", "ci"}),
    16: ALL,
}

# Capability markers (section 3.2): phase -> ordered list of (predicate name, reason while absent).
MARKERS: dict[int, list[tuple[str, str]]] = {
    5: [("maven", "no-maven-project")],
    6: [("maven", "no-maven-project")],
    7: [("maven", "no-maven-project")],
    8: [("maven", "no-maven-project"), ("api_contract", "no-api-contract")],
    9: [("maven", "no-maven-project")],
    12: [("maven", "no-maven-project"), ("container_images", "no-container-images")],
    13: [("maven", "no-maven-project")],
    14: [("compose", "no-compose-stack"), ("smoke_harness", "no-smoke-harness")],
    15: [("compose", "no-compose-stack"), ("perf_harness", "no-perf-harness")],
}


def capabilities(files: set[str]) -> dict[str, bool]:
    """Evaluate every marker predicate against a set of repository-relative paths."""
    def has_dockerfile() -> bool:
        for path in files:
            parts = path.split("/")
            if len(parts) == 3 and parts[0] in ("modules", "infra") and parts[2] == "Dockerfile":
                return True
        return False

    return {
        "maven": "pom.xml" in files,
        "api_contract": "contracts/openapi.yaml" in files,
        "container_images": has_dockerfile(),
        "compose": "docker-compose.yml" in files,
        "smoke_harness": "scripts/ci/smoke.sh" in files,
        "perf_harness": "scripts/experiments/perf-flash-sale.sh" in files,
        # Not a phase marker: Phase 3 compose-budget requires connect-1..3 once this exists.
        # Listed here so the one-way check below forbids removing it again.
        "connect_image": "infra/kafka-connect/Dockerfile" in files,
    }


def tree_files(root: str) -> set[str]:
    """All files under root (relative paths), excluding .git."""
    found: set[str] = set()
    for dirpath, dirnames, names in os.walk(root):
        dirnames[:] = [d for d in dirnames if d != ".git"]
        for name in names:
            found.add(os.path.relpath(os.path.join(dirpath, name), root).replace(os.sep, "/"))
    return found


def regressed_markers(base: dict[str, bool], head: dict[str, bool]) -> list[str]:
    return sorted(name for name, present in base.items() if present and not head[name])


def classify(path: str) -> str:
    """Return the change class for one repository-relative path (section 3.1)."""
    name = path.strip().removeprefix("./")
    if name.startswith(".github/") or name.startswith("scripts/ci/"):
        return "ci"
    if name.startswith("scripts/experiments/"):
        return "scripts"
    if name == "pom.xml" or name.startswith(("modules/", ".mvn/")) or name.startswith("mvnw"):
        return "java"
    if (
        "/" not in name and fnmatch.fnmatch(name, "docker-compose*.yml")
    ) or name == ".env.example" or name.startswith("infra/"):
        return "infra"
    if name in ("api.md", "database.md") or name.startswith("contracts/"):
        return "spec-contract"
    if name.endswith(".md") or name.startswith("docs/") or name == "LICENSE":
        return "docs"
    return "java"  # fail-safe: unknown paths run the full pipeline


def git_lines(*args: str) -> list[str]:
    out = subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout
    return [line for line in out.splitlines() if line.strip()]


def merge_base_of(base: str, head: str) -> str:
    return git_lines("merge-base", base, head)[0]


def build_result(event: str, files: list[str] | None, root: str) -> dict:
    is_pr = event == "pull_request"
    classes = sorted({classify(f) for f in files}) if is_pr and files is not None else sorted(ALL)
    caps = capabilities(tree_files(root))

    phases: dict[str, dict] = {}
    for phase in range(1, 17):
        reason = None
        if phase == 2 and not is_pr:
            reason = "non-pr-event"
        elif is_pr and not (MATRIX[phase] & set(classes)):
            reason = "path-filter"
        else:
            for predicate, absent_reason in MARKERS.get(phase, []):
                if not caps[predicate]:
                    reason = absent_reason
                    break
        phases[f"{phase:02d}"] = {"applicable": reason is None, "reason": reason}

    return {
        "event": event,
        "classes": classes,
        "project": caps,
        "phases": phases,
    }


def main() -> int:
    event = os.environ.get("EVENT_NAME", "").strip()
    if not event:
        print("detect-state: EVENT_NAME is required", file=sys.stderr)
        return 2
    root = os.environ.get("REPO_ROOT", ".")

    files: list[str] | None = None
    base_files: list[str] | None = None
    if event == "pull_request":
        override = os.environ.get("CHANGED_FILES")
        base_override = os.environ.get("BASE_FILES")
        merge_base = None
        if override is None or base_override is None:
            base, head = os.environ.get("BASE_SHA", ""), os.environ.get("HEAD_SHA", "")
            if not base or not head:
                print("detect-state: BASE_SHA and HEAD_SHA are required for pull_request", file=sys.stderr)
                return 2
            merge_base = merge_base_of(base, head)
            head_sha = head
        files = (
            [f for f in override.splitlines() if f.strip()]
            if override is not None
            else git_lines("diff", "--name-only", "--no-renames", merge_base, head_sha)
        )
        base_files = (
            [f for f in base_override.splitlines() if f.strip()]
            if base_override is not None
            else git_lines("ls-tree", "-r", "--name-only", merge_base)
        )

    result = build_result(event, files, root)
    if base_files is not None:
        lost = regressed_markers(capabilities(set(base_files)), result["project"])
        if lost:
            print(
                "detect-state: capability marker(s) present on the merge base were removed: "
                + ", ".join(lost)
                + " (markers are one-way, .github/ci-cd-rules.md section 3.2)",
                file=sys.stderr,
            )
            return 1
    doc = json.dumps(result, sort_keys=True)
    print(doc)

    gh_output = os.environ.get("GITHUB_OUTPUT")
    if gh_output:
        with open(gh_output, "a", encoding="utf-8") as fh:
            for key, value in result["phases"].items():
                fh.write(f"run_{key}={'true' if value['applicable'] else 'false'}\n")
            fh.write(f"applicability={doc}\n")
            fh.write(f"classes={','.join(result['classes'])}\n")

    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as fh:
            fh.write(f"### Phase 1 - change classes: `{', '.join(result['classes']) or 'none'}`\n\n")
            fh.write("| Phase | Applicable | Reason |\n|---|---|---|\n")
            for key, value in result["phases"].items():
                mark = "yes" if value["applicable"] else "no"
                fh.write(f"| {key} | {mark} | {value['reason'] or ''} |\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
