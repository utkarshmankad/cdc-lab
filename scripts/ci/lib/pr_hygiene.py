"""Phase 2 - PR hygiene.

Implements the Phase 2 row of .github/ci-cd-rules.md section 4 and
branching.md sections 2 and 4.1.

Inputs (environment):
  PR_TITLE, PR_BODY, PR_NUMBER, HEAD_REF   from the pull_request event (passed via env:, never inlined)
  BASE_SHA, HEAD_SHA                       PR base/head commits (for the plan.md check)
"""

from __future__ import annotations

import os
import re
import subprocess
import sys

TITLE_RE = re.compile(r"^(feat|fix|test|refactor|docs|ci|chore)(\((m\d{2}|[a-z0-9-]+)\))?: .+")
BRANCH_RE = re.compile(
    r"^(?:feat/(?P<milestone>m\d{2})-[a-z0-9]+(?:-[a-z0-9]+)*"
    r"|(?P<prefix>fix|test|refactor|docs|ci|chore)/[a-z0-9]+(?:-[a-z0-9]+)*)$"
)
VERIFICATION_RE = re.compile(r"^#{1,6}\s*Verification\b[^\n]*\n(?P<body>.*?)(?=^#{1,6}\s|\Z)", re.M | re.S | re.I)
MILESTONE_HEADING_RE = re.compile(r"^(?P<level>#{2,4})\s+M(?P<num>\d{2})\b")
ANY_HEADING_RE = re.compile(r"^(?P<level>#{1,6})\s")
HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(?P<start>\d+)(?:,(?P<count>\d+))? @@")
DONE_RE = re.compile(r"status\W*\s*done\b", re.I)
OPEN_BOX_RE = re.compile(r"^\s*[-*+] \[ \] (?P<item>.*)$", re.M)
DONE_BOX_RE = re.compile(r"^\s*[-*+] \[[xX]\] ", re.M)


def git(*args: str) -> str:
    return subprocess.run(["git", *args], check=True, capture_output=True, text=True).stdout


def milestone_section(plan_lines: list[str], milestone: str) -> tuple[int, int] | None:
    """Return the 1-based inclusive line range of the `## Mnn` section, or None.

    The section runs until the next heading of the same or a higher level (fewer `#`),
    so stage headings and appendices after a milestone are never part of it.
    """
    start = None
    start_level = 0
    in_fence = False
    for idx, line in enumerate(plan_lines, start=1):
        if line.lstrip().startswith("```"):
            in_fence = not in_fence
        if in_fence:
            continue
        if start is None:
            match = MILESTONE_HEADING_RE.match(line)
            if match and match.group("num") == milestone[1:]:
                start, start_level = idx, len(match.group("level"))
            continue
        heading = ANY_HEADING_RE.match(line)
        if heading and len(heading.group("level")) <= start_level:
            return start, idx - 1
    return (start, len(plan_lines)) if start is not None else None


def check_plan(milestone: str, pr_number: str, base: str, head: str) -> list[str]:
    errors: list[str] = []
    merge_base = git("merge-base", base, head).strip()
    changed = git("diff", "--name-only", merge_base, head).splitlines()
    if "plan.md" not in changed:
        return [f"feat/{milestone}-* PR must update plan.md for milestone {milestone.upper()}"]

    plan_lines = git("show", f"{head}:plan.md").splitlines()
    section = milestone_section(plan_lines, milestone)
    if section is None:
        return [f"plan.md has no '## {milestone.upper()}' milestone heading"]
    first, last = section
    body = "\n".join(plan_lines[first - 1 : last])
    if not DONE_RE.search(body):
        errors.append(f"plan.md section {milestone.upper()} must set 'Status: DONE'")
    open_items = [m.group("item") for m in OPEN_BOX_RE.finditer(body)]
    if open_items:
        shown = "; ".join(item[:60] for item in open_items[:5])
        errors.append(
            f"plan.md section {milestone.upper()} has {len(open_items)} unticked checklist item(s); "
            f"tick every sub-milestone and 'Done when' box before DONE: {shown}"
        )
    elif not DONE_BOX_RE.search(body):
        errors.append(f"plan.md section {milestone.upper()} has no ticked checklist items ('- [x]')")
    if not re.search(rf"PR #{re.escape(pr_number)}\b", body):
        errors.append(f"plan.md section {milestone.upper()} must reference this PR as 'PR #{pr_number}'")

    created = subprocess.run(
        ["git", "cat-file", "-e", f"{merge_base}:plan.md"], capture_output=True
    ).returncode != 0
    if created:
        # Only the bootstrap milestone may create plan.md (branching.md section 0); it writes every section.
        if milestone != "m00":
            errors.append("plan.md does not exist on the base branch; only M00 may create it")
        return errors

    for line in git("diff", "-U0", merge_base, head, "--", "plan.md").splitlines():
        hunk = HUNK_RE.match(line)
        if not hunk:
            continue
        start = int(hunk.group("start"))
        count = int(hunk.group("count") or "1")
        lo, hi = (start, start + count - 1) if count else (start, start)
        if count == 0:  # pure deletion: git reports the line *before* the removed block
            inside = first - 1 <= start <= last
        else:
            inside = first <= lo and hi <= last
        if not inside:
            errors.append(
                f"plan.md change at new lines {lo}-{hi} is outside milestone {milestone.upper()} "
                f"(lines {first}-{last}); a milestone PR may only edit its own section"
            )
    return errors


def evaluate(title: str, body: str, ref: str, pr_number: str, base: str, head: str) -> list[str]:
    errors: list[str] = []
    if not TITLE_RE.match(title):
        errors.append(f"PR title is not a Conventional Commit: {title!r}")

    branch = BRANCH_RE.match(ref)
    if not branch:
        errors.append(f"branch name does not match branching.md section 2: {ref!r}")
    elif branch.group("milestone"):
        milestone = branch.group("milestone")
        if not title.startswith(f"feat({milestone}): "):
            errors.append(f"milestone branch requires a title starting with 'feat({milestone}): '")
        if pr_number and base and head:
            errors.extend(check_plan(milestone, pr_number, base, head))
        else:
            errors.append("PR_NUMBER, BASE_SHA and HEAD_SHA are required to check plan.md")
    else:
        prefix = branch.group("prefix")
        if not title.startswith(prefix):
            errors.append(f"branch prefix '{prefix}/' requires a '{prefix}' Conventional Commit title")

    section = VERIFICATION_RE.search(body or "")
    if not section or not section.group("body").strip():
        errors.append("PR body must contain a non-empty '## Verification' section")
    return errors


def main() -> int:
    errors = evaluate(
        os.environ.get("PR_TITLE", ""),
        os.environ.get("PR_BODY", ""),
        os.environ.get("HEAD_REF", ""),
        os.environ.get("PR_NUMBER", ""),
        os.environ.get("BASE_SHA", ""),
        os.environ.get("HEAD_SHA", ""),
    )
    if errors:
        print("PR hygiene FAILED:")
        for error in errors:
            print(f"  - {error}")
        return 1
    print("PR hygiene passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
