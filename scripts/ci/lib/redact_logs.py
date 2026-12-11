"""Redact secrets from CI log/report files before they are uploaded as artifacts.

Mirrors the LogSanitizer rules (AGENTS.md section 4.2): Authorization headers,
Bearer tokens, JWTs, password/secret/token key-value pairs and JDBC credentials.
Files are rewritten in place. Directories are walked recursively.

Usage: redact_logs.py PATH [PATH ...]
"""

from __future__ import annotations

import os
import re
import sys

REDACTED = "[REDACTED]"
RULES: list[tuple[re.Pattern[str], str]] = [
    (re.compile(r"(?i)(authorization\s*[:=]\s*)(?:bearer|basic|webhooksecret)?\s*\S+"), rf"\1{REDACTED}"),
    (re.compile(r"(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+"), f"Bearer {REDACTED}"),
    (re.compile(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*"), REDACTED),
    (re.compile(r"(?i)(jdbc:[a-z0-9]+://)[^:/@\s]+:[^@\s]+@"), rf"\1{REDACTED}@"),
    (re.compile(r"(?i)([?&;](?:user|password)=)[^&;\s]+"), rf"\1{REDACTED}"),
    (
        re.compile(r"(?i)\b([A-Za-z0-9_.-]*(?:password|passwd|secret|token|api[_-]?key)[A-Za-z0-9_.-]*)(\"?\s*[:=]\s*\"?)[^\s\",;&]+"),
        rf"\1\2{REDACTED}",
    ),
]


def redact(text: str) -> str:
    for pattern, replacement in RULES:
        text = pattern.sub(replacement, text)
    return text


def iter_files(paths: list[str]):
    for path in paths:
        if os.path.isdir(path):
            for dirpath, _, names in os.walk(path):
                for name in names:
                    yield os.path.join(dirpath, name)
        elif os.path.isfile(path):
            yield path


def main(argv: list[str]) -> int:
    if not argv:
        print("usage: redact_logs.py PATH [PATH ...]", file=sys.stderr)
        return 2
    changed = 0
    for path in iter_files(argv):
        with open(path, "rb") as fh:
            raw = fh.read()
        if b"\0" in raw[:8192]:
            continue
        text = raw.decode("utf-8", errors="replace")
        clean = redact(text)
        if clean != text:
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(clean)
            changed += 1
    print(f"redact-logs: {changed} file(s) redacted")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
