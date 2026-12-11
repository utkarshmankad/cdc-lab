"""Phase 3 - PII guard.

Scans every tracked text file for e-mail addresses, phone numbers and payment
card numbers (Luhn-valid). Synthetic e-mail domains example.com / example.org
(and their subdomains) are allowed, per .github/ci-cd-rules.md Phase 3.

A single line may be exempted with the marker `pii-guard: allow` plus a reason;
every exemption is printed so reviewers see it.

Usage: pii_guard.py [FILE ...]   (default: all files from `git ls-files`)
"""

from __future__ import annotations

import re
import subprocess
import sys

EMAIL_RE = re.compile(r"(?<![\w.+-])[A-Za-z0-9._%+-]+@(?P<domain>[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*\.[A-Za-z]{2,})\b")
PHONE_RE = re.compile(r"(?<![\w.+])(?:\+\d{1,3}[ .-]?)?\(?\d{3}\)?[ .-]\d{3}[ .-]\d{4}(?![\w.])")
CARD_RE = re.compile(r"(?<![\w-])(?:\d[ -]?){12,18}\d(?![\w-])")
ALLOWED_EMAIL_DOMAINS = ("example.com", "example.org")
ALLOW_MARKER = "pii-guard: allow"


def luhn_ok(digits: str) -> bool:
    total = 0
    for idx, char in enumerate(reversed(digits)):
        value = int(char)
        if idx % 2 == 1:
            value *= 2
            if value > 9:
                value -= 9
        total += value
    return total % 10 == 0


def email_allowed(domain: str) -> bool:
    domain = domain.lower()
    return any(domain == d or domain.endswith("." + d) for d in ALLOWED_EMAIL_DOMAINS)


def scan_line(line: str) -> list[str]:
    findings: list[str] = []
    for match in EMAIL_RE.finditer(line):
        if not email_allowed(match.group("domain")):
            findings.append("e-mail address")
    if PHONE_RE.search(line):
        findings.append("phone number")
    for match in CARD_RE.finditer(line):
        digits = re.sub(r"[ -]", "", match.group(0))
        if 13 <= len(digits) <= 19 and luhn_ok(digits):
            findings.append("payment card number")
    return findings


def tracked_files() -> list[str]:
    out = subprocess.run(["git", "ls-files", "-z"], check=True, capture_output=True).stdout
    return [p for p in out.decode("utf-8").split("\0") if p]


def main(argv: list[str]) -> int:
    files = argv or tracked_files()
    failures = 0
    for path in files:
        try:
            with open(path, "rb") as fh:
                raw = fh.read()
        except (FileNotFoundError, IsADirectoryError):
            continue
        if b"\0" in raw[:8192]:
            continue  # binary
        text = raw.decode("utf-8", errors="replace")
        for lineno, line in enumerate(text.splitlines(), start=1):
            findings = scan_line(line)
            if not findings:
                continue
            if ALLOW_MARKER in line:
                print(f"{path}:{lineno}: allowed by marker ({', '.join(findings)})")
                continue
            failures += 1
            # Never echo the matched value itself.
            print(f"{path}:{lineno}: possible PII: {', '.join(sorted(set(findings)))}")
    if failures:
        print(f"\nPII guard FAILED: {failures} line(s). Use synthetic data (example.com / example.org).")
        return 1
    print("PII guard passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
