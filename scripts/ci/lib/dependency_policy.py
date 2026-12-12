"""Enforce Trivy findings with exact, expiring dual-license exceptions.

Trivy's JSON license findings omit package versions. Join them to the package
inventory from the same target; missing or ambiguous versions fail closed.
"""

from __future__ import annotations

import datetime as dt
import json
import sys


def check(report: dict, policy: dict, today: dt.date) -> list[str]:
    if report.get("SchemaVersion") != 2 or not report.get("Results"):
        raise ValueError("Expected a nonempty Trivy schema version 2 report")
    results = report["Results"]
    versions: dict[tuple[str, str], set[str]] = {}
    for result in results:
        for package in result.get("Packages", []):
            versions.setdefault((result["Target"], package["Name"]), set()).add(package["Version"])
    exceptions = policy["exceptions"]
    for exception in exceptions:
        approved = dt.date.fromisoformat(exception["approved_at"])
        expires = dt.date.fromisoformat(exception["expired_at"])
        if not 0 < (expires - approved).days <= 90:
            raise ValueError("License exception must expire within 90 days")
        if not all(exception[key] for key in ("statement", "source", "packages", "version", "license", "paths")):
            raise ValueError("Incomplete license exception")

    failures = []
    for result in results:
        target = result["Target"]
        # Trivy has already applied --severity HIGH,CRITICAL and --ignore-unfixed.
        # Never suppress any remaining vulnerability, secret, or misconfiguration.
        for category in ("Vulnerabilities", "Secrets", "Misconfigurations"):
            if result.get(category):
                failures.append(f"{target}: {len(result[category])} {category} finding(s)")
        for finding in result.get("Licenses", []):
            name, package = finding["Name"], finding["PkgName"]
            allowed = any(
                exception["license"] == name
                and package in exception["packages"]
                and target in exception["paths"]
                and finding["FilePath"] == target
                and versions.get((target, package)) == {exception["version"]}
                and dt.date.fromisoformat(exception["approved_at"]) <= today
                < dt.date.fromisoformat(exception["expired_at"])
                for exception in exceptions
            )
            if allowed:
                print(f"Approved alternative license: {target}: {package}: {name}")
            else:
                failures.append(f"{target}: blocked license for {package}: {name}")
    return failures


def main() -> int:
    try:
        with open(sys.argv[1], encoding="utf-8") as file:
            report = json.load(file)
        with open(sys.argv[2], encoding="utf-8") as file:
            policy = json.load(file)
        failures = check(report, policy, dt.datetime.now(dt.timezone.utc).date())
    except (OSError, ValueError, KeyError, TypeError, IndexError) as error:
        print(f"Dependency policy failed: invalid report or policy ({type(error).__name__})")
        return 1
    for failure in failures:
        print(failure)
    print("Dependency policy FAILED" if failures else "Dependency policy passed")
    return int(bool(failures))


if __name__ == "__main__":
    sys.exit(main())
