"""Stack health evaluation for the running Compose stack (plan.md M02.3).

Reads the sectioned report that scripts/ci/stack-health.sh collects from inside the
cdc-net network and checks the HA streaming layer:

  * ZooKeeper quorum has 3 members: exactly one leader and two followers.
  * 3 Kafka brokers (ids 1, 2, 3) are registered and answer requests.
  * Every partition of __consumer_offsets has an in-sync replica set of 3.
  * Schema Registry GET /subjects returns HTTP 200.

Report format: lines "=== <section>" start a section; the lines that follow, up to the
next header, are that section's raw tool output. Sections: zookeeper-1..3, brokers,
consumer-offsets, schema-registry.

Usage: stack_health.py REPORT_FILE   (exit 0 healthy, 1 unhealthy, 2 malformed report)
"""

from __future__ import annotations

import re
import sys

ZOOKEEPER_NODES = ("zookeeper-1", "zookeeper-2", "zookeeper-3")
EXPECTED_BROKERS = frozenset({1, 2, 3})
REQUIRED_SECTIONS = (*ZOOKEEPER_NODES, "brokers", "consumer-offsets", "schema-registry")
EXPECTED_ISR = 3

HEADER_RE = re.compile(r"^=== (\S+)\s*$")
MODE_RE = re.compile(r"^Mode: (\w+)\s*$", re.MULTILINE)
BROKER_RE = re.compile(r"\(id: (\d+) rack: ")
PARTITION_RE = re.compile(r"\bPartition: (\d+)\b.*\bIsr: ([\d,]*)")


class MalformedReport(ValueError):
    """The report is missing a section the checks need."""


def parse_sections(text: str) -> dict[str, str]:
    sections: dict[str, list[str]] = {}
    current: list[str] | None = None
    for line in text.splitlines():
        header = HEADER_RE.match(line)
        if header:
            current = sections.setdefault(header.group(1), [])
        elif current is not None:
            current.append(line)
    missing = [name for name in REQUIRED_SECTIONS if name not in sections]
    if missing:
        raise MalformedReport("report is missing section(s): " + ", ".join(missing))
    return {name: "\n".join(lines) for name, lines in sections.items()}


def check_quorum(sections: dict[str, str]) -> list[str]:
    errors: list[str] = []
    modes: dict[str, str] = {}
    for node in ZOOKEEPER_NODES:
        match = MODE_RE.search(sections[node])
        if match is None:
            errors.append(f"{node}: no quorum mode reported (node down or not serving)")
        else:
            modes[node] = match.group(1)
    leaders = sorted(n for n, m in modes.items() if m == "leader")
    followers = sorted(n for n, m in modes.items() if m == "follower")
    if not errors and (len(leaders) != 1 or len(followers) != 2):
        errors.append(
            "ZooKeeper quorum must be 1 leader + 2 followers, got "
            + ", ".join(f"{n}={modes[n]}" for n in ZOOKEEPER_NODES)
        )
    return errors


def check_brokers(sections: dict[str, str]) -> list[str]:
    found = {int(broker_id) for broker_id in BROKER_RE.findall(sections["brokers"])}
    if found != EXPECTED_BROKERS:
        missing = sorted(EXPECTED_BROKERS - found)
        unexpected = sorted(found - EXPECTED_BROKERS)
        detail = f"registered {sorted(found)}"
        if missing:
            detail += f", missing {missing}"
        if unexpected:
            detail += f", unexpected {unexpected}"
        return [f"expected brokers {sorted(EXPECTED_BROKERS)}: {detail}"]
    return []


def check_consumer_offsets(sections: dict[str, str]) -> list[str]:
    partitions = PARTITION_RE.findall(sections["consumer-offsets"])
    if not partitions:
        return ["__consumer_offsets: topic not found or not described"]
    short = sorted(
        (int(number), isr) for number, isr in partitions if len([r for r in isr.split(",") if r]) != EXPECTED_ISR
    )
    if short:
        sample = ", ".join(f"{n} (Isr: {isr or 'none'})" for n, isr in short[:5])
        return [f"__consumer_offsets: {len(short)} of {len(partitions)} partition(s) without ISR 3: {sample}"]
    return []


def check_schema_registry(sections: dict[str, str]) -> list[str]:
    status = sections["schema-registry"].strip()
    if status != "200":
        return [f"schema-registry: GET /subjects returned {status or 'nothing'}, expected 200"]
    return []


CHECKS = (
    ("ZooKeeper quorum has 3 members", check_quorum),
    ("3 Kafka brokers registered", check_brokers),
    ("__consumer_offsets has ISR 3 on every partition", check_consumer_offsets),
    ("Schema Registry /subjects returns 200", check_schema_registry),
)


def evaluate(text: str) -> tuple[list[str], list[str]]:
    """Return (report lines, errors) for one collected report."""
    sections = parse_sections(text)
    lines: list[str] = []
    errors: list[str] = []
    for title, check in CHECKS:
        found = check(sections)
        lines.append(f"{'FAIL' if found else 'PASS'}  {title}")
        lines.extend(f"      - {error}" for error in found)
        errors.extend(found)
    return lines, errors


def main(argv: list[str]) -> int:
    if len(argv) != 2:
        print("usage: stack_health.py REPORT_FILE", file=sys.stderr)
        return 2
    with open(argv[1], encoding="utf-8") as handle:
        text = handle.read()
    try:
        lines, errors = evaluate(text)
    except MalformedReport as exc:
        print(f"stack-health: {exc}", file=sys.stderr)
        return 2
    print("\n".join(lines))
    print("Stack health FAILED." if errors else "Stack health passed.")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
