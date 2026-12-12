"""Stack health evaluation for the running Compose stack (plan.md M02.3 and M03.5).

Reads the sectioned report that scripts/ci/stack-health.sh collects from inside the
cdc-net network and checks the HA streaming layer and the CDC source:

  * ZooKeeper quorum has 3 members: exactly one leader and two followers.
  * 3 Kafka brokers (ids 1, 2, 3) are registered and answer requests.
  * Every partition of __consumer_offsets has an in-sync replica set of 3.
  * Schema Registry GET /subjects returns HTTP 200.
  * The Kafka Connect group cdc-connect-cluster is Stable with exactly the 3 workers
    connect-1, connect-2 and connect-3 (client.id) as members.
  * Every worker lists the Debezium PostgreSQL connector plugin.
  * postgres-source accepts a logical-replication connection from debezium_replicator over
    cdc-net, runs with wal_level=logical, and publishes exactly the 6 captured tables in
    cdc_retail_pub.

Report format: lines "=== <section>" start a section; the lines that follow, up to the
next header, are that section's raw tool output. Sections: zookeeper-1..3, brokers,
consumer-offsets, schema-registry, connect-group, connect-1..3-plugins, postgres-source.

Usage: stack_health.py REPORT_FILE   (exit 0 healthy, 1 unhealthy, 2 malformed report)
"""

from __future__ import annotations

import json
import re
import sys

ZOOKEEPER_NODES = ("zookeeper-1", "zookeeper-2", "zookeeper-3")
EXPECTED_BROKERS = frozenset({1, 2, 3})
CONNECT_WORKERS = ("connect-1", "connect-2", "connect-3")
CONNECT_GROUP = "cdc-connect-cluster"
DEBEZIUM_PLUGIN = "io.debezium.connector.postgresql.PostgresConnector"
SOURCE_DATABASE = "retail"
PUBLISHED_TABLES = "cdc_heartbeat,debezium_signal,order_items,orders,price_changes,products"
REQUIRED_SECTIONS = (
    *ZOOKEEPER_NODES,
    "brokers",
    "consumer-offsets",
    "schema-registry",
    "connect-group",
    *(f"{worker}-plugins" for worker in CONNECT_WORKERS),
    "postgres-source",
)
EXPECTED_ISR = 3

HEADER_RE = re.compile(r"^=== (\S+)\s*$")
MODE_RE = re.compile(r"^Mode: (\w+)\s*$", re.MULTILINE)
BROKER_RE = re.compile(r"\(id: (\d+) rack: ")
PARTITION_RE = re.compile(r"\bPartition: (\d+)\b.*\bIsr: ([\d,]*)")
GROUP_RE = re.compile(r"^group=(\S*) error=(-?\d+) state=(\S*) protocol_type=(\S*)$", re.MULTILINE)
MEMBER_RE = re.compile(r"^member client_id=(\S*) host=", re.MULTILINE)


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


def check_connect_group(sections: dict[str, str]) -> list[str]:
    text = sections["connect-group"]
    group = GROUP_RE.search(text)
    if group is None:
        return [f"{CONNECT_GROUP}: group not described ({text.strip().splitlines()[0] if text.strip() else 'no output'})"]
    group_id, error, state, protocol_type = group.groups()
    errors: list[str] = []
    if group_id != CONNECT_GROUP or error != "0":
        errors.append(f"{CONNECT_GROUP}: describe returned group '{group_id}' with error {error}")
    if protocol_type != "connect" or state != "Stable":
        errors.append(f"{CONNECT_GROUP}: expected a Stable connect group, got state={state or 'none'} type={protocol_type or 'none'}")
    members = sorted(MEMBER_RE.findall(text))
    if members != list(CONNECT_WORKERS):
        errors.append(f"{CONNECT_GROUP}: expected members {list(CONNECT_WORKERS)}, got {members}")
    return errors


def check_connect_plugins(sections: dict[str, str]) -> list[str]:
    errors: list[str] = []
    for worker in CONNECT_WORKERS:
        text = sections[f"{worker}-plugins"].strip()
        try:
            plugins = json.loads(text)
            classes = {p.get("class") for p in plugins if isinstance(p, dict)}
        except (json.JSONDecodeError, TypeError, AttributeError):
            errors.append(f"{worker}: connector plugin list unavailable ({(text.splitlines() or ['no output'])[0][:120]})")
            continue
        if DEBEZIUM_PLUGIN not in classes:
            errors.append(f"{worker}: plugin {DEBEZIUM_PLUGIN} not installed")
    return errors


def check_source_database(sections: dict[str, str]) -> list[str]:
    values: dict[str, str] = {}
    for line in sections["postgres-source"].splitlines():
        key, sep, value = line.partition("=")
        if sep and key in {"identify_system", "wal_level", "replication_role", "publication"}:
            values.setdefault(key, value.strip())
    errors: list[str] = []
    identify = values.get("identify_system", "").split("|")
    if len(identify) != 4 or identify[3] != SOURCE_DATABASE:
        detail = sections["postgres-source"].strip().splitlines()
        errors.append(
            "postgres-source: no logical-replication connection as debezium_replicator"
            f" ({detail[0][:160] if detail else 'no output'})"
        )
        return errors
    if values.get("wal_level") != "logical":
        errors.append(f"postgres-source: wal_level is {values.get('wal_level', 'unknown')}, expected logical")
    if values.get("replication_role") != "true":
        errors.append("postgres-source: debezium_replicator lacks the REPLICATION attribute")
    if values.get("publication") != PUBLISHED_TABLES:
        errors.append(
            f"postgres-source: cdc_retail_pub publishes [{values.get('publication', '')}], expected [{PUBLISHED_TABLES}]"
        )
    return errors


CHECKS = (
    ("ZooKeeper quorum has 3 members", check_quorum),
    ("3 Kafka brokers registered", check_brokers),
    ("__consumer_offsets has ISR 3 on every partition", check_consumer_offsets),
    ("Schema Registry /subjects returns 200", check_schema_registry),
    ("3 Connect workers in group cdc-connect-cluster", check_connect_group),
    ("Debezium PostgreSQL plugin on every Connect worker", check_connect_plugins),
    ("postgres-source reachable with logical replication", check_source_database),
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
