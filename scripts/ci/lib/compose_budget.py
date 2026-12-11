"""Phase 3 - Compose budget & HA topology guard.

Validates the rendered Compose model (all profiles) against AGENTS.md section 3.1
and .github/ci-cd-rules.md Phase 3:
  * every service declares a memory limit; the sum is <= 8,192 MiB
  * exactly 3 zookeeper-N, 3 kafka-N and 3 connect-N services
  * Kafka brokers: default.replication.factor=3, min.insync.replicas=2,
    unclean.leader.election.enable=false
  * every Java service sets -Xms, -Xmx, -XX:MaxMetaspaceSize, -XX:+ExitOnOutOfMemoryError

Input: JSON from `docker compose --profile '*' config --format json`
       on stdin, or the file named by COMPOSE_JSON_FILE.
"""

from __future__ import annotations

import json
import os
import re
import sys

CEILING_MIB = 8192
JAVA_SERVICE_RE = re.compile(
    r"^(zookeeper-\d+|kafka-\d+|connect-\d+|schema-registry|cdc-sink|control-plane-api|iceberg-rest|oauth2-server|traffic-generator)$"
)
JVM_ENV_RE = re.compile(r"(OPTS|OPTIONS)$")
REQUIRED_FLAGS = {
    "-Xms": re.compile(r"(?:^|\s)-Xms\d+[kmgKMG]?(?:\s|$)"),
    "-Xmx": re.compile(r"(?:^|\s)-Xmx\d+[kmgKMG]?(?:\s|$)"),
    "-XX:MaxMetaspaceSize": re.compile(r"(?:^|\s)-XX:MaxMetaspaceSize=\d+[kmgKMG]?(?:\s|$)"),
    "-XX:+ExitOnOutOfMemoryError": re.compile(r"(?:^|\s)-XX:\+ExitOnOutOfMemoryError(?:\s|$)"),
}
KAFKA_REQUIRED = {
    "KAFKA_DEFAULT_REPLICATION_FACTOR": "3",
    "KAFKA_MIN_INSYNC_REPLICAS": "2",
    "KAFKA_UNCLEAN_LEADER_ELECTION_ENABLE": "false",
}
UNITS = {"": 1, "b": 1, "k": 1024, "kb": 1024, "m": 1024**2, "mb": 1024**2, "g": 1024**3, "gb": 1024**3}


def to_bytes(value) -> int | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return int(value)
    match = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([a-zA-Z]*)\s*", str(value))
    if not match or match.group(2).lower() not in UNITS:
        return None
    return int(float(match.group(1)) * UNITS[match.group(2).lower()])


def env_map(service: dict) -> dict[str, str]:
    env = service.get("environment") or {}
    if isinstance(env, list):
        pairs = (item.split("=", 1) for item in env)
        return {p[0]: (p[1] if len(p) > 1 else "") for p in pairs}
    return {k: "" if v is None else str(v) for k, v in env.items()}


def evaluate(model: dict) -> list[str]:
    errors: list[str] = []
    services: dict = model.get("services") or {}
    total = 0
    for name, svc in sorted(services.items()):
        limit = to_bytes(svc.get("mem_limit"))
        if limit is None:
            limit = to_bytes(((svc.get("deploy") or {}).get("resources") or {}).get("limits", {}).get("memory"))
        if limit is None:
            errors.append(f"{name}: no memory limit (mem_limit)")
            continue
        total += limit
    total_mib = total / 1024**2
    if total_mib > CEILING_MIB:
        errors.append(f"sum of mem_limit is {total_mib:,.0f} MiB > {CEILING_MIB:,} MiB ceiling")

    for prefix in ("zookeeper", "kafka", "connect"):
        count = sum(1 for n in services if re.fullmatch(rf"{prefix}-\d+", n))
        if count != 3:
            errors.append(f"expected exactly 3 '{prefix}-N' services, found {count}")

    for name, svc in sorted(services.items()):
        env = env_map(svc)
        if re.fullmatch(r"kafka-\d+", name):
            for key, expected in KAFKA_REQUIRED.items():
                if env.get(key, "").strip().lower() != expected:
                    errors.append(f"{name}: {key} must be {expected}")
        if JAVA_SERVICE_RE.match(name):
            flags = " ".join(v for k, v in env.items() if JVM_ENV_RE.search(k))
            missing = [flag for flag, rx in REQUIRED_FLAGS.items() if not rx.search(flags)]
            if missing:
                errors.append(f"{name}: missing JVM flag(s) {', '.join(missing)}")
    print(f"Total configured mem_limit: {total_mib:,.0f} MiB across {len(services)} service(s)")
    return errors


def main() -> int:
    path = os.environ.get("COMPOSE_JSON_FILE")
    raw = open(path, encoding="utf-8").read() if path else sys.stdin.read()
    errors = evaluate(json.loads(raw))
    if errors:
        print("Compose budget FAILED:")
        for error in errors:
            print(f"  - {error}")
        return 1
    print("Compose budget passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
