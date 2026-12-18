"""Full-stack Phase 14 acceptance checks. Run through scripts/ci/smoke.sh."""
import base64
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tarfile
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen
from uuid import uuid4

API = "http://127.0.0.1:8080/api/v1"
CLI_SHA256 = {
    "amd64": "b676268be4d39e4e41a904442c9796c9914e645cc085c7505f048f2c992b5eca",
    "arm64": "84e37891fcc45c887e30220f51a4914995cd8174139e87f8efd311ac83c956a7",
}
JOBS = Counter({"zookeeper": 3, "kafka": 3, "kafka-connect": 3})
JOBS.update("schema-registry cdc-sink control-plane-api postgres-exporter kafka-exporter "
            "minio minio-bucket prometheus alertmanager grafana".split())
CORE = set("schema-registry cdc-sink control-plane-api postgres-exporter kafka-exporter "
           "minio prometheus alertmanager grafana postgres-source postgres-control-plane "
           "oauth2-server iceberg-rest".split())
CORE.update(f"{name}-{n}" for name in ("kafka", "zookeeper", "connect") for n in range(1, 4))


def docker(*args, data=None, timeout=60, env=None):
    return subprocess.run(["docker", *args], input=data, check=True, timeout=timeout,
                          env=env, text=True, stdout=subprocess.PIPE).stdout.strip()


def memory_mib(value):
    used = value.split("/")[0].strip()
    match = re.fullmatch(r"(\d+(?:\.\d+)?)(B|KiB|MiB|GiB|TiB)", used)
    if not match:
        raise ValueError("invalid docker stats memory")
    return float(match[1]) * 1024 ** (("B", "KiB", "MiB", "GiB", "TiB").index(match[2]) - 2)


def check_resources(states, usage, expected=CORE):
    if set(states) != expected or set(usage) != expected:
        raise RuntimeError("incomplete health or memory sample")
    for name, (status, health, oom, restarts) in states.items():
        if oom or restarts or (status, health) != ("running", "healthy"):
            raise RuntimeError(f"{name}: {status}, {health}, OOM={oom}, restarts={restarts}")
    total = sum(map(memory_mib, usage.values()))
    if total > 8192:
        raise RuntimeError(f"memory budget exceeded: {total:.2f} MiB")
    print(f"{len(expected)} healthy services, no restarts or OOM kills, {total:.2f} MiB", flush=True)


def resources(expected=CORE):
    ids = docker("compose", "--profile", "load", "ps", "--all", "--quiet", *sorted(expected)).splitlines()
    if len(ids) != len(expected):
        raise RuntimeError(f"expected {len(expected)} running services")
    fmt = ('{{.Id}} {{index .Config.Labels "com.docker.compose.service"}} '
           '{{.State.Status}} {{.State.Health.Status}} {{.State.OOMKilled}} {{.RestartCount}}')
    states, names = {}, {}
    for line in docker("inspect", "--format", fmt, *ids).splitlines():
        cid, service, status, health, oom, restarts = line.split()
        names[cid] = service
        states[service] = (status, health, oom != "false", int(restarts))
    usage = {}
    for line in docker("stats", "--no-stream", "--no-trunc", "--format",
                       "{{.ID}} {{.MemUsage}}", *ids).splitlines():
        cid, memory = line.split(maxsplit=1)
        usage[names[cid]] = memory
    check_resources(states, usage, expected)


def request(url, auth=None, data=None, headers=None, expected=200, method=None):
    req = Request(url, data=data, headers=headers or {}, method=method)
    if auth:
        req.add_header("Authorization", auth)
    with urlopen(req, timeout=10) as response:
        if response.status != expected or response.url != url:
            raise RuntimeError(f"unexpected HTTP response at {url}")
        return json.load(response)


def bearer(role):
    form = urlencode({"grant_type": "client_credentials", "client_id": "cdc-" + role,
                      "client_secret": role + "-secret",  # Synthetic mock client, README step 4.
                      "scope": "cdc:read cdc:write" if role == "operator" else "cdc:read"})
    token = request("http://127.0.0.1:8085/default/token", data=form.encode(),
                    headers={"Host": "oauth2-server:8085"})["access_token"]
    return "Bearer " + token


def register():
    reader = bearer("reader")
    payload = Path("infra/kafka-connect/retail-source-request.json").read_bytes()
    response = request(API + "/sources", bearer("operator"), payload,
                       {"Content-Type": "application/json", "Idempotency-Key": "phase14-retail-source-v1"}, 201)
    if response["connectorName"] != "retail-pg-source":
        raise RuntimeError("unexpected source connector")
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            detail = request(API + "/sources/" + response["sourceId"], reader)
        except HTTPError as exc:
            if exc.code != 502:  # Connect may lack status during initial assignment.
                raise
        else:
            cluster = detail["connectCluster"]
            states = [task["state"] for task in cluster["tasks"]]
            if "FAILED" in states or cluster["connectorState"] == "FAILED":
                raise RuntimeError("source connector or task failed")
            if detail["status"] == cluster["connectorState"] == "RUNNING" and states == ["RUNNING"]:
                print("Operator registration and reader status verified", flush=True)
                return response["sourceId"]
        time.sleep(2)
    raise RuntimeError("source did not reach RUNNING")


def targets_up(targets):
    labels = [t["labels"] for t in targets]
    return (Counter(label["job"] for label in labels) == JOBS
            and len({(label["job"], label["instance"]) for label in labels}) == len(labels)
            and all(t["health"] == "up" for t in targets))


def observability(password):
    deadline = time.monotonic() + 90
    while True:
        result = request("http://127.0.0.1:9090/api/v1/targets?state=active")
        targets = result["data"]["activeTargets"]
        if result["status"] == "success" and targets_up(targets):
            break
        if time.monotonic() >= deadline:
            down = [t["labels"]["job"] for t in targets if t["health"] != "up"]
            raise RuntimeError(f"expected 19 UP targets, found {len(targets)}, unhealthy jobs {down}")
        time.sleep(2)
    grafana = "http://127.0.0.1:3000/api"
    auth = "Basic " + base64.b64encode(("admin:" + password).encode()).decode()
    health = request(grafana + "/health")
    proxy = request(grafana + "/datasources/proxy/uid/prometheus/api/v1/query?query=up", auth)
    if health["database"] != "ok" or proxy["status"] != "success" or not proxy["data"]["result"]:
        raise RuntimeError("Grafana database or Prometheus proxy failed")
    print("19 Prometheus targets UP, Grafana health and datasource proxy OK")


def duckdb_command(directory, image):
    # Use the running broker's pinned Linux image for libc and network access only.
    arch = docker("image", "inspect", "--format", "{{.Architecture}}", image)
    expected = CLI_SHA256[arch]
    filename = f"duckdb-cli-linux-{arch}.tar.gz"
    archive = directory / filename
    url = "https://github.com/duckdb/duckdb/releases/download/v2.0.1/" + filename
    if not archive.exists():
        with tempfile.NamedTemporaryFile(dir=directory) as tmp:
            subprocess.run(["curl", "-fsSL", "--retry", "3", "--max-time", "360",
                            "--proto", "=https", "-o", tmp.name, url], check=True)
            verify_archive(Path(tmp.name), expected)
            archive.write_bytes(Path(tmp.name).read_bytes())
    verify_archive(archive, expected)
    binary = directory / "duckdb"
    with tarfile.open(archive) as release:
        member, = [m for m in release if m.isfile() and Path(m.name).name == "duckdb"]
        binary.write_bytes(release.extractfile(member).read())
    binary.chmod(0o755)
    return ("run", "--rm", "-i", "--network", "cdc-net", "--memory", "512m",
            "--user", f"{os.getuid()}:{os.getgid()}", "-v", f"{directory}:/probe",
            "-e", "HOME=/probe", "--entrypoint", "/probe/duckdb", image,
            "-batch", "-bail", "-init", "/dev/null", "-csv", "-noheader")


def verify_archive(path, expected):
    if hashlib.sha256(path.read_bytes()).hexdigest() != expected:
        raise RuntimeError("DuckDB archive failed SHA-256 verification")


def fixture(ids):
    product, order, item, change = ids
    return f"""
BEGIN;
INSERT INTO products(product_id,sku,name,price_cents)
VALUES ('{product}','smoke-{product}','Smoke product',1250);
INSERT INTO orders(order_id,customer_ref,status,total_cents)
VALUES ('{order}','smoke','CREATED',2500);
INSERT INTO order_items(order_item_id,order_id,product_id,quantity,unit_price_cents)
VALUES ('{item}','{order}','{product}',2,1250);
INSERT INTO price_changes(price_change_id,product_id,old_price_cents,new_price_cents,reason,changed_by)
VALUES ('{change}','{product}',1200,1250,'smoke','smoke');
COMMIT;
"""


def assertions(ids):
    product, order, item, change = ids
    rows = [
        ("products", "product_id", product, "price_cents=1250"),
        ("orders", "order_id", order, "total_cents=2500 AND status='CREATED'"),
        ("order_items", "order_item_id", item,
         f"order_id='{order}' AND product_id='{product}' AND quantity=2 AND unit_price_cents=1250"),
        ("price_changes", "price_change_id", change,
         f"product_id='{product}' AND old_price_cents=1200 AND new_price_cents=1250"),
    ]
    queries = []
    for table, key, value, predicate in rows:
        # Bronze permits redelivery. Silver must have exactly one live matching row.
        queries.append(f"SELECT 'bronze.{table}' FROM lake.retail_bronze.{table}_raw "
                       f"WHERE record_key='{value}' AND source_op IN ('c','r') "
                       "AND after_json IS NOT NULL HAVING count(*) > 0")
        queries.append(f"SELECT 'silver.{table}' FROM lake.retail_silver.{table} "
                       f"WHERE {key}='{value}' HAVING count(*)=1 AND "
                       f"count(*) FILTER (WHERE NOT is_deleted AND {predicate})=1")
    return "\nUNION ALL\n".join(queries) + ";\n"


def complete(lines):
    # The CLI also emits a boolean for CREATE SECRET. Only named results count.
    expected = {f"{layer}.{table}" for layer in ("bronze", "silver")
                for table in ("products", "orders", "order_items", "price_changes")}
    return expected.issubset(lines)


def lakehouse_access(services):
    """Docker options and SQL that open the lakehouse at the addresses the sink uses."""
    sink = services["cdc-sink"]["environment"]
    storage = urlsplit(sink["S3_ENDPOINT"])
    options, trust = (), ""
    if storage.scheme == "https":  # docker-compose.tls.yml
        options = ("-v", f"{Path('.pki/ca').resolve()}:/pki:ro")
        trust = "SET ca_cert_file='/pki/ca.pem'; SET enable_server_cert_verification=true;"
    return options, f"""
SET threads=2;
SET memory_limit='320MiB';
LOAD avro; LOAD httpfs; LOAD iceberg;
{trust}
CREATE SECRET (TYPE s3, KEY_ID 'iceberg_readonly', SECRET getenv('SMOKE_SECRET'),
               ENDPOINT '{storage.netloc}', URL_STYLE 'path',
               USE_SSL {str(storage.scheme == "https").lower()}, REGION 'us-east-1');
ATTACH 'warehouse' AS lake (TYPE iceberg, URI '{sink["ICEBERG_REST_URI"]}', AUTHORIZATION_TYPE 'none');
"""


def prepare_duckdb(services):
    directory = Path("target/smoke").resolve()
    directory.mkdir(parents=True, exist_ok=True)
    command = duckdb_command(directory, services["kafka-1"]["image"])
    docker(*command, data="INSTALL avro; INSTALL httpfs; INSTALL iceberg;", timeout=360)
    options, sql = lakehouse_access(services)
    env = dict(os.environ, SMOKE_SECRET=services["minio-bootstrap"]["environment"]["MINIO_READONLY_SECRET"])
    query = ("run", "-e", "SMOKE_SECRET", *options, *command[1:])
    docker(*query, data=sql + "SELECT 1 FROM lake.retail_silver.products LIMIT 1;", env=env)
    return query, sql, env


def lakehouse(services):
    query, sql, env = prepare_duckdb(services)
    register()
    ids = [uuid4() for _ in range(4)]
    docker("exec", "-i", "postgres-source", "sh", "-ec",
           'export PGPASSWORD="$CDC_TRAFFIC_GEN_PASSWORD"; '
           'exec psql -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -U traffic_gen_user -d retail',
           data=fixture(ids))
    started = time.monotonic()
    deadline = started + 30
    found = []
    while time.monotonic() < deadline:
        found = docker(*query, data=sql + assertions(ids), env=env,
                       timeout=max(0.01, deadline - time.monotonic())).splitlines()
        if complete(found) and time.monotonic() <= deadline:
            print(f"All eight Iceberg tables verified in {time.monotonic() - started:.2f}s")
            return
        time.sleep(0.5)
    raise RuntimeError(f"30s CDC deadline exceeded, matched tables: {found}")


def main():
    services = json.loads(docker("compose", "config", "--format", "json"))["services"]
    resources()
    lakehouse(services)
    observability(services["grafana"]["environment"]["GF_SECURITY_ADMIN_PASSWORD"])
    resources()


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, ValueError, KeyError, OSError, subprocess.SubprocessError) as error:
        sys.exit(f"smoke: {error}")
