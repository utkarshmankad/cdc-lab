#!/usr/bin/env bats
# Invariants of the observability stack (plan.md M10, design.md, security.md section 2.2).
# Runs in Phase 4, which installs promtool before bats.

load test_helper

COMPOSE="$REPO_ROOT/docker-compose.yml"
PROMETHEUS="$REPO_ROOT/infra/prometheus"
DASHBOARDS="$REPO_ROOT/infra/grafana/dashboards"

# check PYTHON-CODE [ARG ...]: runs the code with `services`, `compose` and `dashboards` loaded.
check() {
  python3 -I -c '
import glob, json, re, sys, yaml
compose = yaml.safe_load(open(sys.argv[1]))
services = compose["services"]
dashboards = [json.load(open(p)) for p in sorted(glob.glob(sys.argv[2] + "/*.json"))]
code = sys.argv[3]
sys.argv = sys.argv[3:]
exec(code)' "$COMPOSE" "$DASHBOARDS" "$@"
}

@test "alert rules behave as design.md section 7 says" {
  cd "$REPO_ROOT"
  promtool test rules infra/prometheus/tests/cdc.test.yml
}

@test "the three mandatory alerts are critical after 1 minute, and two more warn early" {
  check '
rules = {r["alert"]: r for g in yaml.safe_load(open(sys.argv[1]))["groups"] for r in g["rules"]}
mandatory = {"CdcConnectorDown", "CdcFreshnessP95Breach", "CdcWalRetentionHigh"}
assert set(rules) == mandatory | {"CdcSinkRestarting", "CdcConsumerLagGrowing"}
assert all(rules[n]["for"] == "1m" and rules[n]["labels"] == {"severity": "critical"} for n in mandatory)
assert all("debugging.md" in r["annotations"]["runbook"] for r in rules.values())
' "$PROMETHEUS/cdc.rules.yml"
}

@test "Prometheus scrapes every metrics source every 15 s and sends alerts to Alertmanager" {
  check '
config = yaml.safe_load(open(sys.argv[1]))
assert config["global"]["scrape_interval"] == config["global"]["evaluation_interval"] == "15s"
assert config["alerting"]["alertmanagers"][0]["static_configs"][0]["targets"] == ["alertmanager:9093"]
assert config["scrape_config_files"] == ["scrape/minio.yml"]
minio = yaml.safe_load(open(sys.argv[2]))
jobs = config["scrape_configs"] + minio["scrape_configs"]
targets = {t for job in jobs for s in job["static_configs"] for t in s["targets"]}
expected = {f"{n}-{i}:9404" for n in ("zookeeper", "kafka", "connect") for i in (1, 2, 3)} | {
    "schema-registry:9404", "cdc-sink:8080", "control-plane-api:8080", "postgres-exporter:9187",
    "kafka-exporter:9308", "minio:9000", "localhost:9090", "alertmanager:9093", "grafana:3000"}
assert targets == expected, targets ^ expected
# The TLS stack scrapes the same way, but encrypted and verified.
tls = yaml.safe_load(open(sys.argv[3]))
for job in tls["scrape_configs"]:
    assert (job.pop("scheme"), job.pop("tls_config")) == ("https", {"ca_file": "/pki/ca.pem", "min_version": "TLS13"})
assert tls == minio
' "$PROMETHEUS/prometheus.yml" "$PROMETHEUS/scrape/minio.yml" "$PROMETHEUS/scrape/minio-tls.yml"
}

@test "every JVM without a Prometheus endpoint runs the JMX exporter with its own rules" {
  check '
for name, rules in [(f"{n}-{i}", r) for n, r in (("zookeeper", "zookeeper"), ("kafka", "kafka"), ("connect", "kafka-connect")) for i in (1, 2, 3)] + [("schema-registry", "schema-registry")]:
    env = " ".join(str(v) for v in services[name]["environment"].values())
    assert re.search(r"-javaagent:/usr/share/java/cp-base-new/jmx_prometheus_javaagent-[\d.]+\.jar=9404:/opt/cdc-lab/jmx-exporter\.yml", env), name
    assert f"./infra/jmx-exporter/{rules}.yml:/opt/cdc-lab/jmx-exporter.yml:ro" in services[name]["volumes"], name
    config = yaml.safe_load(open(f"{sys.argv[1]}/infra/jmx-exporter/{rules}.yml"))
    assert config["includeObjectNames"] and config["rules"], name
' "$REPO_ROOT"
}

@test "observability services are digest-pinned and within their memory budget" {
  check '
limits = {"prometheus": "384m", "alertmanager": "128m", "grafana": "256m", "postgres-exporter": "96m", "kafka-exporter": "96m"}
for name, limit in limits.items():
    service = services[name]
    assert service["mem_limit"] == limit, name
    assert re.search(r":v?[\d.]+@sha256:[0-9a-f]{64}$", service["image"]), name
    assert service["healthcheck"] and service["networks"] == ["cdc-net"], name
command = services["prometheus"]["command"]
assert "--storage.tsdb.retention.time=24h" in command and "--storage.tsdb.retention.size=1GB" in command
'
}

@test "the user interfaces are published on loopback only, and Grafana requires a login" {
  check '
for name, port in (("grafana", 3000), ("prometheus", 9090), ("alertmanager", 9093)):
    assert services[name]["ports"] == [f"127.0.0.1:{port}:{port}"], name
for name in ("postgres-exporter", "kafka-exporter"):
    assert "ports" not in services[name], name
env = services["grafana"]["environment"]
assert env["GF_SECURITY_ADMIN_PASSWORD"].startswith("${GRAFANA_ADMIN_PASSWORD:?")
assert env["GF_USERS_ALLOW_SIGN_UP"] == "false" and not any("ANONYMOUS" in key for key in env)
'
}

@test "Alertmanager authenticates to the internal webhook listener with a mounted secret" {
  check '
config = yaml.safe_load(open(sys.argv[1]))
[receiver] = config["receivers"]
assert config["route"]["receiver"] == receiver["name"] and "routes" not in config["route"]
[hook] = receiver["webhook_configs"]
assert hook["url"] == "http://control-plane-api:8086/api/v1/alerts/webhook"
assert hook["send_resolved"] is True
assert hook["http_config"]["authorization"] == {
    "type": "WebhookSecret", "credentials_file": "/run/secrets/alertmanager_webhook_secret"}
assert services["alertmanager"]["secrets"] == ["alertmanager_webhook_secret"]
assert compose["secrets"]["alertmanager_webhook_secret"] == {"environment": "ALERTMANAGER_WEBHOOK_SECRET"}
' "$REPO_ROOT/infra/alertmanager/alertmanager.yml"
}

@test "Prometheus and the exporters use least-privilege accounts" {
  check '
env = services["postgres-exporter"]["environment"]
assert env["DATA_SOURCE_USER"] == "postgres_exporter"
assert env["DATA_SOURCE_PASS"].startswith("${CDC_PG_EXPORTER_PASSWORD:?")
assert "prometheus-secrets:/etc/prometheus/secrets:ro" in services["prometheus"]["volumes"]
bootstrap = open(sys.argv[1] + "/infra/minio/bootstrap.sh").read()
assert "provision prometheus_metrics prometheus-metrics MINIO_METRICS_SECRET" in bootstrap
policy = bootstrap.split("prometheus-metrics.json\" <<JSON")[1].split("JSON")[0]
assert json.loads(policy)["Statement"] == [{"Effect": "Allow", "Action": ["admin:Prometheus"]}]
# The committed file only lets promtool resolve the path. A real token is a JWT.
assert open(sys.argv[1] + "/infra/prometheus/secrets/minio-metrics-token").read().startswith("placeholder")
' "$REPO_ROOT"
}

@test "the three dashboards are provisioned with fixed UIDs, refresh and datasource" {
  check '
assert {d["uid"] for d in dashboards} == {"cdc-pipeline-overview", "cdc-streaming-ha", "cdc-control-plane-iceberg"}
for d in dashboards:
    assert d["refresh"] == "5s" and d["time"] == {"from": "now-15m", "to": "now"}, d["uid"]
    used = {p["datasource"]["uid"] for p in d["panels"]} | {t["datasource"]["uid"] for p in d["panels"] for t in p["targets"]}
    assert used == {"prometheus"}, d["uid"]
    names = {a["name"] for a in d["annotations"]["list"]}
    assert {"Experiments", "Firing alerts"} <= names, d["uid"]
[source] = yaml.safe_load(open(sys.argv[1]))["datasources"]
assert source["uid"] == "prometheus" and source["isDefault"] and source["url"] == "http://prometheus:9090"
' "$REPO_ROOT/infra/grafana/provisioning/datasources/prometheus.yml"
}

@test "dashboard panels have unique titles and ids, stay on the grid and do not overlap" {
  check '
for d in dashboards:
    cells, titles, ids = set(), set(), set()
    for p in d["panels"]:
        g = p["gridPos"]
        assert g["x"] + g["w"] <= 24, p["title"]
        area = {(x, y) for x in range(g["x"], g["x"] + g["w"]) for y in range(g["y"], g["y"] + g["h"])}
        assert not area & cells, p["title"]
        cells |= area
        assert p["title"] not in titles and p["id"] not in ids, p["title"]
        titles.add(p["title"]); ids.add(p["id"])
        assert p["title"] in open(sys.argv[1]).read(), "not in design.md: " + p["title"]
' "$REPO_ROOT/design.md"
}

@test "every metric in a dashboard or an alert has an owner in design.md section 8" {
  check '
owners = open(sys.argv[1]).read().split("## 8. Metric Ownership")[1]
names = re.findall(r"`([a-z_]+\*?)(?:\{[^`]*\})?`", owners)
exprs = [t["expr"] for d in dashboards for p in d["panels"] for t in p["targets"]]
exprs += [a["expr"] for d in dashboards for a in d["annotations"]["list"]]
exprs += [r["expr"] for g in yaml.safe_load(open(sys.argv[2]))["groups"] for r in g["rules"]]
metric = re.compile(r"\b(?:cdc|control_plane|http_server|hikaricp|jvm|kafka|minio|pg|process|schema_registry|zookeeper)_[a-z0-9_]+")
used = {m for e in exprs for m in metric.findall(re.sub(r"(?<!__name__=~)\"[^\"]*\"", "", e))}
assert len(used) > 25, used
missing = {m for m in used if not any(m == n or (n.endswith("*") and m.startswith(n[:-1])) for n in names)}
assert not missing, sorted(missing)
' "$REPO_ROOT/design.md" "$PROMETHEUS/cdc.rules.yml"
}

@test "kafka-ui starts on demand, is read-only, and requires a login" {
  check '
ui = services["kafka-ui"]
env = ui["environment"]
assert ui["profiles"] == ["ui"] and ui["mem_limit"] == "512m"
assert re.search(r":v[\d.]+@sha256:[0-9a-f]{64}$", ui["image"])
assert ui["ports"] == ["127.0.0.1:8082:8080"]
assert env["KAFKA_CLUSTERS_0_READONLY"] == "true" and env["DYNAMIC_CONFIG_ENABLED"] == "false"
assert env["AUTH_TYPE"] == "LOGIN_FORM"
assert env["SPRING_SECURITY_USER_PASSWORD"].startswith("${KAFKA_UI_PASSWORD:?")
assert sys.argv[1] in env["JAVA_OPTS"]
' "-XX:MaxDirectMemorySize=64m"
}
