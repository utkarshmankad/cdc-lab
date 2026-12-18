#!/usr/bin/env bats
# Invariants of the M04 lakehouse storage tier (plan.md M04.1-M04.2, security.md section 4) and of
# the time-boxed trivy suppressions (.github/ci-cd-rules.md section 5.4). Runs in Phase 4.

load test_helper

COMPOSE="$REPO_ROOT/docker-compose.yml"
REST_DOCKERFILE="$REPO_ROOT/infra/iceberg-rest/Dockerfile"
MINIO_BOOTSTRAP="$REPO_ROOT/infra/minio/bootstrap.sh"
CONTROL_PLANE_INIT="$REPO_ROOT/infra/postgres-control-plane/01-databases.sh"
TRIVY_IGNORE="$REPO_ROOT/.trivyignore.yaml"

# service_env SERVICE KEY -> value of KEY in that service's environment ("<missing>" if absent)
service_env() {
  python3 -I -c '
import sys, yaml
doc = yaml.safe_load(open(sys.argv[1]))
env = doc["services"][sys.argv[2]].get("environment") or {}
print(env.get(sys.argv[3], "<missing>"))' "$COMPOSE" "$1" "$2"
}

service_image() {
  python3 -I -c '
import sys, yaml
print(yaml.safe_load(open(sys.argv[1]))["services"][sys.argv[2]]["image"])' "$COMPOSE" "$1"
}

@test "every trivy suppression has an id, a scope, a statement and an expiry within 90 days" {
  run python3 -I -c '
import datetime, re, sys, yaml
doc = yaml.safe_load(open(sys.argv[1])) or {}
today = datetime.date.today()
problems = []
for entry in doc.get("vulnerabilities", []):
    vid = entry.get("id", "")
    if not re.fullmatch(r"(CVE-\d{4}-\d+|GHSA(-[0-9a-z]{4}){3})", vid):
        problems.append(f"bad id {vid!r}")
    if not (entry.get("paths") or entry.get("purls")):
        problems.append(f"{vid}: no paths/purls scope")
    if len(str(entry.get("statement", "")).strip()) < 40:
        problems.append(f"{vid}: statement missing or too short")
    expiry = entry.get("expired_at")
    if not isinstance(expiry, datetime.date):
        problems.append(f"{vid}: expired_at is not a date")
    elif (expiry - today).days > 90:
        problems.append(f"{vid}: expires {expiry}, more than 90 days ahead")
for key in doc:
    if key != "vulnerabilities":
        problems.append(f"unexpected section {key!r}")
print("\n".join(problems))
sys.exit(1 if problems else 0)' "$TRIVY_IGNORE"
  [ "$status" -eq 0 ]
}

@test "lakehouse images are pinned by digest" {
  for service in postgres-control-plane minio minio-bootstrap; do
    [[ "$(service_image "$service")" =~ @sha256:[0-9a-f]{64}$ ]]
  done
  [[ "$(service_image minio)" == cgr.dev/chainguard/minio@* ]]
  [[ "$(service_image minio-bootstrap)" == cgr.dev/chainguard/minio-client@* ]]
  [[ "$(service_image iceberg-rest)" == 'cdc-lab/iceberg-rest:${CDC_IMAGE_TAG:-local}' ]]
}

@test "minio-bootstrap has room for mc on a cold page cache" {
  # mc peaked at 112 MiB on a cold cache (73 MiB process memory, 35 MiB of its binary) and was
  # OOM-killed at 128 MiB on fresh stacks (architecture.md section 8, M17).
  run python3 -I -c '
import sys, yaml
limit = yaml.safe_load(open(sys.argv[1]))["services"]["minio-bootstrap"]["mem_limit"]
print(limit)
sys.exit(0 if limit.endswith("m") and int(limit[:-1]) >= 160 else 1)' "$COMPOSE"
  [ "$status" -eq 0 ]
}

@test "iceberg-rest uses its least-privilege catalog role and object-store account" {
  [ "$(service_env iceberg-rest CATALOG_JDBC_USER)" = "iceberg_catalog_user" ]
  [ "$(service_env iceberg-rest CATALOG_S3_ACCESS__KEY__ID)" = "iceberg_rest_catalog" ]
  [[ "$(service_env iceberg-rest CATALOG_URI)" == jdbc:postgresql://postgres-control-plane:5432/iceberg_catalog ]]
  [ "$(service_env iceberg-rest CATALOG_WAREHOUSE)" = "s3://cdc-lakehouse/warehouse" ]
  # The MinIO root credentials reach only minio and the one-shot bootstrap.
  run python3 -I -c '
import sys, yaml
services = yaml.safe_load(open(sys.argv[1]))["services"]
holders = sorted(n for n, s in services.items()
                 if any("CDC_MINIO_ROOT" in str(v) for v in (s.get("environment") or {}).values()))
print(holders)
sys.exit(0 if holders == ["minio", "minio-bootstrap"] else 1)' "$COMPOSE"
  [ "$status" -eq 0 ]
}

@test "the iceberg-rest image is digest-pinned, non-root, checksum-verified and keeps secrets out of logs" {
  run grep -E '^FROM ' "$REST_DOCKERFILE"
  [ "${#lines[@]}" -eq 2 ]
  for line in "${lines[@]}"; do
    [[ "$line" =~ @sha256:[0-9a-f]{64}( |$) ]]
  done
  [[ "$(grep -E '^USER ' "$REST_DOCKERFILE" | tail -n 1)" =~ ^USER\ [1-9][0-9]*:[1-9][0-9]*$ ]]
  grep -q 'mvn -B -ntp -C ' "$REST_DOCKERFILE"
  grep -q 'org.slf4j.simpleLogger.log.org.apache.iceberg.rest.RESTCatalogServer=warn' "$REST_DOCKERFILE"
}

@test "MinIO policies grant no bucket administration and scope the catalog to warehouse/" {
  run grep -E '"s3:\*"|s3:CreateBucket|s3:DeleteBucket' "$MINIO_BOOTSTRAP"
  [ "$status" -eq 1 ]
  # The only admin action is reading metrics, for prometheus_metrics (M10).
  [ "$(grep -oE 'admin:[A-Za-z*]+' "$MINIO_BOOTSTRAP" | sort -u)" = "admin:Prometheus" ]
  # iceberg-readonly may only read.
  run sed -n '/iceberg-readonly.json" <<JSON/,/^JSON$/p' "$MINIO_BOOTSTRAP"
  [[ "$output" == *'"s3:GetObject"'* ]]
  [[ "$output" != *PutObject* && "$output" != *DeleteObject* ]]
  # iceberg-rest-catalog writes objects only under warehouse/.
  run sed -n '/iceberg-rest-catalog.json" <<JSON/,/^JSON$/p' "$MINIO_BOOTSTRAP"
  [[ "$output" == *'"arn:aws:s3:::$bucket/warehouse/*"'* ]]
  [[ "$output" != *'"arn:aws:s3:::$bucket/*"'* ]]
  grep -q 'mc mb --ignore-existing' "$MINIO_BOOTSTRAP"
}

@test "the catalog role owns only its database and cannot reach control_plane" {
  grep -q 'CREATE ROLE iceberg_catalog_user LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION' "$CONTROL_PLANE_INIT"
  grep -q 'CREATE DATABASE iceberg_catalog OWNER iceberg_catalog_user;' "$CONTROL_PLANE_INIT"
  grep -q 'REVOKE ALL ON DATABASE control_plane FROM PUBLIC;' "$CONTROL_PLANE_INIT"
  run grep -E 'GRANT .* ON DATABASE control_plane' "$CONTROL_PLANE_INIT"
  [ "$status" -eq 1 ]
}
