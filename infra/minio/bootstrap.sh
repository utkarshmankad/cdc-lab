#!/usr/bin/env bash
# One-shot MinIO bootstrap for minio-bootstrap (plan.md M04.1, security.md section 4).
#
# Idempotent: creates the cdc-lakehouse bucket and the four least-privilege service accounts,
# each with its own policy, and the token Prometheus scrapes MinIO with. Safe to run on every `docker compose up`.
#   cdc_sink_rw           Get/Put/Delete objects and List on cdc-lakehouse (cdc-sink data files)
#   iceberg_readonly      Get objects and List on cdc-lakehouse (DuckDB verification)
#   iceberg_rest_catalog  Get/Put/Delete objects under cdc-lakehouse/warehouse/ and List of that
#                         prefix (iceberg-rest writes table metadata)
#   prometheus_metrics    the metrics endpoints only, no object access (Prometheus)
# No account can create or delete buckets or administer IAM. Secrets come from the environment.
set -euo pipefail

: "${MINIO_ROOT_USER:?}" "${MINIO_ROOT_PASSWORD:?}"
: "${MINIO_SINK_SECRET:?}" "${MINIO_READONLY_SECRET:?}" "${MINIO_CATALOG_SECRET:?}"
: "${MINIO_METRICS_SECRET:?}" "${MINIO_METRICS_TOKEN_DIR:?}"
endpoint="${MINIO_ENDPOINT:-http://minio:9000}"
bucket=cdc-lakehouse
export MC_CONFIG_DIR="${MC_CONFIG_DIR:-/tmp/mc}"
work="$(mktemp -d)"

# The alias carries the root credentials; mc reads them from this variable, not from argv.
export MC_HOST_lake="${endpoint/:\/\//://${MINIO_ROOT_USER}:${MINIO_ROOT_PASSWORD}@}"

for _ in $(seq 1 30); do
  mc ready lake >/dev/null 2>&1 && break
  sleep 2
done
mc ready lake >/dev/null

mc mb --ignore-existing "lake/$bucket"

cat >"$work/cdc-sink-rw.json" <<JSON
{"Version": "2012-10-17", "Statement": [
  {"Effect": "Allow", "Action": ["s3:ListBucket", "s3:GetBucketLocation"], "Resource": ["arn:aws:s3:::$bucket"]},
  {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"], "Resource": ["arn:aws:s3:::$bucket/*"]}
]}
JSON
cat >"$work/iceberg-readonly.json" <<JSON
{"Version": "2012-10-17", "Statement": [
  {"Effect": "Allow", "Action": ["s3:ListBucket", "s3:GetBucketLocation"], "Resource": ["arn:aws:s3:::$bucket"]},
  {"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::$bucket/*"]}
]}
JSON
cat >"$work/iceberg-rest-catalog.json" <<JSON
{"Version": "2012-10-17", "Statement": [
  {"Effect": "Allow", "Action": ["s3:GetBucketLocation"], "Resource": ["arn:aws:s3:::$bucket"]},
  {"Effect": "Allow", "Action": ["s3:ListBucket"], "Resource": ["arn:aws:s3:::$bucket"],
   "Condition": {"StringLike": {"s3:prefix": ["warehouse/*", "warehouse"]}}},
  {"Effect": "Allow", "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"], "Resource": ["arn:aws:s3:::$bucket/warehouse/*"]}
]}
JSON
cat >"$work/prometheus-metrics.json" <<JSON
{"Version": "2012-10-17", "Statement": [
  {"Effect": "Allow", "Action": ["admin:Prometheus"]}
]}
JSON

# account policy-name secret-variable
provision() {
  local account="$1" policy="$2" secret="$3"
  mc admin policy create lake "$policy" "$work/$policy.json" >/dev/null
  # `user add` on an existing name resets the secret to the configured value. mc takes the secret
  # only as an argument; it is visible solely inside this short-lived, single-purpose container.
  mc admin user add lake "$account" "${!secret}" >/dev/null
  local attached
  attached="$(mc admin policy entities lake --user "$account" 2>/dev/null || true)"
  # Bash pattern match: the mc image ships no grep.
  if [[ " ${attached//[$'\t\n']/ } " != *" $policy "* ]]; then
    mc admin policy attach lake "$policy" --user "$account" >/dev/null
  fi
  echo "minio-bootstrap: $account -> $policy"
}
provision cdc_sink_rw cdc-sink-rw MINIO_SINK_SECRET
provision iceberg_readonly iceberg-readonly MINIO_READONLY_SECRET
provision iceberg_rest_catalog iceberg-rest-catalog MINIO_CATALOG_SECRET
provision prometheus_metrics prometheus-metrics MINIO_METRICS_SECRET

# mc signs a bearer token with the secret of the alias, so the alias is the metrics account.
metrics_config="$(MC_HOST_metrics="${endpoint/:\/\//://prometheus_metrics:${MINIO_METRICS_SECRET}@}" \
  mc admin prometheus generate metrics)"
if [[ ! "$metrics_config" =~ bearer_token:\ ([A-Za-z0-9._-]+) ]]; then
  echo "minio-bootstrap: mc printed no metrics token" >&2
  exit 1
fi
# Prometheus runs as another user: it may enter the directory and read the file.
chmod 0755 "$MINIO_METRICS_TOKEN_DIR"
printf '%s' "${BASH_REMATCH[1]}" >"$MINIO_METRICS_TOKEN_DIR/.minio-metrics-token"
chmod 0444 "$MINIO_METRICS_TOKEN_DIR/.minio-metrics-token"
mv -f "$MINIO_METRICS_TOKEN_DIR/.minio-metrics-token" "$MINIO_METRICS_TOKEN_DIR/minio-metrics-token"

rm -rf "$work"
echo "minio-bootstrap: bucket $bucket, 4 service accounts and the metrics token ready"
