#!/usr/bin/env bash
# Checks of the TLS stack from inside cdc-net (plan.md M16.3). Run by scripts/ci/smoke-tls.sh in a
# short-lived container of the brokers' image.
#
# Each refusal is checked next to a connection that works, so a service that is down cannot pass.
# /pki/admin: the lab-admin certificate (cluster CA). /pki/service: that of cdc-sink (service CA).
# Prints PASS or FAIL per check; exit 1 if one failed. Never prints a password.
#
# The checks are functions that holds and refused call by name.
# shellcheck disable=SC2329
set -uo pipefail

ca=/pki/admin/ca.pem
admin=(-cert /pki/admin/tls.crt -key /pki/admin/tls.key)
service=(-cert /pki/service/tls.crt -key /pki/service/tls.key)
failed=0
work="$(mktemp -d)"

report() { # WANTED(0=holds) RESULT LABEL
  if [[ "$1" == "$2" ]]; then echo "PASS  $3"; else echo "FAIL  $3"; failed=1; fi
}
holds() { local label="$1"; shift; "$@" >/dev/null 2>&1; report 0 "$?" "$label"; }
refused() {
  local label="$1" result=0
  shift
  if "$@" >/dev/null 2>&1; then result=1; fi
  report 0 "$result" "$label"
}

# handshake PROTOCOL HOST:PORT [S_CLIENT-OPTION...]: a verified session with that protocol exists.
handshake() {
  local protocol="$1" address="$2" output
  shift 2
  output="$(timeout 10 openssl s_client "-$protocol" -connect "$address" -CAfile "$ca" \
    -verify_return_error -verify_hostname "${address%:*}" "$@" </dev/null 2>&1)"
  grep -q 'Verif.*\(: OK\|code: 0 (ok)\)' <<<"$output" && grep -Eq '^New, TLSv1\.[23], Cipher is TLS|^New, TLSv1\.[23], Cipher is ECDHE' <<<"$output"
}

# talk HOST:PORT REQUEST [S_CLIENT-OPTION...]: the answer to one request over TLS 1.3.
talk() {
  local address="$1" request="$2"
  shift 2
  # shellcheck disable=SC2059 # the request is a fixed string of escapes
  { printf "$request"; sleep 2; } | timeout 10 openssl s_client -quiet -no_ign_eof -tls1_3 \
    -connect "$address" -CAfile "$ca" -verify_return_error "$@" 2>/dev/null | od -An -tx1 | tr -d ' \n'
}
# "Mode: " in hexadecimal: the node answers as a member of the quorum.
zookeeper_answers() { [[ "$(talk "$1:2281" srvr "${@:2}")" == *4d6f64653a20* ]]; }
# ApiVersions v0 with correlation id 42, answered without an error.
api_versions='\x00\x00\x00\x0c\x00\x12\x00\x00\x00\x00\x00\x2a\x00\x02hc'
broker_answers() { [[ "$(talk "$1" "$api_versions" "${@:2}")" == ????????0000002a0000* ]]; }
broker_answers_in_the_clear() {
  local reply
  # shellcheck disable=SC2059
  reply="$(exec 3<>"/dev/tcp/${1%:*}/${1#*:}" && printf "$api_versions" >&3 && timeout 5 head -c 10 <&3 | od -An -tx1 | tr -d ' \n')"
  [[ "$reply" == ????????0000002a0000 ]]
}
port_open() { timeout 5 bash -c "exec 3<>/dev/tcp/$1/$2"; }
# By status: this curl takes the bytes of a TLS alert for an HTTP/0.9 page and exits 0.
get() { [[ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 --cacert "$ca" "$@")" == 200 ]]; }

echo "--- TLS 1.3 with a verified certificate and host name; TLS 1.2 refused"
endpoints=(schema-registry:8081 iceberg-rest:8181 minio:9000)
for n in 1 2 3; do
  endpoints+=("zookeeper-$n:2281" "zookeeper-$n:3888" "kafka-$n:9092" "kafka-$n:9093" "connect-$n:8083")
done
for address in "${endpoints[@]}" postgres-source:5432 postgres-control-plane:5432; do
  options=("${admin[@]}")
  if [[ "$address" == postgres-* ]]; then options+=(-starttls postgres); fi
  holds "$address speaks TLS 1.3" handshake tls1_3 "$address" "${options[@]}"
  if [[ "$address" == minio:* ]]; then
    # MinIO has no setting to refuse it. This also shows that the check would notice TLS 1.2.
    holds "$address still accepts TLS 1.2 (known limit)" handshake tls1_2 "$address"
    continue
  fi
  refused "$address refuses TLS 1.2" handshake tls1_2 "$address" "${options[@]}"
done

echo "--- No way in without encryption"
for n in 1 2 3; do
  refused "zookeeper-$n has no plain client port" port_open "zookeeper-$n" 2181
  for port in 9092 9093; do
    refused "kafka-$n:$port ignores a plain request" broker_answers_in_the_clear "kafka-$n:$port"
  done
done
for url in schema-registry:8081/subjects connect-1:8083/connectors iceberg-rest:8181/v1/config minio:9000/minio/health/ready; do
  refused "http://$url is refused" get "http://$url"
done
holds "https://iceberg-rest:8181 answers" get https://iceberg-rest:8181/v1/config
holds "https://minio:9000 answers" get https://minio:9000/minio/health/ready

echo "--- A certificate is required, and only cluster certificates reach ZooKeeper and the brokers' listener"
holds "zookeeper-1 answers a cluster certificate" zookeeper_answers zookeeper-1 "${admin[@]}"
refused "zookeeper-1 refuses a client without certificate" zookeeper_answers zookeeper-1
refused "zookeeper-1 refuses a service certificate" zookeeper_answers zookeeper-1 "${service[@]}"
holds "kafka-1:9093 answers a cluster certificate" broker_answers kafka-1:9093 "${admin[@]}"
refused "kafka-1:9093 refuses a client without certificate" broker_answers kafka-1:9093
refused "kafka-1:9093 refuses a service certificate" broker_answers kafka-1:9093 "${service[@]}"
sink=(--cert /pki/service/tls.crt --key /pki/service/tls.key)
operator=(--cert /pki/admin/tls.crt --key /pki/admin/tls.key)
holds "schema-registry:8081 answers a service certificate" get "${sink[@]}" https://schema-registry:8081/subjects
refused "schema-registry:8081 refuses a client without certificate" get https://schema-registry:8081/subjects
holds "connect-1:8083 answers a cluster certificate" get "${operator[@]}" https://connect-1:8083/connectors
refused "connect-1:8083 refuses a client without certificate" get https://connect-1:8083/connectors
refused "connect-1:8083 refuses a service certificate" get "${sink[@]}" https://connect-1:8083/connectors
# The namespace exists, so nothing changes: 409 means that the request reached the catalog.
change() { # WANTED-STATUS [CURL-OPTION...]
  [[ "$(curl -s -o /dev/null -w '%{http_code}' --max-time 10 --cacert "$ca" "${@:2}" -X POST \
    -H 'Content-Type: application/json' -d '{"namespace":["retail_bronze"]}' https://iceberg-rest:8181/v1/namespaces)" == "$1" ]]
}
holds "iceberg-rest:8181 lets a writer change the catalog" change 409 "${sink[@]}"
holds "iceberg-rest:8181 refuses a change without certificate" change 403
holds "iceberg-rest:8181 refuses a change by another service" change 403 "${operator[@]}"
curl -sS --max-time 10 --cacert "$ca" "${operator[@]}" \
  https://connect-1:8083/connectors/retail-pg-source/config >"$work/connector" 2>/dev/null
holds "the connector verifies the source database" grep -q '"database.sslmode":"verify-full"' "$work/connector"

echo "--- SCRAM accounts and ACLs"
account() { # FILE USER PASSWORD
  cat >"$work/$1" <<PROPERTIES
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="$2" password="$3";
ssl.truststore.type=PEM
ssl.truststore.location=$ca
enable.auto.commit=false
default.api.timeout.ms=15000
request.timeout.ms=10000
max.block.ms=15000
enable.idempotence=false
PROPERTIES
}
account sink cdc-sink "$SINK_PASSWORD"
account control-plane control-plane-api "$CONTROL_PLANE_PASSWORD"
account wrong cdc-sink "not-$SINK_PASSWORD"
brokers=kafka-1:9092,kafka-2:9092,kafka-3:9092
reads() { # FILE TOPIC: assigns partitions itself, so no consumer group is touched
  local partition
  for partition in 0 1 2; do
    timeout 60 kafka-console-consumer --bootstrap-server "$brokers" --consumer.config "$work/$1" --topic "$2" \
      --partition "$partition" --offset earliest --max-messages 1 --timeout-ms 8000 >"$work/out" 2>"$work/err"
    if [[ -s "$work/out" ]]; then return 0; fi
  done
  return 1
}
denied() { grep -q "$1" "$work/err"; }

holds "cdc-sink reads a change topic" reads sink cdc.public.products
refused "control-plane-api cannot read a change topic" reads control-plane cdc.public.products
holds "  because no ACL allows it" denied TopicAuthorizationException
refused "a wrong password is refused" reads wrong cdc.public.products
holds "  because the authentication failed" denied SaslAuthenticationException
# The console producer exits 0 even if the broker refuses the record, so only its error counts.
echo forged | timeout 60 kafka-console-producer --bootstrap-server "$brokers" --producer.config "$work/sink" \
  --topic cdc.public.products >/dev/null 2>"$work/err"
holds "cdc-sink cannot write to a change topic" denied TopicAuthorizationException

rm -rf "$work"
exit "$failed"
