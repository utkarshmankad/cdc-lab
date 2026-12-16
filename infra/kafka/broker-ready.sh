#!/usr/bin/env bash
# Docker healthcheck for kafka-1..3 (mounted read-only at /opt/cdc-lab/broker-ready.sh).
#
# Sends a Kafka ApiVersions v0 request over plain TCP and passes only when the broker
# answers it with error_code 0. A broker processes requests only after it has registered
# in ZooKeeper and finished start-up, so an open port alone is not enough to pass.
# With CDC_TLS_DIR set (docker-compose.tls.yml) the request goes over TLS 1.3, and the broker's
# certificate is verified.
# It deliberately starts no JVM: a second JVM inside the 512 MiB container could push
# the broker over its memory limit (architecture.md section 7).
set -euo pipefail

port="${1:-9092}"

# Request: size=12 | api_key=18 (ApiVersions) | api_version=0 | correlation_id=42 | client_id="hc"
request='\x00\x00\x00\x0c\x00\x12\x00\x00\x00\x00\x00\x2a\x00\x02hc'

if [[ -n "${CDC_TLS_DIR:-}" ]]; then
  # openssl s_client would wait for the broker to close the connection; the trap ends it.
  coproc TLS { exec openssl s_client -quiet -tls1_3 -connect "127.0.0.1:${port}" \
    -CAfile "$CDC_TLS_DIR/ca.pem" -verify_return_error -verify_hostname "$HOSTNAME" 2>/dev/null; }
  client="$TLS_PID" # bash unsets TLS_PID once the client has ended
  trap 'kill "$client" 2>/dev/null || true' EXIT
  exec 3<&"${TLS[0]}" 4>&"${TLS[1]}"
else
  exec 3<>"/dev/tcp/127.0.0.1/${port}" 4>&3
fi
# shellcheck disable=SC2059 # the request is a fixed byte string of escapes
printf "$request" >&4
# Response: size (4 bytes) | correlation_id (4 bytes) | error_code (2 bytes) | ...
reply="$(timeout 5 head -c 10 <&3 | od -An -tx1 | tr -d ' \n')"
exec 3<&- 4>&-

if [[ "${reply:8:12}" == "0000002a0000" ]]; then
  exit 0
fi
echo "broker-ready: unexpected ApiVersions reply '${reply}'" >&2
exit 1
