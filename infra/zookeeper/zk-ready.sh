#!/usr/bin/env bash
# Docker healthcheck for zookeeper-1..3 (mounted read-only at /opt/cdc-lab/zk-ready.sh).
#
# Sends the `srvr` four-letter command (whitelisted in docker-compose.yml) and passes only
# when this node reports "Mode: leader" or "Mode: follower", i.e. it has joined a quorum.
# With CDC_TLS_DIR set (docker-compose.tls.yml) it uses TLS 1.3 and this node's certificate.
# A standalone or still-electing node does not pass. No JVM is started.
set -euo pipefail

port="${1:-2181}"

if [[ -n "${CDC_TLS_DIR:-}" ]]; then
  # The node closes the connection after its answer, which ends openssl s_client.
  coproc TLS { exec openssl s_client -quiet -tls1_3 -connect "127.0.0.1:${port}" \
    -cert "$CDC_TLS_DIR/tls.crt" -key "$CDC_TLS_DIR/tls.key" \
    -CAfile "$CDC_TLS_DIR/ca.pem" -verify_return_error -verify_hostname "$HOSTNAME" 2>/dev/null; }
  client="$TLS_PID" # bash unsets TLS_PID once the client has ended
  trap 'kill "$client" 2>/dev/null || true' EXIT
  exec 3<&"${TLS[0]}" 4>&"${TLS[1]}"
else
  exec 3<>"/dev/tcp/127.0.0.1/${port}" 4>&3
fi
printf 'srvr' >&4
reply="$(timeout 5 cat <&3)"
exec 3<&- 4>&-

if grep -Eq '^Mode: (leader|follower)$' <<<"$reply"; then
  exit 0
fi
echo "zk-ready: node has not joined a quorum" >&2
exit 1
