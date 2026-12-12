#!/usr/bin/env bash
# Docker healthcheck for zookeeper-1..3 (mounted read-only at /opt/cdc-lab/zk-ready.sh).
#
# Sends the `srvr` four-letter command (whitelisted in docker-compose.yml) and passes only
# when this node reports "Mode: leader" or "Mode: follower", i.e. it has joined a quorum.
# A standalone or still-electing node does not pass. No JVM is started.
set -euo pipefail

port="${1:-2181}"

exec 3<>"/dev/tcp/127.0.0.1/${port}"
printf 'srvr' >&3
reply="$(timeout 5 cat <&3)"
exec 3<&-

if grep -Eq '^Mode: (leader|follower)$' <<<"$reply"; then
  exit 0
fi
echo "zk-ready: node has not joined a quorum" >&2
exit 1
