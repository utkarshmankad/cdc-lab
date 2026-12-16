#!/usr/bin/env bash
# Entrypoint of both PostgreSQL servers in the TLS stack (docker-compose.tls.yml).
#
# PostgreSQL refuses a private key that others can read or that belongs to another user, so the key
# is first copied into the container with the owner and mode it wants. The server then starts through
# the image's own entrypoint, with the arguments of docker-compose.yml and the TLS settings added.
set -euo pipefail

install -d -o postgres -g postgres -m 0700 /run/postgres-tls
install -o postgres -g postgres -m 0600 /pki/tls.key /run/postgres-tls/tls.key

exec docker-entrypoint.sh "$@" \
  -c ssl=on \
  -c ssl_min_protocol_version=TLSv1.3 \
  -c ssl_cert_file=/pki/tls.crt \
  -c ssl_key_file=/run/postgres-tls/tls.key \
  -c hba_file=/opt/cdc-lab/pg_hba.conf
