#!/usr/bin/env bash
# One-shot kafka-access of the TLS stack (docker-compose.tls.yml, security.md section 4).
#
# Creates the SCRAM-SHA-512 account of every Kafka client and the least access it needs. The brokers
# deny everything that no ACL allows. Idempotent: safe to run on every `docker compose up`.
# It connects to the brokers' internal listener with the lab-admin certificate, so no account has to
# exist before. Passwords reach the tools through a file, never through an argument.
set -euo pipefail

brokers=kafka-1:9093,kafka-2:9093,kafka-3:9093
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# The stores come from the JVM options in docker-compose.tls.yml, except the client certificate,
# which Kafka's clients take only from their own configuration.
cat >"$work/admin.properties" <<PROPERTIES
security.protocol=SSL
ssl.keystore.type=PKCS12
ssl.keystore.location=/pki/keystore.p12
ssl.keystore.password=${CDC_STORE_PASSWORD:?}
PROPERTIES

account() { # NAME PASSWORD-VARIABLE
  printf 'SCRAM-SHA-512=password=%s\n' "${!2:?}" >"$work/account"
  kafka-configs --bootstrap-server "$brokers" --command-config "$work/admin.properties" \
    --alter --entity-type users --entity-name "$1" --add-config-file "$work/account" >/dev/null
  echo "kafka-access: account $1"
}
allow() { # NAME ACL-OPTION...
  local name="$1"
  shift
  kafka-acls --bootstrap-server "$brokers" --command-config "$work/admin.properties" \
    --add --force --allow-principal "User:$name" "$@" >/dev/null
  echo "kafka-access: $name: $*"
}

account schema-registry CDC_KAFKA_REGISTRY_PASSWORD
account connect CDC_KAFKA_CONNECT_PASSWORD
account cdc-sink CDC_KAFKA_SINK_PASSWORD
account control-plane-api CDC_KAFKA_CONTROL_PLANE_PASSWORD
account kafka-exporter CDC_KAFKA_EXPORTER_PASSWORD
account kafka-ui CDC_KAFKA_UI_PASSWORD

# Schema Registry: its own log and leader election.
allow schema-registry --operation All --topic _schemas --group schema-registry
allow schema-registry --operation Describe --topic __consumer_offsets
# Connect: its own three topics and worker group, and the topics that Debezium writes.
allow connect --operation All --resource-pattern-type prefixed --topic connect- --group cdc-connect-cluster
allow connect --operation Create --operation Write --operation Describe --operation DescribeConfigs \
  --resource-pattern-type prefixed --topic cdc.public. --topic __debezium-heartbeat.
# Sink: reads the change topics, writes the dead letters.
allow cdc-sink --operation Read --operation Describe --resource-pattern-type prefixed --topic cdc.public.
allow cdc-sink --operation Read --operation Describe --group cdc-sink
allow cdc-sink --operation Create --operation Write --operation Describe --topic cdc.dlq
# Control plane: indexes the dead letters and sees no other topic.
allow control-plane-api --operation Read --operation Describe --topic cdc.dlq --group control-plane-dlq-indexer
# Monitoring: offsets and groups, no payloads.
allow kafka-exporter --operation Describe --topic '*' --group '*' --cluster
# Kafka UI (profile ui): shows everything, changes nothing.
allow kafka-ui --operation Read --operation Describe --operation DescribeConfigs --topic '*'
allow kafka-ui --operation Describe --group '*'
allow kafka-ui --operation Describe --operation DescribeConfigs --cluster

echo "kafka-access: 6 accounts ready"
