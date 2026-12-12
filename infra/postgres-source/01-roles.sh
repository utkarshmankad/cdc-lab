#!/usr/bin/env bash
# postgres-source initialisation, step 1: least-privilege login roles (security.md section 4).
#
# Runs once, from /docker-entrypoint-initdb.d, when the data volume is empty. Passwords come from
# the container environment (.env, synthetic local values; see .env.example) and are passed to
# psql as variables, so they never appear in SQL text, logs or process arguments.
# Table privileges are granted in 02-retail-schema.sql, after the tables exist.
set -euo pipefail

: "${CDC_SOURCE_DB_PASSWORD:?CDC_SOURCE_DB_PASSWORD must be set (debezium_replicator)}"
: "${CDC_SIGNAL_WRITER_PASSWORD:?CDC_SIGNAL_WRITER_PASSWORD must be set (cp_signal_writer)}"
: "${CDC_SLOT_ADMIN_PASSWORD:?CDC_SLOT_ADMIN_PASSWORD must be set (cp_slot_admin)}"
: "${CDC_TRAFFIC_GEN_PASSWORD:?CDC_TRAFFIC_GEN_PASSWORD must be set (traffic_gen_user)}"
: "${CDC_SCHEMA_EVOLVER_PASSWORD:?CDC_SCHEMA_EVOLVER_PASSWORD must be set (schema_evolver)}"
: "${CDC_PG_EXPORTER_PASSWORD:?CDC_PG_EXPORTER_PASSWORD must be set (postgres_exporter)}"

psql -v ON_ERROR_STOP=1 --no-psqlrc --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  --set=debezium_pw="$CDC_SOURCE_DB_PASSWORD" \
  --set=signal_pw="$CDC_SIGNAL_WRITER_PASSWORD" \
  --set=slot_pw="$CDC_SLOT_ADMIN_PASSWORD" \
  --set=traffic_pw="$CDC_TRAFFIC_GEN_PASSWORD" \
  --set=evolver_pw="$CDC_SCHEMA_EVOLVER_PASSWORD" \
  --set=exporter_pw="$CDC_PG_EXPORTER_PASSWORD" <<'SQL'
-- Every role: no superuser, no role or database creation.
CREATE ROLE debezium_replicator LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'debezium_pw';
CREATE ROLE cp_signal_writer    LOGIN NOREPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'signal_pw';
CREATE ROLE cp_slot_admin       LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'slot_pw';
CREATE ROLE traffic_gen_user    LOGIN NOREPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'traffic_pw';
CREATE ROLE schema_evolver      LOGIN NOREPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'evolver_pw';
CREATE ROLE postgres_exporter   LOGIN NOREPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'exporter_pw';
GRANT pg_monitor TO postgres_exporter;

-- Only these roles may connect to the retail database; nobody but the owner may create objects.
REVOKE ALL ON DATABASE retail FROM PUBLIC;
REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;
GRANT CONNECT ON DATABASE retail
  TO debezium_replicator, cp_signal_writer, cp_slot_admin, traffic_gen_user, schema_evolver, postgres_exporter;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
SQL
