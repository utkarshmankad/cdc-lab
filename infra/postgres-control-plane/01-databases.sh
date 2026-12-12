#!/usr/bin/env bash
# postgres-control-plane initialisation (plan.md M04.1, database.md section 4, security.md section 4).
#
# Runs once, from /docker-entrypoint-initdb.d, when the data volume is empty. The entrypoint has
# already created database control_plane (POSTGRES_DB). This script adds the isolated database
# iceberg_catalog for the Iceberg REST JDBC catalog and its role iceberg_catalog_user, which owns
# that database (full access there) and cannot connect to control_plane. The control_plane roles
# (cp_app_user, the Flyway migration role) arrive with control-plane-api in M07.
# The password comes from the container environment (.env) and reaches psql as a variable.
set -euo pipefail

: "${ICEBERG_CATALOG_DB_PASSWORD:?ICEBERG_CATALOG_DB_PASSWORD must be set (iceberg_catalog_user)}"

psql -v ON_ERROR_STOP=1 --no-psqlrc --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
  --set=catalog_pw="$ICEBERG_CATALOG_DB_PASSWORD" <<'SQL'
CREATE ROLE iceberg_catalog_user LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD :'catalog_pw';
CREATE DATABASE iceberg_catalog OWNER iceberg_catalog_user;

-- Isolation: nobody connects to a database unless granted; iceberg_catalog_user gets only its own.
REVOKE ALL ON DATABASE iceberg_catalog FROM PUBLIC;
REVOKE ALL ON DATABASE control_plane FROM PUBLIC;
REVOKE CONNECT ON DATABASE postgres FROM PUBLIC;
GRANT CONNECT ON DATABASE iceberg_catalog TO iceberg_catalog_user;
SQL
