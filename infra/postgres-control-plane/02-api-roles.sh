#!/usr/bin/env bash
# Run after 01-databases.sh on new volumes, or once explicitly on an existing M04 volume.
set -euo pipefail
: "${CDC_CP_APP_PASSWORD:?required}" "${CDC_CP_FLYWAY_PASSWORD:?required}"
psql -X -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname control_plane <<'SQL'
\getenv app_password CDC_CP_APP_PASSWORD
\getenv migration_password CDC_CP_FLYWAY_PASSWORD
BEGIN;
CREATE ROLE cp_app_user LOGIN PASSWORD :'app_password';
CREATE ROLE cp_flyway LOGIN PASSWORD :'migration_password';
GRANT CONNECT ON DATABASE control_plane TO cp_app_user, cp_flyway;
REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO cp_app_user;
GRANT USAGE, CREATE ON SCHEMA public TO cp_flyway;
COMMIT;
SQL
