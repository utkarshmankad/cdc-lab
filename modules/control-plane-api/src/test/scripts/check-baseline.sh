#!/usr/bin/env bash
# Run from the repository root. Only the disposable database is stopped on exit.
set -euo pipefail
docker compose --env-file .env.example --profile '*' config -q
shellcheck infra/postgres-control-plane/02-api-roles.sh
cid=$(docker run --rm -d --network none --memory 256m -e ICEBERG_CATALOG_DB_PASSWORD=synthetic-test-catalog -e CDC_CP_APP_PASSWORD=synthetic-test-app -e CDC_CP_FLYWAY_PASSWORD=synthetic-test-migration -e POSTGRES_USER=postgres -e POSTGRES_DB=control_plane -e POSTGRES_PASSWORD=synthetic-local-test -v "$PWD/infra/postgres-control-plane:/docker-entrypoint-initdb.d:ro" "$(docker compose --env-file .env.example config --images postgres-control-plane)")
trap 'docker stop "$cid" >/dev/null' EXIT
for _ in {1..30}; do
 if docker exec "$cid" pg_isready -h 127.0.0.1 -U postgres -d control_plane >/dev/null; then break; fi
 sleep 1
done
docker exec -i "$cid" psql -Xq -v ON_ERROR_STOP=1 -U cp_flyway -d control_plane < modules/control-plane-api/src/main/resources/db/migration/V1__control_plane.sql
docker exec -i "$cid" psql -X -v ON_ERROR_STOP=1 -U cp_app_user -d control_plane <<'SQL'
SELECT version();
DO $$
BEGIN
 IF has_schema_privilege('public','CREATE') OR has_database_privilege('iceberg_catalog','CONNECT') OR has_database_privilege('iceberg_catalog_user','control_plane','CONNECT') THEN RAISE EXCEPTION 'isolation failed'; END IF;
 IF (SELECT count(*) FROM information_schema.tables WHERE table_schema='public') <> 7 THEN RAISE EXCEPTION 'missing tables'; END IF;
 INSERT INTO idempotency_records(client_id,idempotency_key,request_method,request_path,request_hash,status) SELECT client,'k','POST','/sources',repeat('a',64),'IN_PROGRESS' FROM unnest(ARRAY['one','two']) client;
 IF (SELECT count(*) FROM idempotency_records WHERE expires_at-created_at=interval '24 hours') <> 2 THEN RAISE EXCEPTION 'invalid scope or retention'; END IF;
 UPDATE idempotency_records SET status='COMPLETED',response_status=201,response_body='{}';
 DELETE FROM idempotency_records;
END $$;
SQL
