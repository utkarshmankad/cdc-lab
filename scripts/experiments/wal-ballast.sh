#!/usr/bin/env bash
# Grow the WAL that the paused connector's slot retains (testing.md section 8, experiment 1).
#
# public.wal_ballast is outside the publication, so the churn produces WAL but no CDC event. Each
# batch inserts 4,096 incompressible rows of 4 KiB and deletes them again.
# Usage: wal-ballast.sh [target bytes]   (default 1.1 GiB, above the 1 GiB alert threshold)
set -euo pipefail

target="${1:-1181116007}"
[[ "$target" =~ ^[0-9]+$ ]] || { echo "wal-ballast: the target must be a number of bytes" >&2; exit 2; }
slot="debezium_retail_slot"

sql() {
  # shellcheck disable=SC2016  # the password is expanded inside the container
  docker exec -i postgres-source sh -ec 'export PGPASSWORD="$CDC_TRAFFIC_GEN_PASSWORD"
    exec psql -XqAt -v ON_ERROR_STOP=1 -h 127.0.0.1 -U traffic_gen_user -d retail'
}

# A batch writes about 17 MiB of WAL, so 1.1 GiB takes about 70. The bound protects the disk when the
# slot keeps moving. That is how a running connector shows: "active" is true for a paused one too.
for ((batch = 1; batch <= 128; batch++)); do
  retained="$(sql <<SQL
SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint
FROM pg_replication_slots WHERE slot_name = '${slot}';
SQL
)"
  if [[ -z "$retained" ]]; then
    echo "wal-ballast: slot ${slot} does not exist or retains no WAL; register the source first" >&2
    exit 1
  fi
  if ((retained > target)); then
    echo "wal-ballast: ${retained} bytes retained after $((batch - 1)) batches"
    exit 0
  fi
  sql <<'SQL'
WITH filler AS MATERIALIZED (
  SELECT string_agg(md5(random()::text), '') AS text FROM generate_series(1, 128))
INSERT INTO wal_ballast (filler) SELECT text FROM filler, generate_series(1, 4096);
DELETE FROM wal_ballast;
SQL
  sleep 1 # Spread the writes: a burst stalls the checkpoints, and with them the load, on a slow disk.
done
echo "wal-ballast: the target was not reached; is the connector paused?" >&2
exit 1
