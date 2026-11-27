#!/bin/sh
# Runs once, when the primary initialises an empty data directory.
# Creates the role and the physical slot the streaming replica connects with.
set -eu

psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" <<SQL
CREATE ROLE replicator WITH REPLICATION LOGIN PASSWORD '${REPLICATION_PASSWORD}';
-- The slot makes the primary keep WAL until the replica has received it, so the replica
-- cannot fall irrecoverably behind during the 10M-row seed.
SELECT pg_create_physical_replication_slot('replica1');
SQL

echo "host replication replicator all scram-sha-256" >> "$PGDATA/pg_hba.conf"
