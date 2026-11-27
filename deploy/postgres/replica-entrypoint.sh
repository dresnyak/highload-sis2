#!/bin/sh
# Read replica: on first start clone the primary with pg_basebackup, then run as a hot standby
# that streams WAL from the primary (asynchronous replication -> eventual consistency, NFR-6).
set -eu

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "replica: cloning primary ${PRIMARY_HOST}"
  until PGPASSWORD="$REPLICATION_PASSWORD" pg_basebackup \
      -h "$PRIMARY_HOST" -U replicator -D "$PGDATA" \
      --slot=replica1 --wal-method=stream --write-recovery-conf --checkpoint=fast; do
    echo "replica: primary not ready, retrying"
    rm -rf "${PGDATA:?}"/*
    sleep 2
  done
  chmod 700 "$PGDATA"
fi

# hot_standby_feedback: without it VACUUM on the primary can cancel long reads on the replica
# ("conflict with recovery"), which k6 would see as errors.
exec postgres \
  -c hot_standby=on \
  -c hot_standby_feedback=on \
  "$@"
