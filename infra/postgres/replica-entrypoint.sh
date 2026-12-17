#!/usr/bin/env bash
set -euo pipefail

export PGPASSWORD="${PG_REPLICATOR_PASSWORD:-replicator_secret}"

if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "Waiting for pg-primary..."
  until pg_isready -h pg-primary -p 5432 -U "${POSTGRES_USER:-lunchflow}"; do
    sleep 1
  done

  echo "Running pg_basebackup from pg-primary..."
  rm -rf "$PGDATA"/*
  pg_basebackup -h pg-primary -p 5432 -U replicator -D "$PGDATA" -Fp -Xs -P -R
  chmod 0700 "$PGDATA"
  echo "pg_basebackup complete. Starting streaming standby."
fi

exec docker-entrypoint.sh postgres -c hot_standby=on
