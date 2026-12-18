#!/bin/sh
# Entrypoint for CNPG-style images (aether-postgres, cloudnative-pg) in local tests: initdb on first
# start, trust auth on the container network, then exec postgres with any extra "-c k=v" arguments.
set -eu
export PGDATA="${PGDATA:-/var/lib/postgresql/data/pgdata}"
BIN="$(ls -d /usr/lib/postgresql/*/bin | sort -V | tail -1)"
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  mkdir -p "$PGDATA"
  "$BIN/initdb" -D "$PGDATA" -U postgres --auth=trust --encoding=UTF8 --locale=C.UTF-8 >/dev/null
  echo "listen_addresses = '*'" >> "$PGDATA/postgresql.conf"
  echo "host all all 0.0.0.0/0 trust" >> "$PGDATA/pg_hba.conf"
fi
exec "$BIN/postgres" -D "$PGDATA" "$@"
