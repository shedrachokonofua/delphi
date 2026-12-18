#!/usr/bin/env bash
# pg_delphi SQL suites on PostgreSQL 19, each in a fresh database, against the pg_jetstream stub.
#   PG_IMAGE (default aether-postgres:19.0)
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"; ext="$here/.."
PG_IMAGE="${PG_IMAGE:-aether-postgres:19.0}"
c=pgd-sql-$$
trap 'docker rm -f $c >/dev/null 2>&1 || true' EXIT
docker run -d --name $c --entrypoint /bin/sh -v "$here/pg-run.sh:/pg-run.sh:ro" "$PG_IMAGE" /pg-run.sh -c cluster_name=pgd-test >/dev/null
for _ in $(seq 1 120); do docker exec $c pg_isready -U postgres >/dev/null 2>&1 && break; sleep 0.5; done
X="$(docker exec $c pg_config --sharedir)/extension"
for f in "$ext/pg_delphi.control" "$ext"/sql/pg_delphi--*.sql "$here/jetstream_stub/pg_jetstream.control" "$here/jetstream_stub/pg_jetstream--0.1.0.sql"; do
  docker cp -q "$f" "$c:/tmp/$(basename "$f")"; docker exec -u 0 $c cp "/tmp/$(basename "$f")" "$X/"
done
docker exec $c psql -U postgres -qc "SELECT version()" -At
fail=0
for s in "$here"/sql/[0-9][1-9]_*.sql; do
  n="$(basename "$s" .sql)"; db="t_${n%%_*}"
  docker exec $c psql -U postgres -qc "DROP DATABASE IF EXISTS $db" -c "CREATE DATABASE $db" >/dev/null
  docker exec $c sh -c 'psql -U postgres -qc "DROP ROLE IF EXISTS app_owner, app_writer, stranger" >/dev/null 2>&1; psql -U postgres -c "DROP OWNED BY app_owner, app_writer, stranger" >/dev/null 2>&1' || true
  if cat "$here/sql/00_helpers.sql" "$s" | docker exec -i $c psql -U postgres -d $db -v ON_ERROR_STOP=1 -qAt >/tmp/pgd-$n.out 2>&1; then
    tail -1 /tmp/pgd-$n.out
  else
    echo "FAIL $n"; tail -15 /tmp/pgd-$n.out; fail=1
  fi
done
exit $fail
