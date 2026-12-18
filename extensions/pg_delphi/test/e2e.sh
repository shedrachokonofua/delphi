#!/usr/bin/env bash
# pg_delphi end-to-end: PG19 source (pg_jetstream + pg_delphi) -> NATS 2.15 -> Delphi (in-process, own PG).
#   PG_SOURCE_IMAGE   PG19 image that has (or will get) the extensions   (default aether-postgres:19.0)
#   DELPHI_PG_IMAGE   Delphi's database image (pg_textsearch/bm25)
#   PG_JETSTREAM=stub use the SQL-surface stub + test relay instead of a real pg_jetstream in the image
#   KEEP=1            leave containers running
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
ext="$here/.."
root="$(cd "$ext/../.." && pwd)"
PG_SOURCE_IMAGE="${PG_SOURCE_IMAGE:-aether-postgres:19.0}"
DELPHI_PG_IMAGE="${DELPHI_PG_IMAGE:-delphi-test-pg18:m0}"   # task m0:pg-build
NATS_IMAGE="${NATS_IMAGE:-nats:2.15-alpine}"
PG_JETSTREAM="${PG_JETSTREAM:-auto}"
p=pgd-e2e
cleanup() { [[ "${KEEP:-}" == 1 ]] || docker rm -f $p-src $p-delphi $p-nats >/dev/null 2>&1 || true; }
trap cleanup EXIT
cleanup

docker run -d --name $p-nats -p 127.0.0.1:54222:4222 -v "$here/nats/nats.conf:/etc/nats/nats.conf:ro" "$NATS_IMAGE" -c /etc/nats/nats.conf >/dev/null
docker run -d --name $p-delphi -p 127.0.0.1:54532:5432 -e POSTGRES_USER=delphi -e POSTGRES_PASSWORD=delphi -e POSTGRES_DB=delphi \
  "$DELPHI_PG_IMAGE" postgres -c shared_preload_libraries=pg_textsearch -c pg_textsearch.memory_limit=64MB >/dev/null
docker run -d --name $p-src -p 127.0.0.1:54533:5432 --entrypoint /bin/sh -v "$here/pg-run.sh:/pg-run.sh:ro" "$PG_SOURCE_IMAGE" \
  /pg-run.sh -c cluster_name=pgd-e2e -c wal_level=logical -c shared_preload_libraries=pg_jetstream \
  -c pg_jetstream.nats_url=nats://pgsource:pgsource@$(docker inspect -f '{{.NetworkSettings.IPAddress}}' $p-nats):4222 >/dev/null 2>&1 || true

has_real() { docker exec $p-src sh -c 'ls "$(pg_config --pkglibdir)"/pg_jetstream.so' >/dev/null 2>&1; }
if [[ "$PG_JETSTREAM" == stub ]] || { [[ "$PG_JETSTREAM" == auto ]] && ! has_real; }; then
  echo "pg_delphi e2e: using the pg_jetstream SQL-surface stub + Go relay"
  docker rm -f $p-src >/dev/null
  docker run -d --name $p-src -p 127.0.0.1:54533:5432 --entrypoint /bin/sh -v "$here/pg-run.sh:/pg-run.sh:ro" "$PG_SOURCE_IMAGE" /pg-run.sh -c cluster_name=pgd-e2e >/dev/null
  stub=1
fi
for _ in $(seq 1 120); do docker exec $p-src pg_isready -U postgres >/dev/null 2>&1 && break; sleep 0.5; done
for _ in $(seq 1 120); do docker exec $p-delphi pg_isready -U delphi -d delphi >/dev/null 2>&1 && break; sleep 0.5; done
sleep 1
X="$(docker exec $p-src pg_config --sharedir)/extension"
install() { docker cp -q "$1" "$p-src:/tmp/$(basename "$1")"; docker exec -u 0 $p-src cp "/tmp/$(basename "$1")" "$X/"; }
install "$ext/pg_delphi.control"; install "$ext/sql/pg_delphi--0.1.0.sql"
if [[ -n "${stub:-}" ]]; then install "$here/jetstream_stub/pg_jetstream.control"; install "$here/jetstream_stub/pg_jetstream--0.1.0.sql"; fi
docker exec $p-src psql -U postgres -qc 'CREATE DATABASE pgd' >/dev/null

cd "$root"
DELPHI_TEST_DSN="postgres://delphi:delphi@127.0.0.1:54532/delphi?sslmode=disable" \
PG_DELPHI_SOURCE_DSN="postgres://postgres@127.0.0.1:54533/pgd?sslmode=disable" \
DELPHI_TEST_NATS_URL="nats://delphi:delphi@127.0.0.1:54222" \
DELPHI_TEST_NATS_LIMITED_URL="nats://other:other@127.0.0.1:54222" \
PG_DELPHI_NATS_CONTAINER="$p-nats" \
PG_DELPHI_E2E_REPORT="${PG_DELPHI_E2E_REPORT:-$ext/test/e2e-report.json}" \
  go test ./internal/e2e/ -run 'TestPGDelphi' -count=1 -v -timeout 20m "$@"
