#!/usr/bin/env bash
# pg_delphi end-to-end: PG19 source (pg_jetstream + pg_delphi) -> NATS 2.15 -> Delphi (in-process, own PG).
#   PG_SOURCE_IMAGE   PG19 image that has (or will get) the extensions   (default aether-postgres:19.0)
#   DELPHI_PG_IMAGE   Delphi's database image (pg_textsearch/bm25)
#   PG_JETSTREAM=stub use the SQL-surface stub + test relay instead of a real pg_jetstream in the image
#   PG_JETSTREAM_SO   a pg_jetstream.so built for the image's PG19 (+ PG_JETSTREAM_SRC, its source tree for
#                     the control/SQL files) to install when the image does not ship pg_jetstream yet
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
run=""
remove() { docker rm -f $p-src $p-delphi $p-nats >/dev/null 2>&1 || true; }
cleanup() { rm -rf "$run"; [[ "${KEEP:-}" == 1 ]] || remove; }
trap cleanup EXIT
remove; run="$(mktemp -d)"

# Per-run nkey for the source database's pg_jetstream worker (never committed).
mkdir -p "$run/pg_jetstream"
nats auth nkey gen user --output="$run/pg_jetstream/pgsource.nk" >/dev/null
chmod 755 "$run/pg_jetstream"; chmod 644 "$run/pg_jetstream/pgsource.nk"   # test-only key, read by uid 26
sed "s/PGSOURCE_NKEY_PUBLIC/$(nats auth nkey show "$run/pg_jetstream/pgsource.nk")/" "$here/nats/nats.conf" > "$run/nats.conf"
docker create --name $p-nats -p 127.0.0.1:54222:4222 "$NATS_IMAGE" -c /etc/nats/nats.conf >/dev/null
docker cp -q "$run/nats.conf" $p-nats:/etc/nats/nats.conf
docker start $p-nats >/dev/null
docker run -d --name $p-delphi -p 127.0.0.1:54532:5432 -e POSTGRES_USER=delphi -e POSTGRES_PASSWORD=delphi -e POSTGRES_DB=delphi \
  "$DELPHI_PG_IMAGE" postgres -c shared_preload_libraries=pg_textsearch -c pg_textsearch.memory_limit=64MB >/dev/null
nats_ip="$(docker inspect -f '{{.NetworkSettings.IPAddress}}' $p-nats)"
# Real pg_jetstream: the worker probes DELPHI_INGEST on connect (Delphi creates it; the worker retries until
# then) and publishes to any subject the NATS user may publish to.
docker create --name $p-src -p 127.0.0.1:54533:5432 --entrypoint /bin/sh "$PG_SOURCE_IMAGE" /pg-run.sh \
  -c cluster_name=pgd-e2e -c wal_level=logical -c max_replication_slots=8 -c max_wal_senders=8 \
  -c shared_preload_libraries=pg_jetstream -c "output_plugin_libraries=pgoutput, pg_jetstream" \
  -c pg_jetstream.stream_name=DELPHI_INGEST \
  -c pg_jetstream.reconnect_min_ms=200 -c pg_jetstream.reconnect_max_ms=2000 \
  -c "pg_jetstream.nats_urls=nats://$nats_ip:4222" -c pg_jetstream.nats_nkey_file=/etc/pg_jetstream/pgsource.nk >/dev/null
docker cp -q "$here/pg-run.sh" $p-src:/pg-run.sh
docker cp -q "$run/pg_jetstream" $p-src:/etc/pg_jetstream
if [[ -n "${PG_JETSTREAM_SO:-}" && "$PG_JETSTREAM" != stub ]]; then
  lib="$(docker run --rm --entrypoint pg_config "$PG_SOURCE_IMAGE" --pkglibdir)"
  share="$(docker run --rm --entrypoint pg_config "$PG_SOURCE_IMAGE" --sharedir)/extension"
  docker cp -q "$PG_JETSTREAM_SO" "$p-src:$lib/pg_jetstream.so"
  docker cp -q "$PG_JETSTREAM_SRC/pg_jetstream.control" "$p-src:$share/"
  for f in "$PG_JETSTREAM_SRC"/sql/pg_jetstream--*.sql; do docker cp -q "$f" "$p-src:$share/"; done
fi
docker start $p-src >/dev/null 2>&1 || true
sleep 1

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
if [[ -z "${stub:-}" ]]; then
  echo "pg_delphi e2e: using the real pg_jetstream"
  docker exec $p-src psql -U postgres -d pgd -qc 'CREATE EXTENSION pg_jetstream' >/dev/null
  # Point the worker at pgd only now that it exists: pg_jetstream 0.2.0 (01f37a3) multiplies workers
  # for a configured database whose worker exits (postmaster bgw_restart_time plus launcher respawn),
  # and the copies fight over the slot.
  docker exec $p-src psql -U postgres -qc "ALTER SYSTEM SET pg_jetstream.databases = 'pgd'" -c 'SELECT pg_reload_conf()' >/dev/null
  # Messages are captured only once the database's slot exists.
  for i in $(seq 1 120); do
    [[ "$(docker exec $p-src psql -U postgres -d pgd -Atc "SELECT count(*) FROM pg_replication_slots WHERE database = 'pgd'")" == 1 ]] && break
    [[ $i == 120 ]] && { echo "pg_jetstream slot never appeared"; docker logs --tail 40 $p-src; exit 1; }
    sleep 0.5
  done
fi

cd "$root"
DELPHI_TEST_DSN="postgres://delphi:delphi@127.0.0.1:54532/delphi?sslmode=disable" \
PG_DELPHI_SOURCE_DSN="postgres://postgres@127.0.0.1:54533/pgd?sslmode=disable" \
DELPHI_TEST_NATS_URL="nats://delphi:delphi@127.0.0.1:54222" \
DELPHI_TEST_NATS_LIMITED_URL="nats://other:other@127.0.0.1:54222" \
PG_DELPHI_NATS_CONTAINER="$p-nats" \
PG_DELPHI_E2E_REPORT="${PG_DELPHI_E2E_REPORT:-$ext/test/e2e-report.json}" \
  go test ./internal/e2e/ -run 'TestPGDelphi' -count=1 -v -timeout 20m "$@"
