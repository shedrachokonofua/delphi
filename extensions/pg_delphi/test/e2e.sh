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
remove() { docker rm -f $p-src $p-delphi $p-nats >/dev/null 2>&1 || true; docker network rm $p-net >/dev/null 2>&1 || true; }
cleanup() { rm -rf "$run"; [[ "${KEEP:-}" == 1 ]] || remove; }
trap cleanup EXIT
remove; run="$(mktemp -d)"

# Keyless NATS auth, as in Aether: a per-run CA stands in for step-ca, and every client is mapped by
# the SPIFFE URI in its certificate (verify_and_map). Nothing here is a password, nkey or creds file.
tls="$run/tls"; mkdir -p "$tls"
ec() { openssl ecparam -name prime256v1 -genkey -noout -out "$1" 2>/dev/null; }
ec "$tls/ca.key"
openssl req -x509 -new -sha256 -key "$tls/ca.key" -subj /CN=pg-delphi-e2e-ca -days 1 -out "$tls/ca.crt" 2>/dev/null
issue() { # name subjectAltName extendedKeyUsage
  ec "$tls/$1.key"
  openssl req -new -sha256 -key "$tls/$1.key" -subj "/CN=$1" -out "$tls/$1.csr" 2>/dev/null
  printf 'subjectAltName=%s\nextendedKeyUsage=%s\nkeyUsage=digitalSignature\n' "$2" "$3" > "$tls/$1.ext"
  openssl x509 -req -sha256 -in "$tls/$1.csr" -CA "$tls/ca.crt" -CAkey "$tls/ca.key" -CAcreateserial -days 1 \
    -extfile "$tls/$1.ext" -out "$tls/$1.crt" 2>/dev/null
}
issue server "DNS:$p-nats,DNS:localhost,IP:127.0.0.1" serverAuth
issue delphi "URI:spiffe://e2e.test/nats/delphi/server" clientAuth
issue pgsource "URI:spiffe://e2e.test/nats/delphi/source/pgd" clientAuth
issue other "URI:spiffe://e2e.test/nats/delphi/source/other" clientAuth
chmod 755 "$tls"; chmod 644 "$tls"/*   # test-only, read by the nats and postgres (uid 26) users
docker network create $p-net >/dev/null 2>&1 || true
docker create --name $p-nats --network $p-net -p 127.0.0.1:54222:4222 "$NATS_IMAGE" -c /etc/nats/nats.conf >/dev/null
docker cp -q "$here/nats/nats.conf" $p-nats:/etc/nats/nats.conf
docker cp -q "$tls" $p-nats:/etc/nats/tls
docker start $p-nats >/dev/null
docker run -d --name $p-delphi -p 127.0.0.1:54532:5432 -e POSTGRES_USER=delphi -e POSTGRES_PASSWORD=delphi -e POSTGRES_DB=delphi \
  "$DELPHI_PG_IMAGE" postgres -c shared_preload_libraries=pg_textsearch -c pg_textsearch.memory_limit=64MB >/dev/null
# Real pg_jetstream: the worker probes DELPHI_INGEST on connect (Delphi creates it; the worker retries until
# then) and publishes to any subject the NATS user may publish to.
docker create --name $p-src --network $p-net -p 127.0.0.1:54533:5432 --entrypoint /bin/sh "$PG_SOURCE_IMAGE" /pg-run.sh \
  -c cluster_name=pgd-e2e -c wal_level=logical -c max_replication_slots=8 -c max_wal_senders=8 \
  -c shared_preload_libraries=pg_jetstream -c "output_plugin_libraries=pgoutput, pg_jetstream" \
  -c pg_jetstream.stream_name=DELPHI_INGEST -c pg_jetstream.auto_create_stream=off \
  -c pg_jetstream.databases=pgd \
  -c pg_jetstream.reconnect_min_ms=200 -c pg_jetstream.reconnect_max_ms=2000 \
  -c "pg_jetstream.nats_urls=tls://$p-nats:4222" -c pg_jetstream.nats_tls_ca_file=/etc/pg_jetstream/ca.crt \
  -c pg_jetstream.nats_tls_cert_file=/etc/pg_jetstream/pgsource.crt -c pg_jetstream.nats_tls_key_file=/etc/pg_jetstream/pgsource.key >/dev/null
docker cp -q "$here/pg-run.sh" $p-src:/pg-run.sh
docker cp -q "$tls" $p-src:/etc/pg_jetstream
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
  # pgd was listed in pg_jetstream.databases before it existed, so this also covers the 0.2.0
  # duplicate-worker bug (fixed in 0.2.1): exactly one worker must own the slot below.
  # Messages are captured only once the database's slot exists.
  for i in $(seq 1 120); do
    [[ "$(docker exec $p-src psql -U postgres -d pgd -Atc "SELECT count(*) FROM pg_replication_slots WHERE database = 'pgd'")" == 1 ]] && break
    [[ $i == 120 ]] && { echo "pg_jetstream slot never appeared"; docker logs --tail 40 $p-src; exit 1; }
    sleep 0.5
  done
  sleep 6 # longer than 0.2.0's bgw_restart_time (5 s): a duplicate would have appeared by now
  workers="$(docker exec $p-src psql -U postgres -Atc "SELECT count(*) FROM pg_stat_activity WHERE datname = 'pgd' AND backend_type ILIKE '%jetstream%'")"
  [[ "$workers" == 1 ]] || { echo "expected 1 pg_jetstream worker for pgd, found $workers"; docker logs --tail 40 $p-src; exit 1; }
fi

cd "$root"
DELPHI_TEST_DSN="postgres://delphi:delphi@127.0.0.1:54532/delphi?sslmode=disable" \
PG_DELPHI_SOURCE_DSN="postgres://postgres@127.0.0.1:54533/pgd?sslmode=disable" \
DELPHI_TEST_NATS_URL="tls://127.0.0.1:54222" \
DELPHI_TEST_NATS_LIMITED_URL="tls://127.0.0.1:54222" \
PG_DELPHI_NATS_TLS_DIR="$tls" \
PG_DELPHI_NATS_CONTAINER="$p-nats" \
PG_DELPHI_E2E_REPORT="${PG_DELPHI_E2E_REPORT:-$ext/test/e2e-report.json}" \
  go test ./internal/e2e/ -run 'TestPGDelphi' -count=1 -v -timeout 20m "$@"
