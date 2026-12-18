# aether-postgres integration guide

These instructions are for the `aether-postgres` owner, to add `pg_delphi` to the CNPG PostgreSQL 19
image. **Do not apply them directly from this repository.**

pg_delphi is pure SQL: there is nothing to compile and no `.so`. It needs `pg_jetstream`, at the
same image revision.

## 1. Pin the source tarball

```sh
cd ~/projects/delphi
task pg-delphi:package REF=<COMMIT>     # dist/pg_delphi-0.1.0-<commit>.tar.gz + .sha256
cp dist/pg_delphi-0.1.0-<commit>.tar.gz ~/projects/aether-postgres/build/pg-delphi.tar.gz
```

The archive's timestamps are pinned to the commit time, so a commit always yields the same tar. The gzip bytes can differ between git versions, so pin the tarball you commit to `build/`, not one rebuilt elsewhere.

## 2. Dockerfile stanza

```dockerfile
# pg_delphi <COMMIT>: pure SQL; needs pg_jetstream in the same image.
FROM dev AS delphi
WORKDIR /src
COPY build/pg-delphi.tar.gz ./
RUN echo '<SHA256>  pg-delphi.tar.gz' | sha256sum -c - && tar xzf pg-delphi.tar.gz --strip-components=1
```

In the `runtime` stage:

```dockerfile
COPY --from=delphi /src/pg_delphi.control /src/sql/pg_delphi--*.sql /usr/share/postgresql/19/extension/
COPY --from=delphi /src/test/ /usr/local/share/pg-delphi/tests/
```

## 3. Qualification

The image's test stage should run the SQL suites against the image itself:

```sh
PG_IMAGE=aether-postgres:<tag> bash /usr/local/share/pg-delphi/tests/run_sql.sh
```

These suites use the pg_jetstream SQL stub, because they assert on what is published. When the
image's real pg_jetstream is preloaded, Delphi's `task pg-delphi:e2e` uses it automatically and
checks delivery through NATS end to end.

## 4. CNPG `Cluster` configuration

pg_delphi itself needs nothing. pg_jetstream's settings are in its own integration guide. The ones
pg_delphi depends on:

```yaml
parameters:
  wal_level: logical
  pg_jetstream.max_message_bytes: "900000"     # pg_delphi keeps records under 85% of this
  pg_jetstream.oversize_policy: "error"         # pg_delphi pre-truncates, so this never fires for it
  cron.database_name: "postgres"                # optional: delphi.enable_maintenance() uses schedule_in_database
```

## 5. Per-database setup

See [onboarding.md](onboarding.md): `CREATE EXTENSION pg_delphi`, the `role_subjects` grants and a
NATS user per database.

## Upgrades

Each release ships `pg_delphi--<old>--<new>.sql` scripts, applied with `ALTER EXTENSION pg_delphi
UPDATE`. Generated per-table functions are re-created by re-running `delphi.sync()` with the stored
options:

```sql
SELECT delphi.sync_internal(relid, collection, options) FROM delphi.syncs;
```
