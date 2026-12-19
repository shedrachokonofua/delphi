# pg_delphi

`pg_delphi` makes a PostgreSQL table searchable in [Delphi](../../README.md) with one SQL call. It is
pure SQL and PL/pgSQL, with nothing to compile, and it sits on top of
[`pg_jetstream`](https://gitlab.home.shdr.ch/so/pg-jetstream).

```sql
SELECT delphi.sync('public.notes', collection => 'orion.notes', title => 'title', text => 'body');
```

Postgres stays the source of truth and never calls Delphi. A trigger maps each change inside the
writing transaction and hands it to `jetstream.publish`, which writes a logical WAL message.
pg_jetstream delivers it to NATS JetStream after COMMIT, and never after ROLLBACK. Delphi consumes it
through its `delphi.ingest.<collection>.<op>` contract ([AsyncAPI](../../api/asyncapi.yaml)). If NATS
or Delphi is down, search falls behind, but writes never fail because of it.

```
UPDATE notes ──trigger──► delphi.record() ──jetstream.publish(raw)──► WAL message
                                                                         │ after COMMIT
                         Delphi ◄── DELPHI_INGEST / DELPHI_CONTROL ◄── NATS JetStream (mTLS)
```

**Status:** 0.1.0. It runs on PostgreSQL 19.0 (`aether-postgres:19.0`) with pg_jetstream 0.2.0,
NATS 2.15 and Delphi `main`. Every guarantee below has a test, and the [invariant
registry](docs/invariants.md) maps each one to code and evidence. The design and its rejected
alternatives are in [docs/design.md](docs/design.md).

## Contents

- [Quickstart](#quickstart)
- [SQL reference](#sql-reference)
- [Mapping](#mapping)
- [Guarantees](#guarantees)
- [Observability and tracing](#observability-and-tracing)
- [Security model](#security-model)
- [Errors](#errors)
- [Performance](#performance)
- [Testing and verification](#testing-and-verification)
- [Documentation](#documentation)
- [Limits and known issues](#limits-and-known-issues)

## Quickstart

**1. Server settings.** pg_jetstream needs a preload and logical WAL. NATS auth is keyless: the
worker presents a short-lived step-ca client certificate, and NATS maps the certificate's SPIFFE URI
to a NATS user (`verify_and_map`). No password, nkey or creds file is involved.

```ini
wal_level = logical
shared_preload_libraries = 'pg_jetstream'
output_plugin_libraries = 'pgoutput, pg_jetstream'
pg_jetstream.databases = 'app'                         # list a database only once it exists
pg_jetstream.nats_urls = 'tls://aether-nats.events.svc.cluster.local:4222'
pg_jetstream.nats_tls_ca_file = '/projected/nats/ca.crt'
pg_jetstream.nats_tls_cert_file = '/projected/nats/tls.crt'
pg_jetstream.nats_tls_key_file = '/projected/nats/tls.key'
pg_jetstream.stream_name = 'DELPHI_INGEST'             # looked up on connect
```

**2. Delphi.** Set `DELPHI_NATS_INGEST_ENABLED=true` (the default) and
`DELPHI_NATS_CONTROL_ENABLED=true`. The second setting lets sources create collections and run
fenced reconciles.

**3. Extensions and grants**, once per database:

```sql
CREATE EXTENSION pg_delphi CASCADE;            -- installs pg_jetstream too
GRANT jetstream_publisher TO app_owner;
INSERT INTO jetstream.role_subjects (role_name, subject_prefix) VALUES
  ('app_owner', 'delphi.ingest.app'), ('app_owner', 'delphi.control.app');
```

**4. Sync**, as the table owner:

```sql
SELECT delphi.sync('public.notes',
    collection => 'app.notes',
    title      => 'title',
    text       => 'body',
    fields     => '{category, archived, updated_at, words int64 := length(body)}',
    tags       => 'tags',
    links      => '{parent_id -> app.notes as parent}',
    parent     => 'parent_id::text',
    scope      => 'owner_id',
    "where"    => 'NOT deleted');

SELECT collection, state, backfill_pct, jetstream_lag_seconds, last_error FROM delphi.status;
```

Tables up to `inline_backfill_max` rows (20 000 by default) are backfilled inside `sync`. Larger
tables are backfilled by `CALL delphi.backfill('public.notes')` or by `delphi.maintain()`.
[docs/onboarding.md](docs/onboarding.md) has the full procedure: the NATS user and certificate,
the CNPG mount, the network policy, and the Orion cutover.

## SQL reference

| Call | What it does |
|---|---|
| `delphi.sync(tbl, collection, ...)` | Create or update the collection, install triggers, and backfill. Re-running it replaces the mapping. |
| `CALL delphi.backfill(tbl [, batch_size])` | Resumable backfill. It commits after each primary-key batch and resumes from its checkpoint after a crash. |
| `CALL delphi.reconcile(tbl [, force, allow_mass_delete, max_delete_pct, page_size])` | Fenced full comparison. Delphi repairs anything missing, stale or orphaned. |
| `CALL delphi.resync(tbl [, allow_mass_delete])` | `reconcile` with `force => true`: re-publishes every row at a new version. |
| `delphi.unsync(tbl [, drop_collection, allow_mass_delete])` | Remove the triggers and generated code, and optionally drop the Delphi collection (guarded). |
| `CALL delphi.maintain()` | Run pending backfills and due reconciles for every sync the caller owns. |
| `delphi.enable_maintenance([cron])` | Schedule `maintain()` with pg_cron (every 5 minutes by default). |
| `delphi.status` | One row per sync: state, backfill progress, reconcile times, last version, pg_jetstream lag and last error. |
| `delphi.record(...)` | The wire record a row maps to. Useful for checking what Delphi will receive. |

`backfill`, `reconcile`, `resync` and `maintain` are procedures. Call them with `CALL`, not
`SELECT`, because they commit as they go and a function cannot.

## Mapping

| `delphi.sync` argument | Meaning |
|---|---|
| `title`, `text` | SQL expressions over the row's columns. |
| `fields` | Each element is `col` or `name [type] := expression`. The type is inferred: bool→`bool`, integers→`int64`, timestamp/date→`timestamptz`, arrays→`keyword[]`, anything else→`keyword`. Override with `keyword`, `keyword[]`, `bool`, `int64`, `timestamptz`, `trgm_text` or `trgm_text[]`. |
| `links` | Each element is `expression -> collection [as relation] [weight N]`. The expression may return one value or an array. The last `->` is the separator, so jsonb's `->` still works inside the expression. |
| `parent` | Expression giving the parent record's external id. |
| `scope` | The field a Delphi grant's `scope_filter` keys on. Same grammar as a `fields` element; emitted as a filterable keyword. |
| `"where"` | Boolean filter. A row that leaves it is deleted from Delphi; a row that enters it is upserted. |
| `tags` | `text` or `text[]` expression. Trimmed, deduplicated and sorted bytewise. |
| `external_id` | Defaults to the primary key. A composite key becomes `a/b`. |
| `skip_embedding`, `description` | Passed through to the Delphi collection. |
| `backfill` | `false` installs the triggers without publishing existing rows. |
| `reconcile_every` | Interval between automatic reconciles. Default `1 day`. |
| `max_text_bytes` | Text is cut on a UTF-8 boundary at this size and flagged. Default 512 KiB. |
| `inline_backfill_max` | Largest table backfilled inside `sync`. Default 20 000 rows. |

Every expression is type-checked against the real table before anything is created. A mapping error
fails the user's write, the same way a CHECK constraint does.

## Guarantees

- **Atomic with the write.** A rolled-back transaction publishes nothing, and a committed one always publishes. An update that changes nothing mapped publishes nothing. (INV-PGD-03)
- **Version order is commit order.** Versions come from `delphi.version_seq` and are taken while the row lock is held. Delphi ignores anything older than what it has, so redelivery, replay and Delphi's concurrent consumers can't reorder state. (INV-PGD-01, INV-DELPHI-01/02)
- **No resurrection.** A delete that overtakes its upsert leaves a versioned tombstone, so the late upsert is dropped. (INV-DELPHI-03)
- **No pointless re-embedding.** Text, title and links feed `content_hash`; fields, tags and parent feed `meta_hash`. A metadata-only change updates filters and facets and reuses the existing embeddings.
- **Safe deletes.** TRUNCATE becomes an empty fenced reconcile, which Delphi refuses past `max_delete_pct` unless you run `CALL delphi.reconcile(tbl, allow_mass_delete => true)`. Dropping a collection requires `confirm`, the same source, and either an empty collection or `allow_mass_delete`. (INV-PGD-04)
- **Backpressure, not loss.** Delphi's ingest and control streams are interest-retention with `Discard: New`, replicated to 3 servers. If Delphi falls behind until a stream is full, NATS refuses new publishes; pg_jetstream keeps its slot and retries, so the backlog waits in WAL and nothing is dropped. (INV-DELPHI-07)
- **Self-healing.** A daily fenced reconcile repairs drift from any cause: lost NATS data, dead-lettered messages, restored backups, or mappings that read other rows. It never overwrites anything written after its fence. (INV-DELPHI-04)
- **Bounded messages.** No record or page exceeds 85% of `pg_jetstream.max_message_bytes`. (INV-PGD-06)

## Observability and tracing

**In Postgres.** `delphi.status` shows each sync's state (`backfill` or `live`), backfill
percentage, last and next reconcile, the last version issued, and pg_jetstream's
`lag_seconds`, `lag_bytes`, `last_ack_at`, `connected` and `last_error`. That covers publish lag
into NATS.

**In Delphi.** Apply lag into the index is a Delphi metric:

| Metric | Labels |
|---|---|
| `delphi_nats_ingest_lag_seconds` | `collection`, `source` |
| `delphi_nats_ingest_messages_total` | `stream`, `collection`, `source`, `op`, `outcome` |
| `delphi_reconcile_items_total` | `collection`, `kind` (`checked`, `repaired`, `confirmed`, `orphaned`) |

`source` is the `Delphi-Source` header, `<cluster>/<database>/<schema.table>`. It identifies which
database and table fed a collection. Messages Delphi cannot apply go to `DELPHI_INGEST_DLQ` with
the original subject, source and trace context.

**Tracing.** Set the W3C trace context in the transaction, and the trace runs from HTTP through
Postgres and NATS into Delphi's apply span:

```sql
BEGIN;
SET LOCAL jetstream.traceparent = '00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01';
UPDATE notes SET body = 'new text' WHERE id = 42;
COMMIT;
```

## Security model

- **Writers need no publish rights.** Each generated trigger is `SECURITY DEFINER` with a pinned `search_path`, and runs as the sync's owner. Application roles only need ordinary table privileges.
- **Only owners sync.** `sync` requires ownership of (or membership in the owning role of) the table (`42501`). Row-level security on `delphi.syncs` means each owner sees, backfills, reconciles and unsyncs only their own syncs; anyone else gets `42704`.
- **Publishing is scoped twice.** In Postgres, pg_jetstream's `role_subjects` allows only granted subject prefixes, matched on token boundaries: `delphi.ingest.app` does not cover `delphi.ingest.apparel`. In NATS, the database's SPIFFE identity may publish only its own collections' subjects. The e2e test checks that both layers reject a stray publish.
- **Keyless transport.** NATS authenticates the worker with mTLS. Certificates last 24 hours and pg_jetstream re-reads them on reconnect, so there is no long-lived secret to leak or rotate.
- **Collections are claimed.** The first source to send control messages for a collection owns it. Another source can neither reshape nor delete it. (INV-DELPHI-05)
- **What pg_delphi does not do.** It does not decide who can *search* a collection. That is Delphi's grant model; `scope` only supplies the field it filters on.

## Errors

| SQLSTATE | When |
|---|---|
| `42501` insufficient_privilege | `sync` by a non-owner, or a publish by an owner without a `role_subjects` grant for the subject (raised by pg_jetstream). |
| `22023` invalid_parameter_value | Unparseable field or link, invalid collection name, duplicate field, or a mapping expression that does not type-check. |
| `42804` datatype_mismatch | `"where"` is not boolean. |
| `42809` wrong_object_type | The target is not a table. |
| `42P16` invalid_table_definition | The table has no primary key. |
| `23505` unique_violation | The collection is already synced from another table. |
| `42704` undefined_object | `backfill`, `reconcile` or `unsync` on a table that is not synced, or not synced by the caller. |
| `0A000` feature_not_supported | `enable_maintenance` without pg_cron. Run `CALL delphi.maintain()` from your own scheduler instead. |

Messages start with `pg_delphi:` and name the offending argument.

## Performance

These were measured end to end with the real pg_jetstream 0.2.0, NATS 2.15 and Delphi, on an
Apple-silicon Colima VM (6 vCPU, 8 GB, PG 19.0):

| What | Result |
|---|---|
| Commit → searchable (hybrid search hit) | p50 196 ms, p95 199 ms |
| Backfill, 2 900 rows under 4 concurrent writers | 0.7 s of SQL; converged 5.9 s after the start |
| Reconcile, 3 000 rows of about 3 KB, 4 drifts repaired | 3.0 s total |
| Trigger cost per row UPDATE | about 50 µs to map and build the record |
| Average record (20 columns, 1 KB text) | 1.5 KB |

Almost all of the commit-to-searchable time is pg_jetstream's poll interval
(`pg_jetstream.worker_interval_ms`, default 200 ms). With an eager relay the same path measures
46 ms.

## Testing and verification

```sh
task pg-delphi:test      # 4 SQL suites on PG19, each in a fresh database
task pg-delphi:e2e       # PG19 + pg_jetstream + pg_delphi -> NATS 2.15 (mTLS) -> Delphi, 12 scenarios
task verify              # exhaustive model check, property tests, fuzz seeds, Quint (about 7 s)
task verify:deep         # nightly bounds, plus Apalache bounded model checking
task pg-delphi:package   # dist/pg_delphi-<version>-<commit>.tar.gz + .sha256 (reproducible)
```

The e2e scenarios cover:
- backfill under concurrent writes;
- commit-to-searchable latency;
- a metadata-only edit with no re-embedding;
- deletes and filter exits;
- a shuffled replay of about 3 700 historical messages;
- permission rejection at both layers;
- drift repair;
- crash and restart of Delphi, NATS, pg_jetstream's worker and a backfill;
- a full ingest stream refusing the publisher, then catching up with nothing lost;
- the guarded TRUNCATE;
- unsync;
- parity with Orion's notes indexer.

`e2e.sh` uses the real pg_jetstream when the image has it, or when given a build through
`PG_JETSTREAM_SO`. Otherwise it uses an SQL stub with the same interface.

Verification ([invariants.md](docs/invariants.md)) model-checks Delphi's production decision
functions under every delivery interleaving, up to 10.9 M states nightly. It checks the Postgres
side's protocol as a Quint model. Mutation tests confirm that the checks catch the two ordering bugs
found during development.

## Documentation

- [docs/design.md](docs/design.md): the design decisions, rejected alternatives, measurements and gaps.
- [docs/invariants.md](docs/invariants.md): the invariant registry, model scope, and trust and limits.
- [docs/onboarding.md](docs/onboarding.md): onboarding a database and table, operations, and the Orion cutover.
- [docs/aether-postgres-integration.md](docs/aether-postgres-integration.md): image packaging, qualification and upgrades.
- [spec/pg_delphi.qnt](spec/pg_delphi.qnt): the Quint protocol model.

## Limits and known issues

- **Search freshness depends on pg_jetstream's poll interval.** It is about 200 ms by default.
- **Apply lag lives in Delphi.** Postgres cannot see Delphi, so `delphi.status` shows lag only up to NATS.
- **Cross-row mappings converge at the next reconcile.** A mapping that reads other rows (such as resolving wiki links by title) only refreshes when the row itself changes.
- **pg_jetstream 0.2.0 can multiply its workers.** A database worker that exits with an error (for example because the database is listed before it exists) is restarted by both the postmaster and the launcher, and the copies fight over the slot. List a database only once it exists. The fix belongs in pg_jetstream.
- **Bytewise sort.** Tags and links sort bytewise. That differs from JavaScript's UTF-16 sort only for characters outside the Basic Multilingual Plane sorted against U+E000–U+FFFF.

License: Apache-2.0.
