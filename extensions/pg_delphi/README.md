# pg_delphi

Make a PostgreSQL table searchable in [Delphi](../../README.md) with one SQL call.

```sql
CREATE EXTENSION pg_delphi;   -- requires pg_jetstream

SELECT delphi.sync('public.notes',
    collection => 'orion.notes',
    title      => 'title',
    text       => 'body',
    fields     => '{category, archived, updated_at}',
    links      => '{parent_id -> orion.notes}',
    parent     => 'parent_id::text',
    scope      => 'owner_id',
    "where"    => 'NOT deleted');

SELECT * FROM delphi.status;
```

Postgres stays the source of truth and never calls Delphi. Each change is published in the same
transaction by [`pg_jetstream`](https://gitlab.home.shdr.ch/so/pg-jetstream). It goes out as a
logical WAL message and is delivered to NATS JetStream after COMMIT, never on ROLLBACK. Delphi
consumes it through its existing `delphi.ingest.<collection>.<op>` contract. If NATS or Delphi is
down, search falls behind; writes never fail because of it.

```
UPDATE notes ──trigger──► delphi.record() ──jetstream.publish(raw)──► WAL message
                                                                         │ after COMMIT
                         Delphi ◄── DELPHI_INGEST / DELPHI_CONTROL ◄── NATS JetStream
```

## SQL surface

| Call | What it does |
|---|---|
| `delphi.sync(tbl, collection, ...)` | Create/update the collection, install triggers, backfill (inline ≤ 20 000 rows, otherwise deferred). Re-running replaces the mapping. |
| `CALL delphi.backfill(tbl [, batch_size])` | Resumable backfill. Commits after every primary-key batch and resumes from its checkpoint after a crash. |
| `CALL delphi.reconcile(tbl [, force, allow_mass_delete, max_delete_pct, page_size])` | Fenced full comparison. Delphi repairs anything missing, stale or orphaned. |
| `CALL delphi.resync(tbl [, allow_mass_delete])` | `reconcile` with `force => true`: re-publishes every row with a new version. |
| `delphi.unsync(tbl [, drop_collection, allow_mass_delete])` | Remove triggers and generated code. If asked, drop the Delphi collection; the drop is guarded. |
| `CALL delphi.maintain()` / `delphi.enable_maintenance(cron)` | Run pending backfills and due reconciles. Can be scheduled with pg_cron. |
| `delphi.status` | Per-sync state, backfill %, reconcile times, last version, pg_jetstream lag/errors. |

`resync`, `backfill`, `reconcile` and `maintain` are procedures, so call them with `CALL` and not
`SELECT`: they commit as they go, which a function cannot do.

### `delphi.sync` arguments

| Argument | Meaning |
|---|---|
| `title`, `text` | SQL expressions over the row's columns. |
| `fields` | Elements are either `col` or `name [type] := expression`. The type is inferred from the SQL type: bool→`bool`, integers→`int64`, timestamp/date→`timestamptz`, arrays→`keyword[]`, anything else→`keyword`. Override it with one of `keyword`, `keyword[]`, `bool`, `int64`, `timestamptz`, `trgm_text`, `trgm_text[]`. |
| `links` | Elements are `expression -> collection [as relation] [weight N]`. The expression may return one value or an array. The last `->` is the separator, so jsonb's `->` still works inside the expression. |
| `parent` | Expression giving the parent record's external id. |
| `scope` | Field the Delphi grant's `scope_filter` keys on. Same grammar as one `fields` element; emitted as a filterable keyword. |
| `"where"` | Boolean filter. Rows leaving it are tombstoned; rows entering it are upserted. |
| `tags` | Expression giving `text` or `text[]`. Trimmed, deduplicated and sorted bytewise. |
| `external_id` | Default is the primary key; a composite key becomes `a/b`. |
| `skip_embedding`, `description`, `backfill`, `reconcile_every` (default 1 day), `max_text_bytes` (default 512 KiB), `inline_backfill_max` (default 20 000) | Tuning. |

Every expression is type-checked against the real table before anything is created. Mapping errors
fail the user's write, the same way a CHECK constraint does.

## Guarantees

- **Atomic with the write.** A rolled-back transaction publishes nothing. A committed one always publishes.
- **Ordered by version.** Versions come from `delphi.version_seq` and are taken while the row lock is held. Delphi ignores anything older than what it already has, so redelivery, replay and Delphi's concurrent consumers cannot reorder state. A delete of a record Delphi has never seen still leaves a versioned tombstone.
- **No pointless re-embedding.** Text, title and links feed `content_hash`; fields, tags and parent feed `meta_hash`. A metadata-only change updates filters and facets but reuses the existing embeddings. An update that changes nothing mapped publishes nothing.
- **Safe deletes.** Per-row deletes are versioned tombstones. TRUNCATE becomes an empty fenced reconcile, which Delphi refuses past `max_delete_pct` unless you run `CALL delphi.reconcile(tbl, allow_mass_delete => true)`. Dropping a collection requires `confirm`, the same source, and an empty collection or `allow_mass_delete`.
- **Self-healing.** A daily fenced reconcile repairs drift from any cause: lost NATS data, DLQ'd messages, restored backups, mappings that read other rows.

See [docs/design.md](docs/design.md) for why it works this way and
[docs/invariants.md](docs/invariants.md) for what is checked and how.

## Requirements and onboarding

- **Postgres:** PostgreSQL 19 (tested on `aether-postgres:19.0`) with `pg_jetstream` 0.1.0, `wal_level=logical`, and `pg_jetstream.max_message_bytes` ≥ 256 KiB.
- **Delphi:** a version that includes this directory's Delphi changes. Set `DELPHI_NATS_INGEST_ENABLED=true` and `DELPHI_NATS_CONTROL_ENABLED=true`.
- **Permissions:** the table owner must be a `jetstream_publisher` with a `jetstream.role_subjects` grant for `delphi.ingest.<collection>` and `delphi.control.<collection>`. The database's NATS user must be allowed to publish those subjects.

Step by step: [docs/onboarding.md](docs/onboarding.md). Image packaging: [docs/aether-postgres-integration.md](docs/aether-postgres-integration.md).

## Tests

```sh
task pg-delphi:test      # SQL suites, PG19, each in a fresh database
task pg-delphi:e2e       # PG19 + pg_jetstream + pg_delphi -> NATS 2.15 -> Delphi; writes test/e2e-report.json
task pg-delphi:package   # dist/pg_delphi-<version>-<commit>.tar.gz + .sha256
```
