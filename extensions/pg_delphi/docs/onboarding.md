# Onboarding a table to Delphi with pg_delphi

This guide assumes a database on aether-postgres 19 whose image has `pg_jetstream` and `pg_delphi`
(see [aether-postgres-integration.md](aether-postgres-integration.md)). The examples use database
`app`, table owner role `app_owner` and collection `app.items`.

## 1. Delphi (once per environment)

```sh
DELPHI_NATS_URL=tls://aether-nats.events.svc.cluster.local:4222
DELPHI_NATS_INGEST_ENABLED=true      # default
DELPHI_NATS_CONTROL_ENABLED=true     # opt-in: collection control + fenced reconcile
OTEL_EXPORTER_OTLP_ENDPOINT=http://otel-collector.observability:4318   # optional tracing
```

Delphi creates the streams it needs: `DELPHI_INGEST`, `DELPHI_INGEST_DLQ` and `DELPHI_CONTROL`.
Watch these metrics:

- `delphi_nats_ingest_lag_seconds{collection,source}`
- `delphi_nats_ingest_messages_total{stream,collection,source,op,outcome}`
- `delphi_reconcile_items_total{collection,kind}`

## 2. NATS (once per database)

Each database's pg_jetstream connects as its own NATS user, with **no secret**: like every other
Aether client, it authenticates with a short-lived step-ca client certificate, and NATS
(`verify_and_map: true`) maps the SPIFFE URI in that certificate to the user. The user may publish
only its own collections' subjects plus the one JetStream API call pg_jetstream makes on connect (a
lookup of the stream named by `pg_jetstream.stream_name`), and subscribes to `_INBOX.>` for replies:

```hcl
# aether tofu/k8s-platform/events_nats.tf, account DELPHI (where Delphi's streams live)
{ user = "spiffe://aether.shdr.ch/nats/delphi/source/app", permissions = {
    publish   = { allow = ["delphi.ingest.app.>", "delphi.control.app.>", "$JS.API.STREAM.INFO.DELPHI_INGEST"] }
    subscribe = { allow = ["_INBOX.>"] } } }
```

The certificate comes from cert-manager through the database namespace's `StepIssuer`, exactly as
Delphi's own `delphi-nats-tls` does (`duration = "24h"`, `renewBefore = "8h"`,
`usages = ["client auth"]`, `uris = [<the SPIFFE ID above>]`). Mount the secret into the CNPG pods
with `spec.projectedVolumeTemplate` (it appears under `/projected/`), and allow the CNPG pods to
reach NATS on 4222 in the Cilium policy. pg_jetstream re-reads the certificate files on every
(re)connect, and NATS checks certificates only at the handshake, so rotation needs no restart.

A publisher outside these subjects gets a permissions violation and never reaches Delphi; the e2e
test asserts this. Use one user per database, never a shared one: the NATS user is the boundary
that keeps one tenant from writing another's collections.

## 3. Postgres (once per database)

Server settings (tested with pg_jetstream 0.2.0):

```
wal_level = logical
shared_preload_libraries = 'pg_jetstream'
output_plugin_libraries = 'pgoutput, pg_jetstream'
pg_jetstream.databases = 'app'                      # must already exist, see below
pg_jetstream.nats_urls = 'tls://aether-nats.events.svc.cluster.local:4222'
pg_jetstream.nats_tls_ca_file = '/projected/nats/ca.crt'
pg_jetstream.nats_tls_cert_file = '/projected/nats/tls.crt'
pg_jetstream.nats_tls_key_file = '/projected/nats/tls.key'
pg_jetstream.stream_name = 'DELPHI_INGEST'          # probed on connect; publishes may go to any stream
```

Leave `nats_nkey_file` and `nats_creds_file` unset: with only the certificate, the SPIFFE identity
is the NATS user. pg_jetstream ignores `user:password@` in `nats_urls`; an authentication failure
shows up as a stream-lookup *timeout* in `jetstream.status.last_error`, and NATS logs
`authentication error`.

Only list a database in `pg_jetstream.databases` once it exists. In pg_jetstream 0.2.0 (01f37a3), a
worker that exits with an error is restarted both by the postmaster and by the launcher, and the
copies fight over the slot (`replication slot ... is active for PID n`) without delivering. If
that happens, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE backend_type =
'pg_jetstream_db'` brings it back to one worker.

```sql
CREATE EXTENSION pg_jetstream;   -- if not already present
CREATE EXTENSION pg_delphi;

GRANT jetstream_publisher TO app_owner;
INSERT INTO jetstream.role_subjects (role_name, subject_prefix) VALUES
  ('app_owner', 'delphi.ingest.app'),
  ('app_owner', 'delphi.control.app');
```

Prefixes match on token boundaries: `delphi.ingest.app` covers `delphi.ingest.app.items.upsert`
but not `delphi.ingest.apparel.*`.

## 4. Sync the table (as the owner)

```sql
SET ROLE app_owner;
SELECT delphi.sync('public.items',
    collection => 'app.items',
    title      => 'name',
    text       => 'description',
    fields     => '{status, price_cents, updated_at, "is_public bool := visibility = ''public''"}',
    links      => '{category_id -> app.categories as category}',
    scope      => 'tenant := tenant_id::text',
    "where"    => 'deleted_at IS NULL');
SELECT * FROM delphi.status;
```

What happens depends on table size:

- **Up to 20 000 rows:** the backfill runs inside this call.
- **Larger tables:** `state = 'backfill'`. Run the backfill yourself, or schedule maintenance:

```sql
CALL delphi.backfill('public.items');          -- resumable; safe to re-run after a crash
SELECT delphi.enable_maintenance();            -- pg_cron: backfills + daily reconcile
```

## 5. Grant reads in Delphi

Grant search on the collection to the application's principals. Use `scope_filter` on the field
named by `scope =>`, so each caller sees only its own rows:

```sh
curl -X PUT "$DELPHI/v1/collections/app.items/grants" -H "Authorization: Bearer $ADMIN" -d '{
  "issuer": "https://auth.home.shdr.ch/realms/main", "principal_type": "role",
  "principal_value": "app-user", "permission": "read",
  "scope_filter": {"field": "tenant", "op": "eq", "string_value": "${jwt.tenant}"}}'
```

## Operations

| Situation | Action |
|---|---|
| Search is behind | `delphi.status.jetstream_lag_seconds` shows lag into NATS; the Delphi metric `delphi_nats_ingest_lag_seconds` shows lag into the index. |
| Messages are in the DLQ | Inspect `DELPHI_INGEST_DLQ` (`delphi.dlq.>`). After fixing the cause, `POST /v1/admin/ingest/dlq/redrive`. A guarded TRUNCATE lands here on purpose. |
| Delphi is down or far behind | Nothing is lost. When `DELPHI_INGEST` fills, NATS refuses publishes and pg_jetstream holds its slot, so WAL grows on the source instead (`jetstream.status.lag_bytes`, `last_error` shows `maximum ... exceeded`). Keep `max_slot_wal_keep_size` large enough for your longest expected Delphi outage; if the slot is invalidated anyway, re-run `CALL delphi.reconcile(...)` once it is recreated. |
| You suspect drift | `CALL delphi.reconcile('public.items');` repairs any drift, rewriting only records that differ. |
| You changed the mapping | Re-run `delphi.sync(...)` with the new arguments. It re-backfills and the new hashes overwrite. |
| You emptied the table on purpose | `CALL delphi.reconcile('public.items', allow_mass_delete => true);` |
| You are retiring the sync | `SELECT delphi.unsync('public.items', drop_collection => true, allow_mass_delete => true);` |

## Orion notes cutover (pilot)

> This section is documentation only. Nothing here has been applied to Orion.

Orion currently indexes notes through its own outbox: `src/lib/server/notes/delphi.ts` calls
`noteToRecord` and publishes to `delphi.ingest.orion-notes.*` over NATS. pg_delphi can take this
over without re-embedding any note, because it reproduces `noteToRecord`'s hash inputs byte for
byte. The e2e test `orion_notes_pilot_parity` proves this on a synthetic vault with the same
`vault_file` schema; no real data is used.

The pilot mapping, run as the owner of `vault_file`:

```sql
-- Helpers re-implementing Orion's collectTags / outgoingLinks / resolveNoteTarget in SQL.
-- Copy them verbatim from internal/e2e/pg_delphi_test.go (orionPilotSQL), into Orion's schema:
--   note_tags(content), url_decode(s), resolve(target, from_path), outgoing(content, from_path)

SELECT delphi.sync('public.vault_file', collection => 'orion-notes',
    external_id => 'path',
    title  => 'regexp_replace(regexp_replace(path, ''^.*/'', ''''), ''\.md$'', '''')',
    text   => 'CASE WHEN btrim(content) <> '''' THEN content
                    ELSE regexp_replace(regexp_replace(path, ''^.*/'', ''''), ''\.md$'', '''') END',
    fields => ARRAY[
      'folder := CASE WHEN position(''/'' IN path) > 0 THEN regexp_replace(path, ''/[^/]*$'', '''') ELSE '''' END',
      'updated_at timestamptz := to_char(updated_at AT TIME ZONE ''UTC'', ''YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'')'],
    tags   => 'note_tags(content)',
    links  => ARRAY['outgoing(content, path) -> orion-notes as wikilink weight 0.9'],
    "where" => 'path LIKE ''%.md''',
    backfill => false);      -- the collection is already populated; see step 3
```

Steps:

1. **Grants.**
   - Give Orion's database owner the `role_subjects` rows for `delphi.ingest.orion-notes` and
     `delphi.control.orion-notes`.
   - Give its NATS user permission to publish those subjects. It already publishes
     `delphi.ingest.orion-notes.>`.
2. **Stop Orion's outbox publisher and install the sync in the same deploy.**
   - Run `delphi.sync(..., backfill => false)` above. From this commit on, every note write
     publishes through the trigger.
   - The collection already exists, created over REST. pg_delphi's first control upsert claims it
     (`managed_by` is empty) and merges the field schema without touching profiles or egress.
3. **Converge.** Run `CALL delphi.reconcile('public.vault_file');`.
   - The fence is a `delphi.version_seq` value. It started at microseconds since the epoch, so it
     sits above every version Orion ever wrote.
   - Notes whose hashes already match are confirmed without any write. Notes that differ are
     re-sent. Orphans, meaning paths Delphi has that the vault does not, are tombstoned within the
     20% guard.
4. **Schedule** `SELECT delphi.enable_maintenance();`. The daily reconcile also refreshes the
   cross-note links described below.
5. **Remove** Orion's `noteToRecord` publish path once the dashboards show the source is
   `<cluster>/orion/public.vault_file`.

Differences to know about:

- **Links depend on other notes.** `[[x]]` resolves against the rest of the vault, and creating
  `x.md` changes another note's links without touching that note's row. Orion handles this by
  re-indexing touched notes. With pg_delphi, the daily reconcile repairs it. The parity test asserts
  exactly one stale note after such an insert, and that reconcile fixes it. If staleness of up to a
  day is too much, add a statement trigger that re-touches notes linking to new paths.
- **Timestamps:** `updated_at` is rendered with millisecond precision to match `toISOString()`.
- **Message ids:** they now derive from the LSN. Orion's content-hash ids silently dropped an
  A→B→A edit made within 10 minutes; LSN-based ids do not.
- **YAML parsing:** frontmatter `tags:` supports `[a, b]`, block lists and scalars. Exotic YAML,
  such as anchors or multi-line flow sequences, is not parsed; Orion's YAML parser would accept it.
