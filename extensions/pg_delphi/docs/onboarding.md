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
reach NATS on 4222 on **both** sides: the database namespace's egress policy, and the ingress rules
of the `aether-nats` CiliumNetworkPolicy in `events`, which is default-deny and admits clients by
pod label. Add a rule for `cnpg.io/cluster = <cluster>` in the database namespace; an app's existing
rule (for example `app = orion`) does not cover its CNPG pods. Without it, the TCP dial times out and
pg_jetstream reports `JetStream stream '...' lookup failed: request timed out`. pg_jetstream re-reads the certificate files on every
(re)connect, and NATS checks certificates only at the handshake, so rotation needs no restart.

A publisher outside these subjects gets a permissions violation and never reaches Delphi; the e2e
test asserts this. Use one user per database, never a shared one: the NATS user is the boundary
that keeps one tenant from writing another's collections.

## 3. Postgres (once per database)

CNPG notes, learned on Orion's cutover:

- CNPG rejects a change to `imageName` together with PostgreSQL parameter changes. If the cluster
  also needs a new image (one that ships pg_jetstream and pg_delphi), apply the image first and the
  preload, GUCs and failover slots in a second apply.
- `replicationSlots.highAvailability.synchronizeLogicalDecoding = true` (keeps pg_jetstream's slot
  across a switchover) also requires the parameter `sync_replication_slots = "on"`; the admission
  webhook refuses the cluster otherwise. Set `hot_standby_feedback = "on"` too.

Server settings (tested with pg_jetstream 0.2.1):

```
wal_level = logical
shared_preload_libraries = 'pg_jetstream'
output_plugin_libraries = 'pgoutput, pg_jetstream'
pg_jetstream.databases = 'app'
pg_jetstream.auto_create_stream = off                # Delphi owns its streams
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

Use pg_jetstream 0.2.1 or later: 0.2.0 could start duplicate workers for a database listed
before it existed. Set `pg_jetstream.auto_create_stream = off`: Delphi creates and owns its
streams, and the source's NATS user has no stream-create permission anyway.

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

Without pg_cron, have the application run `CALL delphi.maintain()` every few minutes. `CALL
delphi.reconcile` and `CALL delphi.maintain` commit per page, so each must be its own top-level
statement: not inside `BEGIN`, a function, or a multi-statement `psql -c` (which fails with
`invalid transaction termination`).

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

> Applied to Orion on 2026-12-19: Orion migration `drizzle/0051_notes_pg_delphi.sql` holds the live
> mapping, and `src/lib/server/notes/pg-sync.ts` the runtime switch and maintenance loop.

Before the cutover, Orion indexed notes through its own outbox: `src/lib/server/notes/delphi.ts` calls
`noteToRecord` and publishes to `delphi.ingest.orion-notes.*` over NATS. pg_delphi can take this
over without re-embedding any note, because it reproduces `noteToRecord`'s hash inputs byte for
byte. The e2e test `orion_notes_pilot_parity` proves this on a synthetic vault with the same
`vault_file` schema; no real data is used.

The pilot mapping, run as the owner of `vault_file`:

```sql
-- Helpers re-implementing Orion's collectTags / outgoingLinks / resolveNoteTarget in SQL.
-- Copy them verbatim from internal/e2e/pg_delphi_test.go (orionPilotSQL), into Orion's schema:
--   note_tags(content), url_decode(s), resolve(target, from_path), outgoing(content, from_path)
-- plus note_updated(content, row_updated), defined in Orion's migration 0051 (not in the e2e
-- helpers): Orion's makeSummary takes `updated:` and then
-- `modified:` from the note's frontmatter, and only falls back to the row's updated_at. 1,354 of
-- 1,389 real notes carry `updated:`, so mapping the column alone would rewrite ~97% of meta hashes.

SELECT delphi.sync('public.vault_file', collection => 'orion-notes',
    external_id => 'path',
    title  => 'regexp_replace(regexp_replace(path, ''^.*/'', ''''), ''\.md$'', '''')',
    text   => 'CASE WHEN btrim(content) <> '''' THEN content
                    ELSE regexp_replace(regexp_replace(path, ''^.*/'', ''''), ''\.md$'', '''') END',
    fields => ARRAY[
      'folder := CASE WHEN position(''/'' IN path) > 0 THEN regexp_replace(path, ''/[^/]*$'', '''') ELSE '''' END',
      'updated_at timestamptz := notes_index.note_updated(content, updated_at)'],
    tags   => 'note_tags(content)',
    links  => ARRAY['outgoing(content, path) -> orion-notes as wikilink weight 0.9'],
    "where" => 'path LIKE ''%.md''',
    backfill => false);      -- the collection is already populated; see step 3
```

Steps:

1. **Grants (superuser).**
   - `GRANT jetstream_publisher` to Orion's database owner, and give it the `role_subjects` rows
     for `delphi.ingest.orion-notes` and `delphi.control.orion-notes`.
   - Move the version fence ahead of the clock:
     `SELECT setval('delphi.version_seq', floor(extract(epoch from clock_timestamp())*1e6)::bigint + 7*86400*1000000::bigint);`
     `version_seq` starts at wall-clock microseconds when the extension is created, then advances
     by one per write. Orion's outbox versions are `Date.now() * 1000`, which keep advancing with
     the clock. Any outbox publish after CREATE EXTENSION (an old pod during rollout, a leftover
     outbox row) would therefore outrank every later pg_delphi write, and Delphi would drop
     pg_delphi's updates to that note as stale. The 7-day margin covers the rollout.
   - Give its NATS user permission to publish those subjects. It already publishes
     `delphi.ingest.orion-notes.>`.
2. **Stop Orion's outbox publisher and install the sync in the same deploy.**
   - Orion checks for the sync at runtime (`delphi.syncs` has a row for `vault_file`) and stops
     publishing notes the moment it exists, dropping any leftover outbox rows instead of sending.
   - A migration that installs the sync only when pg_delphi exists will no-op if it ships before
     the extensions do, and migrations never re-run. Either install the extensions first, or
     re-run its sync statement by hand as the owner.
   - Run `delphi.sync(..., backfill => false)` above. From this commit on, every note write
     publishes through the trigger.
   - The collection already exists, created over REST. pg_delphi's first control upsert claims it
     (`managed_by` is empty) and merges the field schema without touching profiles or egress.
3. **Converge.** Run `CALL delphi.reconcile('public.vault_file');`.
   - The fence is a `delphi.version_seq` value, above every version Orion wrote once step 1's
     `setval` has run.
   - Notes whose hashes already match are confirmed without any write. Notes that differ are
     re-sent. Orphans, meaning paths Delphi has that the vault does not, are tombstoned within the
     20% guard.
4. **Schedule** `SELECT delphi.enable_maintenance();`. The daily reconcile also refreshes the
   cross-note links described below. Orion has no pg_cron: it runs `CALL delphi.maintain()` every
   5 minutes with `reconcile_every => '1 hour'`, and reconciles right after a vault-wide move.
5. **Remove** Orion's `noteToRecord` publish path once the dashboards show the source is
   `<cluster>/orion/public.vault_file`.

Differences to know about:

- **Links depend on other notes.** `[[x]]` resolves against the rest of the vault, and creating
  `x.md` changes another note's links without touching that note's row. Orion handles this by
  re-indexing touched notes. With pg_delphi, the daily reconcile repairs it. The parity test asserts
  exactly one stale note after such an insert, and that reconcile fixes it. If staleness of up to a
  day is too much, add a statement trigger that re-touches notes linking to new paths.
- **Timestamps:** `updated_at` comes from frontmatter `updated:`/`modified:` when it is a full
  `toISOString()` value, else from the row, rendered with millisecond precision.
- **Message ids:** they now derive from the LSN. Orion's content-hash ids silently dropped an
  A→B→A edit made within 10 minutes; LSN-based ids do not.
- **YAML parsing:** frontmatter `tags:` supports `[a, b]`, block lists and scalars. Exotic YAML,
  such as anchors or multi-line flow sequences, is not parsed; Orion's YAML parser would accept it.
