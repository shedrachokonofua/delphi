# pg_delphi design

The goal is one SQL call that keeps a table searchable in Delphi. Postgres is the source of truth,
JetStream carries everything that happens after COMMIT, and Delphi is a read model that can be
rebuilt. An outage of NATS or Delphi only adds lag; it never fails a write. The tags `[Dn]` in
`sql/pg_delphi--0.1.0.sql` point to the sections below.

## D1. Where the mapping runs: in Postgres, in the writing transaction

A row trigger maps the row and calls `jetstream.publish()` in the same transaction. The message
it publishes is the finished Delphi record.

The alternatives were:

- **Publish row images (CDC) and map in a Delphi-side worker.** This needs a mapping language in
  Delphi, a second schema to keep in sync with the table, and a consumer that has to know every
  source schema. Every change to a source's mapping would then need a Delphi deploy.
- **Map at read time in Delphi via a back channel to Postgres.** This breaks "Postgres never talks
  to Delphi, Delphi never talks to Postgres".

Mapping at the source means the only contract is Delphi's existing `NATSIngestMessage`, and Orion
already speaks it. A mapping error, such as a bad cast or an oversize value that cannot be cut,
fails the write the same way a CHECK constraint does. A per-row `EXCEPTION` handler would hide
errors and costs a subtransaction on every write; it gives up 64-entry XID caching and causes
SLRU pressure under load.

## D2. Language: pure SQL and PL/pgSQL

There is no C and no Rust. The extension is a single versioned SQL script, so:

- it installs into any PG ≥ 16 image that has pg_jetstream;
- there is no `.so` to load-test per server minor;
- it can be packaged as a source tarball.

`delphi.sync()` compiles the user's expressions once into generated functions that live next to
the table: `<t>__delphi_map/_trg/_truncate/_keys/_fetch/_scan`. Before creating anything, it
type-checks every expression against the real table through a temporary probe view; the view's
`pg_attribute` entries give each expression's type, which drives field-type inference. The
per-sync configuration is baked into the trigger as a jsonb literal, so the hot path does no
catalog lookup.

The generated row alias is `delphi_row`, so user columns named `t` or `r` do not shadow it. The
SQL suite `02_mapping_edges` covers this case.

## D3. Versioning and idempotence

- **Version source.** `delphi.version_seq` is one sequence per database. At creation it starts at
  the current Unix time in microseconds. That keeps it above Orion's outbox versions
  (`Date.now()*1000`), so a pilot cutover never goes backwards. The sequence is also part of the
  extension's dump (`pg_extension_config_dump`), so a dump/restore cannot reset it.
- **Version order equals write order.** The trigger takes `nextval` while it holds the row lock. A
  later writer of the same row waits for that lock, so it always takes a larger value. Backfill
  and reconcile lock rows `FOR SHARE` first, then re-read them and take versions in a second
  statement, which sees a fresh READ COMMITTED snapshot.
- **What Delphi does with versions.** A smaller version is ignored. An equal version with the same
  hash is a no-op; an equal version with a different hash is a conflict, which cannot happen
  because sequence values are unique.
- **Deletes of unseen records.** Before this change Delphi acked a delete of an absent record as
  NotFound. A later older upsert, delivered by redelivery or one of Delphi's 8 concurrent
  workers, would then resurrect the record. Delphi now inserts a versioned tombstone instead
  (`DeleteRecordTombstoning`).
- **Message ids.** pg_jetstream sets `Nats-Msg-Id = <sysid>:<commit_lsn>:<seq>` itself and rejects
  user `Nats-*` headers. JetStream's 10-minute dedupe therefore absorbs pg_jetstream's own
  redelivery after a crash. Beyond that window, version fencing does the work.

Orion's outbox used content-hash message ids. With those, an edit A→B→A within 10 minutes is
dropped as a duplicate. Ids keyed on LSN do not have this problem.

**Evidence:** the e2e test `replay_shuffled_history_is_idempotent` re-delivers the whole ingest
history for the collection: about 3 500 upserts and tombstones, shuffled, with fresh message ids
so dedupe cannot help. It asserts that no record changes.

## D4. Backfill: resumable and consistent under concurrent writes

`delphi.sync` publishes inline only when the table holds at most `inline_backfill_max` rows (20 000
by default). For a never-ANALYZEd table it counts exactly, but never further than that limit. Inline
backfill is atomic with installing the trigger.

Larger tables are left in the `backfill` state for `CALL delphi.backfill(tbl)`. That procedure:

1. walks the primary key in batches with keyset paging;
2. for each batch, locks the rows `FOR SHARE`, re-reads them, takes versions and publishes;
3. commits the batch together with its checkpoint (`backfill_after`);
4. holds an advisory lock per sync, so only one backfill runs at a time.

**Consistency.** The trigger is installed before the first batch. A concurrent write is therefore
either:

- committed before the batch locks the row, in which case the backfill reads it and takes a
  version after the writer's; or
- waiting on the lock, in which case it takes a version after the backfill's.

Either way, the newest state carries the highest version. Rows inserted behind the checkpoint are
published by the trigger.

**Evidence:**

- `backfill_under_concurrent_writes`: 4 writers make about 700 inserts, updates, deletes and filter
  toggles during the backfill. The result converges exactly.
- `crash_and_restart_each_component`: the backfill is killed while blocked inside a batch. The
  checkpoint is exactly 1400, and the resumed backfill converges.

## D5. Control plane over NATS

Collection lifecycle moves over NATS, so the database needs no Delphi credentials.

- **Collection upsert.** `delphi.control.<collection>.upsert` carries the `field_schema` and is
  published in the `sync()` transaction. It merges fields into an existing collection, keeping
  slots, profiles, trust domain and egress, and it never changes egress.
- **Collection delete.** `delphi.control.<collection>.delete` requires `confirm == collection` and
  `managed_by == Delphi-Source`. Unless `allow_mass_delete` is set, the collection must also have no
  live records.
- **Reconcile.** `delphi.control.<collection>.reconcile` covers the open, page and commit phases
  (see D8).
- **Ownership.** The first producer to send control for a collection claims it through `managed_by`.
  Any other source gets a permanent conflict, so it is dead-lettered and not retried.

Control messages flow on their own stream, `DELPHI_CONTROL`, through a serial durable consumer
(MaxAckPending 1). Ingest and control live in different streams and are not ordered relative to
each other. If an upsert arrives before its collection exists, it is a transient error and is
retried with 1s/4s/16s/64s back-off.

The control consumer is opt-in (`DELPHI_NATS_CONTROL_ENABLED`) because it lets NATS publishers
create collections; NATS subject permissions are what authorize that.

## D6. Authentication and authorization

There are three layers, and each is enforced where it lives:

1. **Postgres.** `delphi.sync` requires membership in the table's owner role.
   - The generated trigger is `SECURITY DEFINER`, owned by that role, with a fixed `search_path`.
     Writers therefore need no pg_jetstream rights.
   - pg_jetstream's `role_subjects` ACL decides whether the owner may publish
     `delphi.ingest.<collection>` and `delphi.control.<collection>`. It matches on token
     boundaries, so `orion.notes` does not grant `orion.notes_secret`.
   - `delphi.syncs` has row-level security: each owner sees and manages only their own syncs.
   - SQL suite `04_security` covers each of these.
2. **NATS.** Each database's pg_jetstream connects as its own NATS user, whose publish permissions
   list exactly its collections' subjects. A misconfigured or compromised database cannot write
   another tenant's collection. The e2e test `publisher_without_permission_is_rejected` checks
   both the Postgres ACL (`42501`) and the NATS permissions violation.
3. **Delphi.** Read access stays with Delphi's grants and `scope_filter`. `scope =>` emits the
   field the filter keys on, for example `{"field":"owner","op":"eq","string_value":"${jwt.sub}"}`.

**Headers.** `Delphi-Source` is `<cluster_name>/<db>/<schema.table>`. It identifies the producer for
`managed_by`, metrics labels and DLQ triage. `Delphi-Produced-At` drives the lag metric.
`traceparent` comes from pg_jetstream's `jetstream.traceparent` GUC. Delphi continues that trace
with a consumer span for each message, so a trace started by an application request runs through
the Postgres write, JetStream, Delphi ingest and indexing.

## D7. Deletes, filters and TRUNCATE

| Source change | Message |
|---|---|
| DELETE, or UPDATE that leaves `where` | Versioned tombstone |
| UPDATE that enters `where` | Upsert |
| UPDATE that changes `external_id` | Tombstone for the old id, then upsert for the new one |
| UPDATE that changes no mapped output | Nothing (the mapped OLD and NEW are compared) |
| TRUNCATE | An empty fenced reconcile, in the same transaction |

TRUNCATE takes ACCESS EXCLUSIVE, so no writer is in flight and no wait is needed. Delphi applies
the empty reconcile only within `max_delete_pct` (20%). A real mass delete is dead-lettered with
`ErrMassDeleteStop` until an operator runs `CALL delphi.reconcile(tbl, allow_mass_delete => true)`.
A mistaken TRUNCATE, for example of a staging copy, therefore never silently empties a production
search index. No path mass-deletes without an explicit flag.

## D8. Reconcile: the safety net

A fenced reconcile repairs every kind of drift without comparing timestamps or trusting clocks.

1. **Fence.** Take `fence = nextval`, capture `pg_current_snapshot()`, and COMMIT. Then wait until
   every transaction that was in progress at the fence has ended (`pg_xact_status`). Any of them
   may hold a version below the fence that the scan must see.
2. **Open.** Publish `open(session, fence, max_delete_pct, force)`. Delphi records the session.
3. **Pages.** Snapshot the in-scope `(external_id, pk)` set, sorted bytewise. For each chunk:
   - lock the rows `FOR SHARE`, re-map them, and give each one a version greater than the fence;
   - publish full records in pages kept under the message budget;
   - commit.

   For each record, Delphi compares hashes and rewrites only those that are missing, stale or
   tombstoned (or every record with `force`), then marks it seen.

   An identical record is still *confirmed*: its version moves up to the page version, with no
   rewrite and no re-embedding. The first implementation skipped identical records entirely, and the
   model checker found the result in an A→B→A edit. Delphi holds `A@v1` while `B@v2` and `A@v3` are
   in flight. The page skips the record, `B@v2` lands, the commit raises the floor, and `A@v3` is then
   rejected as stale, so Delphi stays at B. `TestVerificationMutationPageSkip` keeps that
   counterexample as a regression check (see [invariants.md](invariants.md), INV-DELPHI-04).
4. **Commit.** Publish `commit(expected_count)`. Delphi tombstones every live record with
   `version <= fence` that no page listed, applies the mass-delete guard, and raises the
   collection's `reconcile_floor_version` to the fence.

Records written after the fence carry larger versions and are never touched. The floor makes
ingest upserts at or below the fence stale. Without it, an old message replayed after the commit
could resurrect a record the commit had tombstoned.

**No back channel.** Pure SQL cannot consume NATS or call HTTP. The reconcile therefore sends full
records inline rather than digests that Delphi would answer. Because Delphi compares hashes,
sending unchanged records causes no write and no re-embedding, so the inline cost is bandwidth
alone: about 3 MB per 1 000 rows of 3 KB text.

**Cross-row mappings.** Some mappings read other rows. Orion's wikilinks, for example, resolve
against the whole vault. The trigger cannot see when those other rows change. Reconcile is what
corrects them; the pilot parity test covers exactly that case.

**Evidence:** `reconcile_repairs_injected_drift` injects four kinds of drift: a lost record, a
corrupt hash, a wrongly tombstoned record and a planted orphan. All four are repaired in about 1.8 s
for 3 000 rows.

## D9. Coalescing

Every committed change is published. There is no debounce in Postgres, because that would need
timers or background workers, which pure SQL does not have. Coalescing happens in three places:

- **Version fencing:** a burst of edits to one row collapses to the newest.
- **Delphi's asynchronous embedding queue:** only the latest `content_hash` is embedded, and
  superseded jobs are skipped.
- **Embedding reuse:** a metadata-only change re-uses the existing embedding.

`metadata_only_edit_does_not_reembed` asserts 0 embedding calls.

## D10. Message size

pg_jetstream's default `oversize_policy = error` would fail the user's write. To avoid that:

- `text` is cut at `max_text_bytes` (512 KiB) on a UTF-8 character boundary, and the record is
  flagged `fields.delphi_truncated = "true"`;
- the whole record is then kept under 85% of `pg_jetstream.max_message_bytes` (760 KB by default),
  halving `text` until it fits;
- reconcile pages are packed by bytes against the same budget.

## Measured

End to end with the real pg_jetstream 0.2.0 (01f37a3, built for PG 19.0-2.pgdg13+1), NATS 2.15 and
Delphi in process, on an Apple-silicon Colima VM (6 vCPU, 8 GB):

| What | Result |
|---|---|
| Commit → searchable (hybrid search hit) | p50 196 ms, p95 199 ms, max 203 ms (10 edits) |
| Backfill, 2 900 rows under 4 concurrent writers (740 writes) | 0.7 s of SQL; converged 5.9 s after the start |
| Reconcile, 3 000 rows of about 3 KB, 4 drifts repaired | 3.0 s total (Delphi applied in 1.8 s) |
| Trigger overhead per row UPDATE (stub outbox) | 125 µs vs 15 µs plain; map + build record is 50 µs |
| Full ingest stream (publishes refused, consumer paused), recovery after space frees | converged 1.9 s later, no reconcile, nothing in the DLQ |
| Average record size (20-column test table, 1 KB text) | 1.5 KB |

Almost all of the commit → searchable time is pg_jetstream's poll interval
(`pg_jetstream.worker_interval_ms`, default 200 ms). The same suite on the SQL stub with an
eagerly polling relay measures p50 46 ms, so lowering the interval is the lever if that matters.

## Gaps and deviations from the spec

- **`resync` is a procedure** (`CALL delphi.resync(tbl)`), not `SELECT`. It must commit per page.
  The same is true of `backfill`, `reconcile` and `maintain`.
- **Delphi-side apply lag is not visible in `delphi.status`.** Postgres cannot see Delphi.
  `delphi.status` shows publish lag into NATS (pg_jetstream). Apply lag is the Delphi metric
  `delphi_nats_ingest_lag_seconds{collection,source}`.
- **The e2e runs against the real pg_jetstream** when the source image has it, or when `e2e.sh` is
  given a build (`PG_JETSTREAM_SO`, `PG_JETSTREAM_SRC`); all 12 scenarios pass with 0.2.0. The
  worker-crash scenario kills the pg_jetstream worker mid-stream and checks redelivery. The SQL
  suites and the stub mode (`PG_JETSTREAM=stub`) keep the stub, because they assert on exactly what
  is published.
- **pg_jetstream 0.2.0 multiplies workers after an error exit.** Each database worker is registered
  with `bgw_restart_time = 5`, so the postmaster restarts it, and the launcher also re-spawns it
  after 3 s. Listing a database before it exists produced six workers fighting over one slot,
  delivering nothing. `e2e.sh` avoids it by enabling the database after `CREATE DATABASE`; the fix
  belongs in pg_jetstream (`BGW_NEVER_RESTART`, or a per-database lock taken at worker start).
- **NATS auth is keyless.** The e2e runs NATS with mTLS and `verify_and_map`, as Aether does: a
  per-run CA issues certificates whose only identity is a SPIFFE URI (Delphi, the source database,
  another tenant), and pg_jetstream connects with just `nats_tls_*` files. pg_jetstream ignores
  URL credentials, so passwords were never an option.
- **Commit order versus outbox-id order.** With the stub, messages leave in outbox-id order;
  pg_jetstream sends in commit order. Version fencing makes the end state the same either way,
  which the shuffled replay demonstrates.
- **Bytewise sort.** Tags and links sort bytewise (`COLLATE "C"`). JavaScript's sort uses UTF-16
  code units. The two orders differ only for characters outside the Basic Multilingual Plane
  sorted against U+E000–U+FFFF.
