# pg_delphi and Delphi JetStream ingest: invariant registry

Each invariant has a stable ID and maps to the production code that implements it and to the checks
that verify it. Delphi's side is checked on its production decision functions
(`internal/ingest/decision.go`), which the write paths call directly. Postgres's side is checked as a
Quint protocol model and by PG19 SQL and end-to-end suites.

| ID | Invariant | Production | Verification |
|---|---|---|---|
| INV-PGD-01 | **Version order is commit order.** For every row, the largest version published is the row's committed state. | Generated trigger: `delphi.on_change` → `emit_*` takes `nextval('delphi.version_seq')` after the row lock. `<t>__delphi_fetch` locks `FOR SHARE` before backfill/reconcile take versions. | Quint `versionOrder`, simulated in every MR and checked by Apalache nightly. The mutation `pg_delphi_early_version` (nextval before the lock) is caught. SQL `01_sync_triggers` checks strictly increasing versions in commit order. E2E `backfill_under_concurrent_writes`. |
| INV-PGD-02 | **Convergence.** Once writers are idle and every published message has been applied (redelivered, reordered and duplicated arbitrarily), Delphi equals the source mapping. | Triggers, backfill, fenced reconcile, and Delphi apply. | Quint `safety`, non-vacuous: 58% of runs reach reconciled quiescence. Mutation `pg_delphi_nowait` (reconcile without waiting for in-flight transactions) is caught. E2E convergence after every scenario; the diff compares hashes recomputed in the source. |
| INV-PGD-03 | **Atomic with the write.** A rolled-back transaction publishes nothing. A committed one publishes exactly the mapped change; a no-op or unmapped-column update publishes nothing. | `jetstream.publish` is transactional; `delphi.on_change` compares the mapped OLD and NEW. | SQL `01_sync_triggers` covers the rollback, no-op, unrelated-column, filter in/out and PK-change cases. E2E `metadata_only_edit_does_not_reembed`. |
| INV-PGD-04 | **No unguarded mass delete.** TRUNCATE, reconcile and collection drop never remove more than `max_delete_pct` of live records without an explicit `allow_mass_delete`. A drop also needs `confirm` and the managing source. | `delphi.on_truncate`, `delphi.reconcile`, `delphi.unsync`; `MassDeleteExceeded`; the control consumer's delete checks. | Go model (guard on every commit), rapid law `MassDeleteExceeded`, SQL `01` (TRUNCATE emits a guarded empty reconcile and no per-row deletes), E2E `truncate_is_guarded_then_explicit` and `unsync_drops_triggers_and_collection`. |
| INV-PGD-05 | **Least privilege.** Writers need no publish rights. Only owners can sync. Owners see only their own syncs. Publishing is limited to granted subject prefixes, matched on token boundaries. A NATS user cannot publish outside its permissions. | SECURITY DEFINER triggers with a fixed `search_path`; `pg_has_role` checks; RLS on `delphi.syncs`; pg_jetstream `role_subjects`; NATS permissions. | SQL `04_security`; E2E `publisher_without_permission_is_rejected` (Postgres ACL `42501` and NATS permissions violation). |
| INV-PGD-06 | **Bounded messages.** No record or page exceeds 85% of `pg_jetstream.max_message_bytes`. Text is cut on a UTF-8 boundary and flagged. | `delphi.record`, `delphi.truncate_utf8`, page packing in `delphi.reconcile`. | SQL `02_mapping_edges` (400 000 × `é`, 4 000 tags), SQL `03` (pages). |
| INV-DELPHI-01 | **No regression.** A stored record's version never decreases. The reconcile floor never decreases. | `DecideUpsert`, `DecideDelete`, `RaiseFloor`, and the confirm `UPDATE … WHERE version < page version`. | Go exhaustive model (every transition), rapid `TestPropertyRandomSchedules`, rapid `TestPropertyDecisionLaws`. |
| INV-DELPHI-02 | **Order-independent apply.** Any interleaving and duplication of a producer's messages, with 8 concurrent workers, ends in the same state. Re-offering an applied message is a no-op. | `DecideUpsert` (stale, unchanged, conflict) behind `FOR UPDATE` on the record row. | Go exhaustive model: 5 308 scenarios / 477 000 states per MR; 46 780 scenarios / 10.9 M states nightly. Rapid idempotence law. E2E `replay_shuffled_history_is_idempotent`: 3 500 historical messages shuffled, with fresh message ids. |
| INV-DELPHI-03 | **No resurrection.** A versioned delete that overtakes the upsert it supersedes leaves a tombstone, so no older upsert can recreate the record. | `DecideDelete(…, tombstoneAbsent=true)` → `insertTombstoneIfAbsent`. | Go model. Mutation `TestVerificationMutationTombstone`: the legacy NotFound ack is caught (history `upsert, delete`, delivered in reverse). Rapid tombstone law. Unit `TestVersionedDeleteUsesTombstoningPathFlag`. |
| INV-DELPHI-04 | **Fenced reconcile repairs and never clobbers.** After a commit at fence F: every record listed in a page is present at a version above F; every live record at or below F that was not listed is tombstoned; nothing written above F is touched; and an identical listed record is *confirmed* at its page version, so an in-flight older message cannot overwrite it and then be locked in by the floor. | `DecidePageEntry`, `confirmPageVersions`, `IsReconcileOrphan`, `CommitFencedReconcile` (exclusive collection lock), `FloorBlocks`. | Go exhaustive model with message loss below the fence. **The mutation `TestVerificationMutationPageSkip` reproduces the bug the first implementation had** (history A→B→A, fence, page, commit; the trace is in the test log). Quint `safety`. E2E `reconcile_repairs_injected_drift` and the Orion parity cross-row repair. |
| INV-DELPHI-05 | **Collection control is owned.** The first source to send control for a collection claims it; another source is permanently refused. A delete needs `confirm` and, if records are live, `allow_mass_delete`. Schema upserts merge fields and never change profiles or egress. | `ControlConsumer.claimCollection`, `upsertCollection`, `deleteCollection`. | E2E (control path end to end), unit `TestParseControlSubject`. |
| INV-DELPHI-06 | **Total wire parsing.** Subject parsers accept exactly `prefix + valid collection + "." + op` and round-trip. Malformed subjects go straight to the DLQ and are not retried. Arbitrary payloads never panic the decoders. | `parseIngestSubject`, `parseControlSubject`, `db.ValidCollectionName`. | Native Go fuzzing: `FuzzParseIngestSubject`, `FuzzParseControlSubject`, `FuzzDecodeMessages` (seeds on every run, exploration nightly). |
| INV-DELPHI-07 | **No silent loss at the stream.** `DELPHI_INGEST` and `DELPHI_CONTROL` use interest retention and `Discard: New`, so a full stream refuses the publisher (503, err_code 10077) and never evicts unprocessed messages; the publisher retries from its own position. Streams are created with 3 replicas; only a non-clustered server (10074) gets 1, and any other error, notably the quota error 10047, fails setup instead of downgrading a stream. The three streams' MaxBytes x 3 fit the `DELPHI` account's `max_file`. | `ingest/streams.go`: `ensureStream`, `ingestStreamConfig`, `controlStreamConfig`, `dlqStreamConfig`. | `TestEnsureStreamReplicaDecision`, `TestStreamPolicy`, `TestStreamPolicyFitsAccountQuota`; e2e `full_stream_pushes_back_without_loss` against real pg_jetstream (fails with `Discard: Old`: 35 updates lost). |

## Model scope

**Go model** (`internal/ingest/verification_test.go`):

- **Histories:** every source history over 2 records and 2 content values with up to 3 operations
  per MR (4 nightly). That includes no-op rewrites, deletes of absent rows, and A→B→A edits.
- **Reconcile placement:** an optional reconcile at every position: writes before the fence, between
  fence and page, and after the page.
- **Ingest delivery:** at least once, any order, up to 2 deliveries per message, and optional loss
  of messages below the fence.
- **Control delivery:** serial, with redelivery of open and commit.
- **Pages:** applied entry by entry, interleaved with ingest.
- **Checks:** version monotonicity on every transition, and convergence in every terminal state. Where
  messages were lost, convergence is owed only after a committed reconcile.

**Rapid** extends the same model to 6 records, 40 operations and several reconciles, along one random
schedule per case. It runs 2 000 cases per MR and 50 000 nightly, and shrinks failures.

**Quint model** (`spec/pg_delphi.qnt`):

- **Writers:** 2 concurrent writers on 2 rows with row locks; insert, update, delete and abort; the
  trigger's version is taken under the lock.
- **Reconcile:** takes the fence and snapshots in-flight transactions; then waits; then scans `FOR
  SHARE` with page versions above the fence; then commits.
- **Transport:** ingest is a set, so any message can be delivered any number of times in any order;
  control is a list.
- **Delphi:** the decision rules re-stated in Quint.
- **Checking:** random simulation of 20 000 × 40 steps per MR, with witnesses against vacuity.
  Apalache bounded model checking of every execution up to 8 steps (about 3.5 min) nightly.

## Trust and limits

These checks rely on the following, without verifying them:

- **Platform:** PostgreSQL row locks, READ COMMITTED snapshots, sequences, and `pg_xact_status`.
- **Producer behaviour:** pg_jetstream's transactional delivery (its own registry, INV-JS-01..05).
- **Transport:** JetStream's per-stream ordering for a serial consumer (MaxAckPending 1), and dedupe
  within its window.

The Quint model re-states the SQL protocol and Delphi's rules; it does not execute
`pg_delphi--0.1.0.sql`. That correspondence is covered by the SQL and end-to-end suites. The Go
model mirrors two SQL statements, the commit's orphan predicate and the confirm `UPDATE`, through
`IsReconcileOrphan` and the documented re-check.

Several things are out of scope:

- **Not modelled:** epoch rotation and generation swaps.
- **Not checked:** liveness under permanent DLQ (an operator redrives), and the
  `inline_backfill_max` decision.
- **Assumed:** mappings are deterministic functions of the row. A mapping that reads other rows
  converges only at the next reconcile, as the Orion parity test demonstrates.

## Continuous checks

```sh
task verify          # MR bound: Go model + rapid 2 000 + fuzz seeds + Quint simulation (about 1 min)
task verify:deep     # nightly: Go model 4 ops, rapid 50 000, fuzz 2 min per target, Apalache 8 steps
task pg-delphi:test  # PG19 SQL suites
task pg-delphi:e2e   # PG19 + pg_jetstream + pg_delphi → NATS 2.15 → Delphi
```

GitLab runs `verify` inside `check:go-and-openapi` on every MR. A scheduled pipeline runs
`verify:deep` as `verify-nightly` (`VERIFY_NIGHTLY=1`); its logs and any fuzz or rapid failure
corpora are kept for 30 days. Before raising a bound, reproduce the failure locally and commit the
seed or a focused regression.
