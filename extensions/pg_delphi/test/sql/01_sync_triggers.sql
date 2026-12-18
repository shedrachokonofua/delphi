-- delphi.sync provisioning, inline backfill and every trigger transition.
CREATE TABLE notes (id bigint PRIMARY KEY, title text, body text, category text, archived boolean DEFAULT false,
  owner_id text, parent_id bigint, deleted boolean DEFAULT false, updated_at timestamptz DEFAULT '2026-01-02 03:04:05.678901+00', tags text[]);
INSERT INTO notes (id, title, body, category, owner_id, parent_id, tags)
  SELECT g, 'note '||g, 'body '||g, 'c', 'u'||g, NULLIF(g-1, 0), ARRAY[' B','a','A','a',''] FROM generate_series(1,3) g;
INSERT INTO notes (id, title, body, owner_id, deleted) VALUES (4, 'hidden', 'x', 'u4', true);

DO $$
DECLARE r jsonb; m jsonb;
BEGIN
  r := delphi.sync('public.notes', collection => 't.notes', title => 'title', text => 'body',
         fields => '{category, archived, updated_at, "n int64 := length(body)"}', links => '{parent_id -> t.notes as parent weight 0.5}',
         parent => 'parent_id::text', scope => 'owner := owner_id', "where" => 'NOT deleted', tags => 'tags');
  PERFORM pg_temp.eq(r->>'state', 'live', 'small table backfills inline');
  PERFORM pg_temp.eq((r->>'backfill_rows')::int, 3, 'filtered row not backfilled');
  PERFORM pg_temp.eq(r->'field_schema'->'archived'->>'type', 'bool', 'bool inferred');
  PERFORM pg_temp.eq(r->'field_schema'->'updated_at'->>'type', 'timestamptz', 'timestamptz inferred');
  PERFORM pg_temp.eq(r->'field_schema'->'n'->>'type', 'int64', 'explicit type');
  PERFORM pg_temp.eq(r->'field_schema'->'owner'->>'type', 'keyword', 'scope is a keyword field');

  -- control upsert first, in the same transaction, with the producer headers
  SELECT x INTO m FROM pg_temp.msgs() x LIMIT 1;
  PERFORM pg_temp.eq(m->>'_subject', 'delphi.control.t.notes.upsert', 'control first');
  PERFORM pg_temp.eq(m->'_headers'->>'Delphi-Source', 'pgd-test/' || current_database() || '/public.notes', 'source header');
  IF (m->'_headers') ? 'Nats-Msg-Id' THEN RAISE EXCEPTION 'FAIL pg_delphi must not set Nats-* headers'; END IF;

  SELECT x INTO m FROM pg_temp.msgs('delphi.ingest.t.notes.upsert') x WHERE x->>'external_id' = '2';
  PERFORM pg_temp.eq(m->'tags', '["A", "B", "a"]'::jsonb, 'tags trimmed, deduped, bytewise sorted');
  PERFORM pg_temp.eq(m->'fields'->>'updated_at', '2026-01-02T03:04:05.678901Z', 'rfc3339 utc micros');
  PERFORM pg_temp.eq(m->'fields'->>'archived', 'false', 'bool rendering');
  PERFORM pg_temp.eq(m->'fields'->>'n', '6', 'int64 rendering');
  PERFORM pg_temp.eq(m->>'parent_external_id', '1', 'parent');
  PERFORM pg_temp.eq(m->'links', '[{"relation":"parent","target_collection":"t.notes","target_external_id":"1","weight":0.5}]'::jsonb, 'links');
  PERFORM pg_temp.eq(m->>'content_hash', encode(sha256(convert_to(
      '{"title":"note 2","text":"body 2","links":[{"target_collection":"t.notes","target_external_id":"1","relation":"parent","weight":0.5}]}', 'UTF8')), 'hex'), 'content hash scheme');
  PERFORM pg_temp.eq(m->>'meta_hash', encode(sha256(convert_to(
      '{"fields":{"category":"c","archived":"false","updated_at":"2026-01-02T03:04:05.678901Z","n":"6","owner":"u2"},"tags":["A","B","a"],"parent":"1"}', 'UTF8')), 'hex'), 'meta hash scheme');
  SELECT x INTO m FROM pg_temp.msgs('delphi.ingest.t.notes.upsert') x WHERE x->>'external_id' = '1';
  IF m ? 'links' OR m ? 'parent_external_id' THEN RAISE EXCEPTION 'FAIL null parent must emit no link/parent: %', m; END IF;
END $$;

-- Each transition, one at a time.
TRUNCATE jetstream.stub_outbox;
UPDATE notes SET owner_id = owner_id WHERE id = 1;
DO $$ BEGIN PERFORM pg_temp.eq(pg_temp.n(), 0::bigint, 'no-op update publishes nothing'); END $$;
ALTER TABLE notes ADD COLUMN unrelated int;
UPDATE notes SET unrelated = 1;
DO $$ BEGIN PERFORM pg_temp.eq(pg_temp.n(), 0::bigint, 'unmapped column update publishes nothing'); END $$;

UPDATE notes SET archived = true WHERE id = 1;
UPDATE notes SET deleted = true WHERE id = 2;
UPDATE notes SET deleted = false WHERE id = 4;
DELETE FROM notes WHERE id = 3;
UPDATE notes SET id = 30 WHERE id = 1;
BEGIN; INSERT INTO notes (id, title, body, owner_id) VALUES (99, 'rolled back', 'x', 'u'); ROLLBACK;
INSERT INTO notes (id, title, body, owner_id, deleted) VALUES (100, 'out of scope', 'x', 'u', true);
DO $$
DECLARE got text;
BEGIN
  SELECT string_agg(split_part(x->>'_subject', '.', 5) || ':' || (x->>'external_id'), ' ' ORDER BY ord) INTO got
    FROM pg_temp.msgs() WITH ORDINALITY AS u(x, ord);
  PERFORM pg_temp.eq(got, 'upsert:1 delete:2 upsert:4 delete:3 delete:1 upsert:30', 'transition sequence');
  PERFORM pg_temp.eq((SELECT count(DISTINCT x->>'version') FROM pg_temp.msgs() x), 6::bigint, 'distinct versions');
  IF EXISTS (SELECT 1 FROM pg_temp.msgs() WITH ORDINALITY a(x, i), pg_temp.msgs() WITH ORDINALITY b(y, j)
              WHERE i < j AND (x->>'version')::bigint >= (y->>'version')::bigint) THEN
    RAISE EXCEPTION 'FAIL versions not increasing in commit order';
  END IF;
END $$;

-- TRUNCATE: a guarded empty reconcile in the same transaction, never per-row deletes.
TRUNCATE jetstream.stub_outbox;
TRUNCATE notes;
DO $$
DECLARE o jsonb; c jsonb;
BEGIN
  PERFORM pg_temp.eq(pg_temp.n('delphi.ingest.%'), 0::bigint, 'truncate emits no per-row deletes');
  SELECT x INTO o FROM pg_temp.msgs('delphi.control.t.notes.reconcile') x WHERE x->>'phase' = 'open';
  SELECT x INTO c FROM pg_temp.msgs('delphi.control.t.notes.reconcile') x WHERE x->>'phase' = 'commit';
  PERFORM pg_temp.eq(c->>'session_id', o->>'session_id', 'same session');
  PERFORM pg_temp.eq((c->>'expected_count')::int, 0, 'empty');
  PERFORM pg_temp.eq((c->>'allow_mass_delete')::boolean, false, 'guarded');
END $$;

-- Re-sync replaces the mapping; unsync removes every generated object.
DO $$
BEGIN
  PERFORM delphi.sync('notes', 't.notes', text => 'body');
  PERFORM pg_temp.eq((SELECT count(*) FROM delphi.syncs), 1::bigint, 'resync keeps one row');
  PERFORM pg_temp.eq(delphi.unsync('notes'), true, 'unsync');
  PERFORM pg_temp.eq(delphi.unsync('notes'), false, 'unsync twice');
  PERFORM pg_temp.eq((SELECT count(*) FROM pg_proc WHERE proname LIKE 'notes\_\_delphi%'), 0::bigint, 'functions dropped');
  PERFORM pg_temp.eq((SELECT count(*) FROM pg_trigger WHERE tgrelid = 'notes'::regclass AND NOT tgisinternal), 0::bigint, 'triggers dropped');
END $$;
SELECT 'ok 01_sync_triggers' AS result;
