-- Deferred, resumable backfill; fenced reconcile pages; procedures need their own transactions.
CREATE TABLE big (id int PRIMARY KEY, t text NOT NULL);
INSERT INTO big SELECT g, 'row ' || g FROM generate_series(1, 2500) g;
SELECT (delphi.sync('big', 't.big', text => 't', inline_backfill_max => 1000))->>'state' AS deferred;
DO $$ BEGIN PERFORM pg_temp.eq(pg_temp.n('delphi.ingest.%'), 0::bigint, 'nothing backfilled inline'); END $$;
CALL delphi.backfill('big', batch_size => 1000);
DO $$
BEGIN
  PERFORM pg_temp.eq((SELECT state FROM delphi.syncs WHERE collection = 't.big'), 'live', 'live after backfill');
  PERFORM pg_temp.eq((SELECT backfill_after FROM delphi.syncs WHERE collection = 't.big'), '{"id": 2500}'::jsonb, 'checkpoint');
  PERFORM pg_temp.eq(pg_temp.n('delphi.ingest.t.big.upsert'), 2500::bigint, 'every row once');
  PERFORM pg_temp.eq((SELECT backfill_pct FROM delphi.status WHERE collection = 't.big'), 100.0, 'status');
END $$;

TRUNCATE jetstream.stub_outbox;
CALL delphi.reconcile('big', page_size => 300);
DO $$
DECLARE o jsonb; c jsonb; fence bigint; total int; prev text := ''; e jsonb; seq int := 0; p jsonb;
BEGIN
  SELECT x INTO o FROM pg_temp.msgs('delphi.control.t.big.reconcile') x WHERE x->>'phase' = 'open';
  SELECT x INTO c FROM pg_temp.msgs('delphi.control.t.big.reconcile') x WHERE x->>'phase' = 'commit';
  fence := (o->>'fence_version')::bigint;
  total := 0;
  FOR p IN SELECT x FROM pg_temp.msgs('delphi.control.t.big.reconcile') x WHERE x->>'phase' = 'page' LOOP
    seq := seq + 1;
    PERFORM pg_temp.eq((p->>'page_seq')::int, seq, 'page_seq contiguous');
    FOR e IN SELECT jsonb_array_elements(p->'records') LOOP
      IF (e->>'external_id') COLLATE "C" <= prev COLLATE "C" THEN RAISE EXCEPTION 'FAIL pages not strictly sorted'; END IF;
      IF (e->>'version')::bigint <= fence THEN RAISE EXCEPTION 'FAIL page record not above fence'; END IF;
      prev := e->>'external_id'; total := total + 1;
    END LOOP;
  END LOOP;
  PERFORM pg_temp.eq(total, 2500, 'every row listed');
  PERFORM pg_temp.eq((c->>'expected_count')::int, 2500, 'expected_count');
  PERFORM pg_temp.eq(c->>'session_id', o->>'session_id', 'one session');
END $$;
SELECT 'ok 03_backfill_reconcile' AS result;
