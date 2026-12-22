-- Identifier quoting, shadowing, composite keys, jsonb arrows in links, sizes and unicode.
CREATE SCHEMA "Odd Schema";
CREATE TABLE "Odd Schema"."Mixed Case" (
  tenant text, "Key" int, t text, r text, payload jsonb, big text, PRIMARY KEY (tenant, "Key"));
INSERT INTO "Odd Schema"."Mixed Case" VALUES
  ('acme', 1, 'café 東京 "q" \ <x>', 'rr', '{"refs":["9","8"," "]}', repeat('é', 400000)),
  ('acme', 2, 'two', 'rr', '{"refs":["acme/1","acme/2"]}', 'small');
DO $$
DECLARE r jsonb; m jsonb;
BEGIN
  r := delphi.sync('"Odd Schema"."Mixed Case"', 't.mixed', title => 't', text => 'big',
         fields => '{r}', links => ARRAY['ARRAY(SELECT jsonb_array_elements_text(payload->''refs'')) -> t.mixed as ref'],
         max_text_bytes => 100000);
  PERFORM pg_temp.eq(r->>'state', 'live', 'columns named t and r do not shadow generated aliases');
  SELECT x INTO m FROM pg_temp.msgs('delphi.ingest.t.mixed.upsert') x WHERE x->>'external_id' = 'acme/1';
  PERFORM pg_temp.eq(m->>'title', 'café 東京 "q" \ <x>', 'unicode + escapes');
  IF octet_length(m->>'text') > 100000 OR octet_length(m->>'text') < 99990 THEN
    RAISE EXCEPTION 'FAIL text truncated to max_text_bytes on a char boundary: % bytes', octet_length(m->>'text'); END IF;
  PERFORM pg_temp.eq(m->'fields'->>'delphi_truncated', 'true', 'truncation flagged');
  PERFORM pg_temp.eq(jsonb_array_length(m->'links'), 2, 'blank link targets dropped');
  PERFORM pg_temp.eq(m->'links'->0->>'target_external_id', '8', 'links sorted');
  SELECT x INTO m FROM pg_temp.msgs('delphi.ingest.t.mixed.upsert') x WHERE x->>'external_id' = 'acme/2';
  PERFORM pg_temp.eq(jsonb_array_length(m->'links'), 1, 'self link dropped');
END $$;

-- Whole message stays under the pg_jetstream budget even when text is not the only large part.
CREATE TABLE fat (id int PRIMARY KEY, body text, tags text[]);
INSERT INTO fat VALUES (1, repeat('x', 600000), ARRAY(SELECT 'tag-' || g || repeat('y', 40) FROM generate_series(1, 4000) g));
DO $$
DECLARE m jsonb;
BEGIN
  PERFORM delphi.sync('fat', 't.fat', text => 'body', tags => 'tags');
  SELECT x INTO m FROM pg_temp.msgs('delphi.ingest.t.fat.upsert') x;
  IF octet_length((m - '_subject' - '_headers')::text) > 760000 THEN
    RAISE EXCEPTION 'FAIL message % bytes exceeds budget', octet_length(m::text); END IF;
END $$;

-- Parser shorthand: "<col> <type>" infers expr := quote_ident(col).
DO $$
DECLARE p record;
BEGIN
  SELECT * INTO p FROM delphi.parse_assign('immutable bool');
  PERFORM pg_temp.eq(p.name, 'immutable', 'shorthand name');
  PERFORM pg_temp.eq(p.delphi_type, 'bool', 'shorthand type');
  PERFORM pg_temp.eq(p.expr, 'immutable', 'shorthand expr');

  SELECT * INTO p FROM delphi.parse_assign('tags keyword[]');
  PERFORM pg_temp.eq(p.delphi_type, 'keyword[]', 'array shorthand type');
  PERFORM pg_temp.eq(p.expr, 'tags', 'array shorthand expr');
END $$;

-- Parser errors are reported, nothing is created.
DO $$
DECLARE bad text[] := ARRAY[
  $q$SELECT delphi.sync('fat', 'Bad.Name', text => 'body')$q$,
  $q$SELECT delphi.sync('fat', 'a..b', text => 'body')$q$,
  $q$SELECT delphi.sync('fat', 'trailing.', text => 'body')$q$,
  $q$SELECT delphi.sync('fat', 't.x', text => 'nosuchcol')$q$,
  $q$SELECT delphi.sync('fat', 't.x', "where" => 'id')$q$,
  $q$SELECT delphi.sync('fat', 't.x', fields => '{"a := 1", "a := 2"}')$q$,
  $q$SELECT delphi.sync('fat', 't.x', fields => '{"immutable bogus"}')$q$,
  $q$SELECT delphi.sync('fat', 't.x', links => '{"id - > nowhere"}')$q$,
  $q$SELECT delphi.sync('fat', 't.notes2', fields => '{"x; DROP TABLE fat"}')$q$,
  $q$SELECT delphi.sync('fat', 't.mixed', text => 'body')$q$];
  q text; ok boolean;
BEGIN
  FOREACH q IN ARRAY bad LOOP
    ok := false;
    BEGIN EXECUTE q; EXCEPTION WHEN OTHERS THEN ok := true; END;
    IF NOT ok THEN RAISE EXCEPTION 'FAIL accepted: %', q; END IF;
  END LOOP;
  PERFORM pg_temp.eq(to_regclass('fat') IS NOT NULL, true, 'injection attempt harmless');
END $$;

CREATE TABLE nopk (a int);
DO $$ BEGIN
  PERFORM delphi.sync('nopk', 't.nopk');
  RAISE EXCEPTION 'FAIL table without primary key accepted';
EXCEPTION WHEN invalid_table_definition THEN NULL; END $$;
SELECT 'ok 02_mapping_edges' AS result;
