-- Shared by every suite: fresh extensions and outbox accessors (the pg_jetstream stub records publishes).
CREATE EXTENSION IF NOT EXISTS pg_jetstream;
CREATE EXTENSION IF NOT EXISTS pg_delphi;
CREATE OR REPLACE FUNCTION pg_temp.msgs(subj_like text DEFAULT '%') RETURNS SETOF jsonb LANGUAGE sql AS $$
  SELECT payload::jsonb || jsonb_build_object('_subject', subject, '_headers', headers)
    FROM jetstream.stub_outbox WHERE subject LIKE subj_like ORDER BY id $$;
CREATE OR REPLACE FUNCTION pg_temp.n(subj_like text DEFAULT '%') RETURNS bigint LANGUAGE sql AS $$
  SELECT count(*) FROM jetstream.stub_outbox WHERE subject LIKE subj_like $$;
CREATE OR REPLACE FUNCTION pg_temp.eq(got anyelement, want anyelement, what text) RETURNS void LANGUAGE plpgsql AS $$
BEGIN IF got IS DISTINCT FROM want THEN RAISE EXCEPTION 'FAIL %: got % want %', what, got, want; END IF; END $$;
