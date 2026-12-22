-- 0008_improvements: storage classes, code-friendly text search config,
-- configurable field_terms fastupdate, write_seq index, and ingest/control DLQ status tracking.

-- 1. Collection storage profile, canonical BM25 text_config, and fastupdate toggle
ALTER TABLE collections
  ADD COLUMN IF NOT EXISTS storage_class TEXT NOT NULL DEFAULT 'full';

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'public.collections'::regclass
      AND conname = 'collections_storage_class_check'
  ) THEN
    ALTER TABLE collections
      ADD CONSTRAINT collections_storage_class_check
      CHECK (storage_class IN ('full', 'lexical_only', 'metadata'));
  END IF;
END $$;

ALTER TABLE collections
  ADD COLUMN IF NOT EXISTS text_config TEXT NOT NULL DEFAULT 'english',
  ADD COLUMN IF NOT EXISTS field_terms_fastupdate BOOLEAN NOT NULL DEFAULT false;

-- 2. Code-identifier-aware text search configuration (no English stemming or stopword stripping).
-- Works on stock PostgreSQL with no superuser extensions.
DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1
    FROM pg_ts_config c
    JOIN pg_namespace n ON n.oid = c.cfgnamespace
    WHERE c.cfgname = 'delphi_code' AND n.nspname = 'public'
  ) THEN
    CREATE TEXT SEARCH CONFIGURATION public.delphi_code (COPY = pg_catalog.simple);
    ALTER TEXT SEARCH CONFIGURATION public.delphi_code
      ALTER MAPPING FOR asciihword, hword_asciipart, hword, hword_part, numhword, hword_numpart
      WITH pg_catalog.simple;
  END IF;
END $$;

-- 3. Persistent per-collection ingest/control error & DLQ visibility (shared across HA replicas).
-- Deliberately has no FK to collections so errors before collection creation are still observable.
CREATE TABLE IF NOT EXISTS collection_ingest_status (
  collection_name TEXT PRIMARY KEY,
  stream          TEXT NOT NULL DEFAULT '',
  last_op         TEXT NOT NULL DEFAULT '',
  last_source     TEXT NOT NULL DEFAULT '',
  last_error      TEXT NOT NULL DEFAULT '',
  last_error_at   TIMESTAMPTZ,
  dlq_count       BIGINT NOT NULL DEFAULT 0,
  updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 4. Index write_seq on existing records partitions so read-your-writes barriers are O(log N).
DO $$
DECLARE
  rec RECORD;
BEGIN
  FOR rec IN SELECT id FROM public.collections LOOP
    IF to_regclass('public.records_c' || rec.id) IS NOT NULL THEN
      EXECUTE format(
        'CREATE INDEX IF NOT EXISTS records_c%s_write_seq_idx ON public.records_c%s (write_seq)',
        rec.id, rec.id
      );
    END IF;
  END LOOP;
END $$;
