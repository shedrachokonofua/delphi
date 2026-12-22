-- 0009_context_facets_analytics_reindex.sql
-- Adds search query quality/zero-hit analytics logs, online field reindex tracking,
-- and expands jobs.job_kind CHECK to support CAS-leased 'reindex_fields' jobs.

-- 1. Expand jobs.job_kind CHECK to include 'reindex_fields'
DO $$
DECLARE
  cname TEXT;
BEGIN
  SELECT conname INTO cname
  FROM pg_constraint
  WHERE conrelid = 'public.jobs'::regclass
    AND contype = 'c'
    AND pg_get_constraintdef(oid) LIKE '%job_kind%';
  IF cname IS NOT NULL THEN
    EXECUTE format('ALTER TABLE public.jobs DROP CONSTRAINT %I', cname);
  END IF;
  ALTER TABLE public.jobs
    ADD CONSTRAINT jobs_job_kind_check
    CHECK (job_kind IN ('embed', 'enrich', 'tag', 'eval', 'ltr_train', 'reindex_fields'));
END $$;

-- 2. Search quality & zero-hit analytics log (written asynchronously off the hot path)
CREATE TABLE IF NOT EXISTS search_query_logs (
  id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  search_id          TEXT NOT NULL,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  profile_name       TEXT NOT NULL DEFAULT 'default',
  query_text         TEXT NOT NULL DEFAULT '',
  query_norm         TEXT NOT NULL DEFAULT '',
  mode               TEXT NOT NULL DEFAULT 'hybrid',
  outcome            TEXT NOT NULL DEFAULT 'ok',
  hit_count          INT NOT NULL DEFAULT 0,
  top_score          DOUBLE PRECISION,
  degraded           BOOLEAN NOT NULL DEFAULT false,
  degraded_reason    TEXT NOT NULL DEFAULT '',
  latency_ms         INT NOT NULL DEFAULT 0,
  lexical_ms         INT NOT NULL DEFAULT 0,
  vector_ms          INT NOT NULL DEFAULT 0,
  judge_ms           INT NOT NULL DEFAULT 0,
  scope_hash         TEXT NOT NULL DEFAULT '',
  had_fuzzy_filter   BOOLEAN NOT NULL DEFAULT false,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS search_query_logs_col_created_idx ON search_query_logs (collection_id, created_at DESC);
CREATE INDEX IF NOT EXISTS search_query_logs_col_zero_idx ON search_query_logs (collection_id, created_at DESC) WHERE hit_count = 0;
CREATE INDEX IF NOT EXISTS search_query_logs_search_id_idx ON search_query_logs (search_id);

-- 3. Online field reindex job tracking (keyset-checkpointed, HA-safe)
CREATE TABLE IF NOT EXISTS field_reindex_runs (
  id                 UUID PRIMARY KEY,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  fields             TEXT[] NOT NULL DEFAULT '{}',
  status             TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'failed')),
  last_record_id     BIGINT NOT NULL DEFAULT 0,
  records_scanned    BIGINT NOT NULL DEFAULT 0,
  records_updated    BIGINT NOT NULL DEFAULT 0,
  terms_written      BIGINT NOT NULL DEFAULT 0,
  error              TEXT NOT NULL DEFAULT '',
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at       TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS field_reindex_runs_col_idx ON field_reindex_runs (collection_id, created_at DESC);
