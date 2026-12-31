-- 0017_tagger_backfill.sql
-- Adds selective, resumable, cancellable tagger backfill lifecycle tracking and expands
-- public.jobs.job_kind to support CAS-leased 'tagger_backfill' jobs.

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
    CHECK (job_kind IN ('embed', 'enrich', 'tag', 'eval', 'ltr_train', 'reindex_fields', 'tagger_backfill'));
END $$;

CREATE TABLE IF NOT EXISTS public.tagger_backfill_runs (
  id                     UUID PRIMARY KEY,
  collection_id          INT NOT NULL REFERENCES public.collections(id) ON DELETE CASCADE,
  taggers                TEXT[] NOT NULL DEFAULT '{}',
  filter_json            JSONB,
  stale_only             BOOLEAN NOT NULL DEFAULT true,
  expected_model_revs    JSONB NOT NULL DEFAULT '{}'::jsonb,
  status                 TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'failed', 'cancelled')),
  cancel_requested       BOOLEAN NOT NULL DEFAULT false,
  last_record_id         BIGINT NOT NULL DEFAULT 0,
  records_eligible       BIGINT NOT NULL DEFAULT 0,
  records_scanned        BIGINT NOT NULL DEFAULT 0,
  records_enqueued       BIGINT NOT NULL DEFAULT 0,
  records_skipped_manual BIGINT NOT NULL DEFAULT 0,
  records_completed      BIGINT NOT NULL DEFAULT 0,
  records_failed         BIGINT NOT NULL DEFAULT 0,
  error                  TEXT NOT NULL DEFAULT '',
  created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at           TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS tagger_backfill_runs_col_idx
  ON public.tagger_backfill_runs (collection_id, created_at DESC);
