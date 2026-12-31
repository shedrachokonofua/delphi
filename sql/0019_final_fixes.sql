-- 0019_final_fixes.sql
-- Adds change-feed restore epoch, pre-delete/pre-update row snapshot for zero-leak scoped
-- tombstones and scope exits, per-principal feedback_events uniqueness, and 'retrying'
-- status for tagger_backfill_runs.

ALTER TABLE public.collections
  ADD COLUMN IF NOT EXISTS change_feed_epoch TEXT NOT NULL DEFAULT gen_random_uuid()::text;

ALTER TABLE public.change_events
  ADD COLUMN IF NOT EXISTS pre_row JSONB;

DO $$
DECLARE
  cname TEXT;
BEGIN
  -- Migrate feedback_events uniqueness from global (interaction_id) PK/UNIQUE to per-principal (issuer, subject, interaction_id).
  FOR cname IN
    SELECT conname
    FROM pg_constraint
    WHERE conrelid = 'public.feedback_events'::regclass
      AND contype IN ('p', 'u')
      AND pg_get_constraintdef(oid) IN ('PRIMARY KEY (interaction_id)', 'UNIQUE (interaction_id)')
  LOOP
    EXECUTE format('ALTER TABLE public.feedback_events DROP CONSTRAINT %I', cname);
  END LOOP;
  IF NOT EXISTS (
    SELECT 1 FROM pg_constraint
    WHERE conrelid = 'public.feedback_events'::regclass
      AND contype IN ('p', 'u')
      AND pg_get_constraintdef(oid) IN (
        'PRIMARY KEY (issuer, subject, interaction_id)',
        'UNIQUE (issuer, subject, interaction_id)'
      )
  ) THEN
    IF NOT EXISTS (
      SELECT 1 FROM pg_constraint
      WHERE conrelid = 'public.feedback_events'::regclass AND contype = 'p'
    ) THEN
      ALTER TABLE public.feedback_events
        ADD CONSTRAINT feedback_events_pkey
        PRIMARY KEY (issuer, subject, interaction_id);
    ELSE
      ALTER TABLE public.feedback_events
        ADD CONSTRAINT feedback_events_principal_interaction_uidx
        UNIQUE (issuer, subject, interaction_id);
    END IF;
  END IF;

  -- Allow 'retrying' status on tagger_backfill_runs so cancellation works during retry backoff.
  SELECT conname INTO cname
  FROM pg_constraint
  WHERE conrelid = 'public.tagger_backfill_runs'::regclass
    AND contype = 'c'
    AND pg_get_constraintdef(oid) LIKE '%status%';
  IF cname IS NOT NULL THEN
    EXECUTE format('ALTER TABLE public.tagger_backfill_runs DROP CONSTRAINT %I', cname);
  END IF;
  ALTER TABLE public.tagger_backfill_runs
    ADD CONSTRAINT tagger_backfill_runs_status_check
    CHECK (status IN ('pending', 'running', 'retrying', 'completed', 'failed', 'cancelled'));
END $$;
