-- 0014_feedback_dimensions.sql
-- Evolves feedback_events into a dimensional, correctable, expirable, undoable preference ledger
-- separating retrieval activity (relevance / context_open) from personal taste, intent, and outcome.

ALTER TABLE public.feedback_events
  ADD COLUMN IF NOT EXISTS dimension     TEXT NOT NULL DEFAULT 'relevance',
  ADD COLUMN IF NOT EXISTS polarity      SMALLINT NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS context_tags  TEXT[] NOT NULL DEFAULT '{}',
  ADD COLUMN IF NOT EXISTS context_key   TEXT NOT NULL DEFAULT '',
  ADD COLUMN IF NOT EXISTS expires_at    TIMESTAMPTZ,
  ADD COLUMN IF NOT EXISTS supersedes_id TEXT,
  ADD COLUMN IF NOT EXISTS retracted_at  TIMESTAMPTZ;

DO $$
DECLARE
  cname TEXT;
BEGIN
  SELECT conname INTO cname
  FROM pg_constraint
  WHERE conrelid = 'public.feedback_events'::regclass
    AND contype = 'c'
    AND pg_get_constraintdef(oid) LIKE '%action%';
  IF cname IS NOT NULL THEN
    EXECUTE format('ALTER TABLE public.feedback_events DROP CONSTRAINT %I', cname);
  END IF;
  ALTER TABLE public.feedback_events
    ADD CONSTRAINT feedback_events_action_check
    CHECK (action IN (
      'impression', 'click', 'save', 'read', 'skip', 'dismiss',
      'thumbs_up', 'thumbs_down', 'cite', 'context_open',
      'like', 'dislike', 'consider', 'buy', 'return', 'wear', 'abandon',
      'retract', 'correct'
    ));

  SELECT conname INTO cname
  FROM pg_constraint
  WHERE conrelid = 'public.feedback_events'::regclass
    AND contype = 'c'
    AND pg_get_constraintdef(oid) LIKE '%dimension%';
  IF cname IS NOT NULL THEN
    EXECUTE format('ALTER TABLE public.feedback_events DROP CONSTRAINT %I', cname);
  END IF;
  ALTER TABLE public.feedback_events
    ADD CONSTRAINT feedback_events_dimension_check
    CHECK (dimension IN ('relevance', 'taste', 'intent', 'outcome'));

  SELECT conname INTO cname
  FROM pg_constraint
  WHERE conrelid = 'public.feedback_events'::regclass
    AND contype = 'c'
    AND pg_get_constraintdef(oid) LIKE '%polarity%';
  IF cname IS NOT NULL THEN
    EXECUTE format('ALTER TABLE public.feedback_events DROP CONSTRAINT %I', cname);
  END IF;
  ALTER TABLE public.feedback_events
    ADD CONSTRAINT feedback_events_polarity_check
    CHECK (polarity IN (-1, 0, 1));
END $$;

-- Quarantine legacy retrieval activity (context_open/cite/click/read/impression/skip) in 'relevance';
-- map explicit taste/intent/outcome actions to their proper dimensions.
UPDATE public.feedback_events
SET dimension = CASE
      WHEN action IN ('save', 'dismiss', 'thumbs_up', 'thumbs_down', 'like', 'dislike') THEN 'taste'
      WHEN action = 'consider' THEN 'intent'
      WHEN action IN ('buy', 'return', 'wear', 'abandon') THEN 'outcome'
      ELSE 'relevance'
    END,
    polarity = CASE
      WHEN weight > 0 THEN 1
      WHEN weight < 0 THEN -1
      ELSE 0
    END
WHERE polarity = 0 AND weight <> 0;

CREATE INDEX IF NOT EXISTS feedback_events_active_dim_idx
  ON public.feedback_events (issuer, subject, collection_id, dimension, created_at DESC)
  WHERE retracted_at IS NULL;

CREATE INDEX IF NOT EXISTS feedback_events_col_dim_idx
  ON public.feedback_events (collection_id, dimension, record_external_id)
  WHERE retracted_at IS NULL;

CREATE INDEX IF NOT EXISTS feedback_events_supersedes_idx
  ON public.feedback_events (supersedes_id)
  WHERE supersedes_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS feedback_events_context_tags_idx
  ON public.feedback_events USING gin (context_tags)
  WHERE cardinality(context_tags) > 0;
