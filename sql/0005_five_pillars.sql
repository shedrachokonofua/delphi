-- 0005_five_pillars.sql: Multimodal passages, lexical synonyms, agent feedback signals, and pure-Go LTR tables.

-- 1. Multimodal & lexical metadata on collections and generations
ALTER TABLE embedding_generations
  ADD COLUMN IF NOT EXISTS modalities TEXT[] NOT NULL DEFAULT '{text}';

ALTER TABLE collections
  ADD COLUMN IF NOT EXISTS enrichment JSONB NOT NULL DEFAULT '{}'::jsonb,
  ADD COLUMN IF NOT EXISTS synonyms   JSONB NOT NULL DEFAULT '{}'::jsonb;

-- 2. Multimodal columns on partitioned records, passages, and passage_bits (propagates to all leaf partitions)
ALTER TABLE records
  ADD COLUMN IF NOT EXISTS media_modalities TEXT[] NOT NULL DEFAULT '{}';

ALTER TABLE passages
  ADD COLUMN IF NOT EXISTS modality     TEXT NOT NULL DEFAULT 'text'
    CHECK (modality IN ('text', 'image', 'pdf_page', 'audio_segment', 'video_segment')),
  ADD COLUMN IF NOT EXISTS media_index  INT,
  ADD COLUMN IF NOT EXISTS media_uri    TEXT,
  ADD COLUMN IF NOT EXISTS media_mime   TEXT,
  ADD COLUMN IF NOT EXISTS media_sha256 TEXT,
  ADD COLUMN IF NOT EXISTS derived_text TEXT NOT NULL DEFAULT '',
  ADD COLUMN IF NOT EXISTS locator      JSONB NOT NULL DEFAULT '{}'::jsonb;

ALTER TABLE passage_bits
  ADD COLUMN IF NOT EXISTS modality TEXT NOT NULL DEFAULT 'text';

-- 3. Expand jobs.job_kind CHECK to include 'enrich' and 'ltr_train'
DO $$
DECLARE
  cname TEXT;
BEGIN
  SELECT conname INTO cname
  FROM pg_constraint
  WHERE conrelid = 'jobs'::regclass
    AND contype = 'c'
    AND pg_get_constraintdef(oid) LIKE '%job_kind%';
  IF cname IS NOT NULL THEN
    EXECUTE format('ALTER TABLE jobs DROP CONSTRAINT %I', cname);
  END IF;
  ALTER TABLE jobs
    ADD CONSTRAINT jobs_job_kind_check
    CHECK (job_kind IN ('embed', 'enrich', 'tag', 'eval', 'ltr_train'));
END $$;

-- 4. Expand feedback_events.action CHECK for agent utility signals ('cite', 'context_open')
DO $$
DECLARE
  cname TEXT;
BEGIN
  SELECT conname INTO cname
  FROM pg_constraint
  WHERE conrelid = 'feedback_events'::regclass
    AND contype = 'c'
    AND pg_get_constraintdef(oid) LIKE '%action%';
  IF cname IS NOT NULL THEN
    EXECUTE format('ALTER TABLE feedback_events DROP CONSTRAINT %I', cname);
  END IF;
  ALTER TABLE feedback_events
    ADD CONSTRAINT feedback_events_action_check
    CHECK (action IN ('impression', 'click', 'save', 'read', 'skip', 'dismiss', 'thumbs_up', 'thumbs_down', 'cite', 'context_open'));
END $$;

-- 5. Pure-Go LTR: candidate feature logs and versioned regularized pairwise ranker models
CREATE TABLE IF NOT EXISTS search_feature_logs (
  search_id          TEXT NOT NULL,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  profile_name       TEXT NOT NULL,
  query_text         TEXT NOT NULL,
  record_external_id TEXT NOT NULL,
  position           INT NOT NULL,
  features           DOUBLE PRECISION[] NOT NULL,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (search_id, record_external_id)
);
CREATE INDEX IF NOT EXISTS search_feature_logs_col_idx ON search_feature_logs (collection_id, created_at DESC);

CREATE TABLE IF NOT EXISTS ltr_models (
  id               BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  collection_id    INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  profile_name     TEXT NOT NULL DEFAULT 'default',
  version          INT NOT NULL,
  status           TEXT NOT NULL CHECK (status IN ('candidate', 'active', 'retired', 'rejected')),
  feature_names    TEXT[] NOT NULL,
  weights          DOUBLE PRECISION[] NOT NULL,
  bias             DOUBLE PRECISION NOT NULL DEFAULT 0,
  l2_lambda        DOUBLE PRECISION NOT NULL DEFAULT 0.1,
  training_pairs   INT NOT NULL DEFAULT 0,
  source_counts    JSONB NOT NULL DEFAULT '{}'::jsonb,
  baseline_ndcg10  DOUBLE PRECISION,
  candidate_ndcg10 DOUBLE PRECISION,
  baseline_p95_ms  DOUBLE PRECISION,
  candidate_p95_ms DOUBLE PRECISION,
  notes            TEXT NOT NULL DEFAULT '',
  created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  promoted_at      TIMESTAMPTZ,
  UNIQUE (collection_id, profile_name, version)
);
CREATE INDEX IF NOT EXISTS ltr_models_active_idx ON ltr_models (collection_id, profile_name) WHERE status = 'active';
