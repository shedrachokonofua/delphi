-- Delphi 0002: Durable Feedback, Evaluation Harness, Personal Profiles & Derived Taggers

CREATE TABLE IF NOT EXISTS feedback_events (
  interaction_id     TEXT PRIMARY KEY,              -- caller-supplied dedupe ID
  search_id          TEXT,                          -- correlates to ExecutionInfo.SearchID
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  record_external_id TEXT NOT NULL,
  issuer             TEXT NOT NULL,
  subject            TEXT NOT NULL,
  action             TEXT NOT NULL CHECK (action IN ('impression', 'click', 'save', 'read', 'skip', 'dismiss', 'thumbs_up', 'thumbs_down')),
  position           INT,
  weight             REAL NOT NULL DEFAULT 1.0,
  metadata           JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS feedback_events_user_col_idx ON feedback_events (issuer, subject, collection_id, created_at DESC);
CREATE INDEX IF NOT EXISTS feedback_events_search_idx   ON feedback_events (search_id) WHERE search_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS eval_golden_sets (
  id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  name               TEXT NOT NULL,
  description        TEXT NOT NULL DEFAULT '',
  queries            JSONB NOT NULL DEFAULT '[]'::jsonb, -- [{query, filter, expected_external_ids, unanswerable}]
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (collection_id, name)
);

CREATE TABLE IF NOT EXISTS eval_runs (
  id                 UUID PRIMARY KEY,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  golden_set_name    TEXT NOT NULL,
  generation_id      BIGINT NOT NULL,
  profile_name       TEXT NOT NULL DEFAULT 'default',
  status             TEXT NOT NULL CHECK (status IN ('pending', 'running', 'completed', 'failed')),
  query_count        INT NOT NULL DEFAULT 0,
  recall_at_10       DOUBLE PRECISION,
  recall_at_120      DOUBLE PRECISION,
  ndcg_at_10         DOUBLE PRECISION,
  mrr                DOUBLE PRECISION,
  zero_hit_rate      DOUBLE PRECISION,
  p50_ms             DOUBLE PRECISION,
  p95_ms             DOUBLE PRECISION,
  details            JSONB NOT NULL DEFAULT '{}'::jsonb,
  error              TEXT NOT NULL DEFAULT '',
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  completed_at       TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS eval_runs_col_idx ON eval_runs (collection_id, created_at DESC);

CREATE TABLE IF NOT EXISTS user_profiles (
  issuer             TEXT NOT NULL,
  subject            TEXT NOT NULL,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  taste_rubric       TEXT NOT NULL DEFAULT '',
  positive_ids       TEXT[] NOT NULL DEFAULT '{}',
  negative_ids       TEXT[] NOT NULL DEFAULT '{}',
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (issuer, subject, collection_id)
);

-- Declarative derived.* auto-taggers per collection (never overwrite authoritative source fields)
ALTER TABLE collections
  ADD COLUMN IF NOT EXISTS auto_taggers JSONB NOT NULL DEFAULT '[]'::jsonb;
