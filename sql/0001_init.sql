-- Delphi v1.3 Converged M0/M1 PostgreSQL 18 Schema
-- Extensions: pgvector, pg_textsearch 1.6.1 (inline compaction), pg_trgm

CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_textsearch;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE TABLE collections (
  id                 INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name               TEXT NOT NULL UNIQUE,
  trust_domain       TEXT NOT NULL,
  description        TEXT NOT NULL DEFAULT '',
  egress_allowed     BOOLEAN NOT NULL DEFAULT false,
  valid_time_default TEXT NOT NULL DEFAULT 'all' CHECK (valid_time_default IN ('all', 'current')),
  source_epoch       TEXT NOT NULL,
  epoch_seq          BIGINT NOT NULL DEFAULT 1,
  write_seq          BIGINT NOT NULL DEFAULT 0,
  last_reconciled_at TIMESTAMPTZ,
  field_schema       JSONB NOT NULL DEFAULT '{}'::jsonb,
  profiles           JSONB NOT NULL DEFAULT '{}'::jsonb,
  profile_version    INT NOT NULL DEFAULT 1,
  active_generation  BIGINT,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE collection_grants (
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  issuer             TEXT NOT NULL,
  principal_type     TEXT NOT NULL CHECK (principal_type IN ('subject', 'role')),
  principal_value    TEXT NOT NULL,
  permission         TEXT NOT NULL CHECK (permission IN ('read', 'write', 'admin')),
  PRIMARY KEY (collection_id, issuer, principal_type, principal_value, permission)
);

CREATE TABLE embedding_generations (
  id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  embed_model        TEXT NOT NULL,
  litellm_model      TEXT NOT NULL,
  dimensions         INT NOT NULL DEFAULT 1024,
  chunker_version    TEXT NOT NULL DEFAULT 'v1',
  status             TEXT NOT NULL CHECK (status IN ('building', 'ready', 'active', 'retiring')),
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (collection_id, id)
);

ALTER TABLE collections
  ADD CONSTRAINT fk_collections_active_gen
  FOREIGN KEY (id, active_generation)
  REFERENCES embedding_generations(collection_id, id) DEFERRABLE INITIALLY DEFERRED;

-- LIST partitioned by collection_id; lifecycle controller creates leaf tables + leaf-to-leaf FKs
CREATE TABLE records (
  collection_id      INT NOT NULL,
  id                 BIGINT GENERATED ALWAYS AS IDENTITY,
  external_id        TEXT NOT NULL,
  parent_external_id TEXT,
  epoch_seq          BIGINT NOT NULL,
  version            BIGINT NOT NULL,
  write_seq          BIGINT NOT NULL,
  content_hash       TEXT NOT NULL,
  meta_hash          TEXT NOT NULL,
  deleted            BOOLEAN NOT NULL DEFAULT false,
  skip_embedding     BOOLEAN NOT NULL DEFAULT false,
  current_set_id     BIGINT,
  valid_from         TIMESTAMPTZ,
  valid_until        TIMESTAMPTZ,
  group_key          TEXT,
  occurred_at        TIMESTAMPTZ,
  slot_k1            TEXT,
  slot_k2            TEXT,
  slot_k3            TEXT,
  slot_k4            TEXT,
  slot_b1            BOOLEAN,
  slot_b2            BOOLEAN,
  slot_i1            BIGINT,
  slot_i2            BIGINT,
  actor_label        TEXT,
  tags               TEXT[] NOT NULL DEFAULT '{}',
  fields             JSONB NOT NULL DEFAULT '{}'::jsonb,
  derived            JSONB NOT NULL DEFAULT '{}'::jsonb,
  media              JSONB NOT NULL DEFAULT '[]'::jsonb,
  title              TEXT,
  body               TEXT,
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (collection_id, id),
  UNIQUE (collection_id, external_id)
) PARTITION BY LIST (collection_id);

-- Immutable passage sets (leaf-FK to records_c{id})
CREATE TABLE passage_sets (
  collection_id      INT NOT NULL,
  id                 BIGINT GENERATED ALWAYS AS IDENTITY,
  record_id          BIGINT NOT NULL,
  epoch_seq          BIGINT NOT NULL,
  record_version     BIGINT NOT NULL,
  chunker_version    TEXT NOT NULL,
  chunk_count        INT NOT NULL,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (collection_id, id),
  UNIQUE (collection_id, record_id, epoch_seq, record_version, chunker_version)
) PARTITION BY LIST (collection_id);

-- Passages (leaf-FK to passage_sets_c{id}; BM25 index per leaf partition)
CREATE TABLE passages (
  collection_id      INT NOT NULL,
  id                 BIGINT GENERATED ALWAYS AS IDENTITY,
  set_id             BIGINT NOT NULL,
  record_id          BIGINT NOT NULL,
  chunk_index        INT NOT NULL,
  chunk_id           TEXT NOT NULL,
  chunk_input_hash   TEXT NOT NULL,
  token_count        INT NOT NULL,
  chunk_text         TEXT NOT NULL,
  provenance         JSONB NOT NULL DEFAULT '{}'::jsonb,
  PRIMARY KEY (collection_id, id),
  UNIQUE (collection_id, set_id, chunk_index)
) PARTITION BY LIST (collection_id);

-- Physically split narrow binary-vector + hot-filter table (LIST partitioned by generation_id)
CREATE TABLE passage_bits (
  generation_id      BIGINT NOT NULL,
  passage_id         BIGINT NOT NULL,
  record_id          BIGINT NOT NULL,
  bits               bit(1024) NOT NULL,
  group_key          TEXT,
  occurred_at        TIMESTAMPTZ,
  valid_from         TIMESTAMPTZ,
  valid_until        TIMESTAMPTZ,
  slot_k1            TEXT,
  slot_k2            TEXT,
  slot_b1            BOOLEAN,
  tags               TEXT[] NOT NULL DEFAULT '{}',
  PRIMARY KEY (generation_id, passage_id)
) PARTITION BY LIST (generation_id);

-- Physically split FP16 rescore table (PK lookup only for top-K rescore; LIST partitioned by generation_id)
CREATE TABLE passage_vectors (
  generation_id      BIGINT NOT NULL,
  passage_id         BIGINT NOT NULL,
  chunk_input_hash   TEXT NOT NULL,
  embedding          halfvec(1024) STORAGE PLAIN NOT NULL,
  PRIMARY KEY (generation_id, passage_id)
) PARTITION BY LIST (generation_id);

-- CAS-leased async work queue
CREATE TABLE jobs (
  id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  priority           SMALLINT NOT NULL DEFAULT 1,
  job_kind           TEXT NOT NULL CHECK (job_kind IN ('embed', 'tag', 'eval')),
  dedupe_key         TEXT NOT NULL UNIQUE,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  generation_id      BIGINT,
  record_id          BIGINT,
  epoch_seq          BIGINT,
  record_version     BIGINT,
  payload            JSONB NOT NULL DEFAULT '{}'::jsonb,
  status             TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'processing', 'failed')),
  lease_token        UUID,
  lease_until        TIMESTAMPTZ,
  attempts           INT NOT NULL DEFAULT 0,
  last_error         TEXT NOT NULL DEFAULT '',
  available_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX jobs_dispatch_idx ON jobs (priority, available_at) WHERE status IN ('pending', 'processing');
CREATE INDEX jobs_record_idx   ON jobs (collection_id, record_id) WHERE record_id IS NOT NULL;

-- Safe sorted-range reconciliation sessions
CREATE TABLE reconcile_sessions (
  id                 UUID PRIMARY KEY,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  epoch_seq          BIGINT NOT NULL,
  start_write_seq    BIGINT NOT NULL,
  last_external_id   TEXT,
  last_page_seq      INT NOT NULL DEFAULT 0,
  max_delete_pct     SMALLINT NOT NULL DEFAULT 20,
  status             TEXT NOT NULL CHECK (status IN ('open', 'committed', 'aborted', 'expired')),
  received_count     BIGINT NOT NULL DEFAULT 0,
  pending_deletes    BIGINT NOT NULL DEFAULT 0,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at         TIMESTAMPTZ NOT NULL
);

CREATE TABLE reconcile_pages (
  session_id         UUID NOT NULL REFERENCES reconcile_sessions(id) ON DELETE CASCADE,
  page_seq           INT NOT NULL,
  page_digest        TEXT NOT NULL,
  entry_count        INT NOT NULL,
  missing_count      INT NOT NULL DEFAULT 0,
  stale_count        INT NOT NULL DEFAULT 0,
  orphan_delta       INT NOT NULL DEFAULT 0,
  PRIMARY KEY (session_id, page_seq)
);

CREATE TABLE reconcile_pending_deletes (
  session_id         UUID NOT NULL REFERENCES reconcile_sessions(id) ON DELETE CASCADE,
  external_id        TEXT NOT NULL,
  PRIMARY KEY (session_id, external_id)
);

-- Track applied schema migrations cleanly
CREATE TABLE IF NOT EXISTS schema_migrations (
  version            TEXT PRIMARY KEY,
  applied_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Lightweight Associative Graph (HippoRAG 2 style, no Neo4j)
CREATE TABLE record_links (
  src_collection_id  INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  src_external_id    TEXT NOT NULL,
  dst_collection_id  INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  dst_external_id    TEXT NOT NULL,
  relation           TEXT NOT NULL,
  weight             REAL NOT NULL DEFAULT 1.0,
  provenance         TEXT NOT NULL DEFAULT 'source',
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (src_collection_id, src_external_id, dst_collection_id, dst_external_id, relation)
);
CREATE INDEX record_links_dst_idx ON record_links (dst_collection_id, dst_external_id);
