-- 0010_filter_tokens: exact-match metadata inside the passage BM25 index.
--
-- passages.filter_tokens holds hashed (field, value) and tag tokens of the owning record. The index
-- passages_cN_bm25f_idx covers filter_tokens and chunk_text together, so a filtered search intersects
-- posting lists inside the index. New collections are born with it. For existing ones the background
-- filter indexer backfills tokens, builds the index concurrently and then sets filter_index_ready_at;
-- until then searches keep using passages_cN_bm25_idx.
ALTER TABLE passages
  ADD COLUMN IF NOT EXISTS filter_tokens TEXT NOT NULL DEFAULT '';

-- filter_index_seq: every record with write_seq at or below it has verified tokens.
ALTER TABLE collections
  ADD COLUMN IF NOT EXISTS filter_index_seq BIGINT NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS filter_index_ready_at TIMESTAMPTZ;
