-- 0011_vector_filter_tokens: exact-match metadata beside each vector.
--
-- passage_bits.filter_tokens holds the first 32 bits of every token in passages.filter_tokens. The GIN index
-- passage_bits_gN_tok_idx finds the rows of a filter, so a filtered vector search compares only those instead of
-- reading the whole generation and joining every record. NULL means that the writer did not know the column: the
-- background filter indexer fills those rows in. New generations are born with the index. For existing ones the
-- indexer builds it concurrently and then sets filter_index_ready_at.
ALTER TABLE passage_bits
  ADD COLUMN IF NOT EXISTS filter_tokens INTEGER[];

-- filter_index_seq: the vectors of every record with write_seq at or below it have verified tokens.
ALTER TABLE embedding_generations
  ADD COLUMN IF NOT EXISTS filter_index_seq BIGINT,
  ADD COLUMN IF NOT EXISTS filter_index_ready_at TIMESTAMPTZ;
