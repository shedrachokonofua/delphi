-- Existing collections keep their original storage and embedding generations.
-- Row data is created lazily per new collection with an explicit dimension.
ALTER TABLE public.collections ADD COLUMN IF NOT EXISTS vector_config jsonb;
