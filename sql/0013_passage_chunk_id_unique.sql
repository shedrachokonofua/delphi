-- 0013_passage_chunk_id_unique.sql
-- Enforces unique producer-supplied/generated chunk_id within each passage_set (partition key included).
-- Fails loudly with actionable diagnostics if legacy duplicate chunk_ids exist rather than silently
-- skipping the uniqueness constraint and marking this migration applied.

DO $$
DECLARE
  dup_count BIGINT;
BEGIN
  SELECT count(*) INTO dup_count
  FROM (
    SELECT collection_id, set_id, chunk_id
    FROM public.passages
    GROUP BY collection_id, set_id, chunk_id
    HAVING count(*) > 1
  ) dup;
  IF dup_count > 0 THEN
    RAISE EXCEPTION 'migration 0013_passage_chunk_id_unique failed: found % duplicate (collection_id, set_id, chunk_id) groups in public.passages; deduplicate or re-ingest affected records before retrying', dup_count;
  END IF;
  CREATE UNIQUE INDEX IF NOT EXISTS passages_set_chunk_id_uidx
    ON public.passages (collection_id, set_id, chunk_id);
END $$;
