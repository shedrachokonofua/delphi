-- 0013_passage_chunk_id_unique.sql
-- Enforces unique producer-supplied/generated chunk_id within each passage_set (partition key included).

DO $$
BEGIN
  IF NOT EXISTS (
    SELECT 1
    FROM (
      SELECT collection_id, set_id, chunk_id
      FROM public.passages
      GROUP BY collection_id, set_id, chunk_id
      HAVING count(*) > 1
    ) dup
  ) THEN
    CREATE UNIQUE INDEX IF NOT EXISTS passages_set_chunk_id_uidx
      ON public.passages (collection_id, set_id, chunk_id);
  END IF;
END $$;
