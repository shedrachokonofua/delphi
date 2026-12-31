-- 0016_graph_evidence.sql
-- Adds provenance evidence JSONB column and forward/reverse relation traversal indexes
-- on public.record_links for bounded, permission-enforced graph exploration.

ALTER TABLE public.record_links
  ADD COLUMN IF NOT EXISTS evidence JSONB NOT NULL DEFAULT '{}'::jsonb;

CREATE INDEX IF NOT EXISTS record_links_src_rel_idx
  ON public.record_links (src_collection_id, src_external_id, relation);

CREATE INDEX IF NOT EXISTS record_links_dst_rel_idx
  ON public.record_links (dst_collection_id, dst_external_id, relation);
