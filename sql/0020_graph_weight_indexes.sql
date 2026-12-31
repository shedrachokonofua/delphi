-- 0020_graph_weight_indexes.sql
-- Composite weight-ordered covering indexes on public.record_links so bounded per-direction
-- graph exploration stops scanning at limit+1 authorized rows even on high-degree hubs.

CREATE INDEX IF NOT EXISTS record_links_src_weight_idx
  ON public.record_links (src_collection_id, src_external_id, weight DESC, dst_collection_id, dst_external_id, relation);

CREATE INDEX IF NOT EXISTS record_links_dst_weight_idx
  ON public.record_links (dst_collection_id, dst_external_id, weight DESC, src_collection_id, src_external_id, relation);
