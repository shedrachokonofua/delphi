-- 0015_change_feed.sql
-- Adds permission-aware, cursor-resumable change_events feed covering upsert, delete,
-- semantic_ready, derived_updated, and rubric_invalidated events without colliding on
-- multi-row reconcile write_seq values or mutating authoritative records.write_seq.

CREATE TABLE IF NOT EXISTS public.change_events (
  seq              BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  collection_id    INT NOT NULL REFERENCES public.collections(id) ON DELETE CASCADE,
  external_id      TEXT NOT NULL,
  event_kind       TEXT NOT NULL CHECK (event_kind IN ('upsert', 'delete', 'semantic_ready', 'derived_updated', 'rubric_invalidated')),
  record_version   BIGINT NOT NULL DEFAULT 0,
  record_write_seq BIGINT NOT NULL DEFAULT 0,
  derived_key      TEXT NOT NULL DEFAULT '',
  rubric_rev       TEXT NOT NULL DEFAULT '',
  occurred_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS change_events_col_seq_idx
  ON public.change_events (collection_id, seq ASC);

CREATE INDEX IF NOT EXISTS change_events_col_kind_seq_idx
  ON public.change_events (collection_id, event_kind, seq ASC);
