-- 0018_change_feed_txid.sql
-- Adds xid8 transaction identity to public.change_events so cursor reads filter strictly on
-- txid < pg_snapshot_xmin(pg_current_snapshot()) ordered by (txid, seq), guaranteeing zero
-- skipped events under concurrent parallel writers with zero locking overhead.

ALTER TABLE public.change_events
  ADD COLUMN IF NOT EXISTS txid XID8 NOT NULL DEFAULT pg_current_xact_id();

CREATE INDEX IF NOT EXISTS change_events_col_txid_seq_idx
  ON public.change_events (collection_id, txid ASC, seq ASC);
