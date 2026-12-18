-- 0007: pg_delphi control plane + fenced reconcile (extends the existing reconcile-session API).
--
-- * reconcile_sessions.fence_version: the producer's version high-water mark taken when the session
--   opened (after waiting out in-flight writers). Orphans are live records with version <= fence that
--   the producer did not list; anything newer was written after the snapshot and is never touched.
-- * reconcile_seen: external_ids listed by the producer in this session (fenced sessions only).
-- * collections.reconcile_floor_version: after a fenced commit, NATS upserts with version <= floor are
--   stale by construction (every row present at the snapshot was re-listed with a newer version), so a
--   late in-flight message can never resurrect a row the source no longer has.
-- * collections.managed_by: the Delphi-Source that owns the collection through delphi.control.*; a
--   second source can neither reshape nor delete it over NATS.
ALTER TABLE reconcile_sessions ADD COLUMN IF NOT EXISTS fence_version BIGINT;
ALTER TABLE reconcile_sessions ADD COLUMN IF NOT EXISTS force_republish BOOLEAN NOT NULL DEFAULT false;
ALTER TABLE reconcile_sessions ADD COLUMN IF NOT EXISTS source TEXT;

CREATE TABLE IF NOT EXISTS reconcile_seen (
  session_id  UUID NOT NULL REFERENCES reconcile_sessions(id) ON DELETE CASCADE,
  external_id TEXT NOT NULL,
  PRIMARY KEY (session_id, external_id)
);

ALTER TABLE collections ADD COLUMN IF NOT EXISTS reconcile_floor_version BIGINT;
ALTER TABLE collections ADD COLUMN IF NOT EXISTS managed_by TEXT;
