package ingest

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/events"
)

// This file holds the producer-fenced write paths used by the JetStream consumers (pg_delphi and any
// other at-least-once, possibly reordered producer). The HTTP API keeps its original semantics.

// ErrMassDeleteStop is defined in service.go for CommitReconcileSession; fenced sessions reuse it.

// DeleteRecordTombstoning is DeleteRecord for reordered delivery: when the record does not exist yet,
// a versioned tombstone is written instead of returning ErrNotFound. Without it, a delete processed
// before the (older) upsert it supersedes would be acked as a no-op and the late upsert would then
// create a row the source already deleted.
func (s *Service) DeleteRecordTombstoning(ctx context.Context, col *db.Collection, externalID string, sourceEpoch *string, version int64) (*UpsertOutput, error) {
	if externalID == "" {
		return nil, fmt.Errorf("%w: external_id required", ErrBadRequest)
	}
	for attempt := 0; attempt < 2; attempt++ {
		out, inserted, err := s.insertTombstoneIfAbsent(ctx, col, externalID, sourceEpoch, version)
		if err != nil {
			return nil, err
		}
		if inserted {
			return out, nil
		}
		v := version
		out, err = s.DeleteRecord(ctx, col, externalID, sourceEpoch, &v)
		if errors.Is(err, ErrNotFound) {
			continue // row vanished between the two transactions (collection reset); retry once
		}
		return out, err
	}
	return nil, fmt.Errorf("%w: tombstone race for %q", ErrConflict, externalID)
}

// insertTombstoneIfAbsent inserts a deleted placeholder row carrying the producer version when no row
// exists. Returns inserted=false when a row already exists (caller falls back to the fenced update).
func (s *Service) insertTombstoneIfAbsent(ctx context.Context, col *db.Collection, externalID string, sourceEpoch *string, version int64) (*UpsertOutput, bool, error) {
	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, false, err
	}
	defer tx.Rollback(ctx)

	var epochSeq, writeSeq, activeGen int64
	var activeEpoch string
	if err := tx.QueryRow(ctx, `
		SELECT source_epoch, epoch_seq, COALESCE(active_generation, 0) FROM collections WHERE id = $1 FOR SHARE`,
		col.ID,
	).Scan(&activeEpoch, &epochSeq, &activeGen); err != nil {
		return nil, false, err
	}
	if sourceEpoch != nil && *sourceEpoch != "" && *sourceEpoch != activeEpoch {
		return nil, false, fmt.Errorf("%w: source_epoch mismatch", ErrConflict)
	}
	var exists bool
	if err := tx.QueryRow(ctx, fmt.Sprintf(`SELECT EXISTS (SELECT 1 FROM %s WHERE external_id = $1)`, col.RecordsTable()), externalID).Scan(&exists); err != nil {
		return nil, false, err
	}
	if DecideDelete(RecordState{Exists: exists}, epochSeq, &version, true) != VerdictInsertTombstone {
		return nil, false, nil
	}
	if err := tx.QueryRow(ctx, `SELECT nextval('delphi_write_seq')`).Scan(&writeSeq); err != nil {
		return nil, false, err
	}
	tag, err := tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %s (collection_id, external_id, epoch_seq, version, write_seq, content_hash, meta_hash, deleted, skip_embedding)
		VALUES ($1, $2, $3, $4, $5, '', '', true, true)
		ON CONFLICT (collection_id, external_id) DO NOTHING`, col.RecordsTable()),
		col.ID, externalID, epochSeq, version, writeSeq)
	if err != nil {
		return nil, false, err
	}
	if tag.RowsAffected() == 0 {
		return nil, false, nil
	}
	if _, err := db.AppendChangeEventTx(ctx, tx, db.ChangeEvent{
		CollectionID:   col.ID,
		ExternalID:     externalID,
		EventKind:      db.ChangeEventDelete,
		RecordVersion:  version,
		RecordWriteSeq: writeSeq,
	}); err != nil {
		return nil, false, fmt.Errorf("append tombstone change event: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, err
	}
	return &UpsertOutput{
		ExternalID:     externalID,
		Status:         "accepted",
		Version:        version,
		WriteSeq:       writeSeq,
		LexicalVisible: false,
		SemanticStatus: "skipped",
		GenerationID:   activeGen,
	}, true, nil
}

// --- Fenced reconcile (pg_delphi over delphi.control.<collection>.reconcile) ---
//
// Protocol (all messages on one serial control consumer, in producer commit order):
//
//	open   {session_id, fence_version, max_delete_pct, force}
//	page   {session_id, page_seq, records[]}   records are full NATSIngestMessage upserts, ascending
//	commit {session_id, expected_count, allow_mass_delete}
//
// The producer takes fence_version from its version sequence and waits for every transaction that was
// in flight at that moment before scanning, so: every row present in the source has a page entry, and
// every source write the scan could have missed carries a version > fence. Hence on commit:
//
//   - orphans = live records with version <= fence that no page listed  (tombstoned, version = fence)
//   - records with version > fence are never touched (written after the snapshot)
//   - the collection's reconcile floor rises to fence, so late NATS upserts with version <= fence are
//     ignored as stale: a row present at the snapshot was re-listed (and repaired with a version > fence)
//     and a row absent at the snapshot must stay absent.
//
// Page entries whose content_hash/meta_hash already match are left untouched (no write, no re-embed);
// differing or missing ones are upserted with the page version. force=true upserts every entry.

// FencedReconcileOpen describes an `open` control message.
type FencedReconcileOpen struct {
	SessionID    uuid.UUID
	FenceVersion int64
	MaxDeletePct int
	Force        bool
	Source       string
}

// FencedPageResult summarizes one applied page.
type FencedPageResult struct {
	PageSeq   int
	Checked   int
	Repaired  int // rewritten: missing, tombstoned, different or forced
	Confirmed int // identical: version advanced to the page version, nothing rewritten
	Replayed  bool
}

// FencedCommitResult summarizes a committed session.
type FencedCommitResult struct {
	Received  int64
	Orphaned  int
	Floor     int64
	Committed bool // false when the session was already committed (idempotent replay)
}

const fencedSessionTTL = 6 * time.Hour

// OpenFencedReconcile opens (idempotently, keyed by the producer's session id) a fenced session.
func (s *Service) OpenFencedReconcile(ctx context.Context, col *db.Collection, in FencedReconcileOpen) error {
	if in.SessionID == uuid.Nil {
		return fmt.Errorf("%w: session_id required", ErrBadRequest)
	}
	if in.FenceVersion <= 0 {
		return fmt.Errorf("%w: fence_version must be > 0", ErrBadRequest)
	}
	if in.MaxDeletePct <= 0 || in.MaxDeletePct > 100 {
		in.MaxDeletePct = 20
	}
	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	var existingCol int
	err = tx.QueryRow(ctx, `SELECT collection_id FROM reconcile_sessions WHERE id = $1`, in.SessionID).Scan(&existingCol)
	if err == nil {
		if existingCol != col.ID {
			return fmt.Errorf("%w: session %s belongs to another collection", ErrConflict, in.SessionID)
		}
		return nil // replayed open
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}

	var epochSeq, startWriteSeq int64
	if err := tx.QueryRow(ctx, `SELECT epoch_seq FROM collections WHERE id = $1 FOR UPDATE`, col.ID).Scan(&epochSeq); err != nil {
		return err
	}
	if err := tx.QueryRow(ctx, `SELECT nextval('delphi_write_seq')`).Scan(&startWriteSeq); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO reconcile_sessions (id, collection_id, epoch_seq, start_write_seq, max_delete_pct, status, expires_at, fence_version, force_republish, source)
		VALUES ($1, $2, $3, $4, $5, 'open', $6, $7, $8, NULLIF($9, ''))`,
		in.SessionID, col.ID, epochSeq, startWriteSeq, in.MaxDeletePct, time.Now().UTC().Add(fencedSessionTTL),
		in.FenceVersion, in.Force, in.Source,
	); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type fencedSession struct {
	collectionID int
	epochSeq     int64
	fence        int64
	force        bool
	status       string
	lastPageSeq  int
	received     int64
	maxDelPct    int
	expiresAt    time.Time
}

func loadFencedSession(ctx context.Context, q pgx.Tx, id uuid.UUID, forUpdate bool) (*fencedSession, error) {
	lock := ""
	if forUpdate {
		lock = " FOR UPDATE"
	}
	var fs fencedSession
	var fence *int64
	err := q.QueryRow(ctx, `
		SELECT collection_id, epoch_seq, fence_version, force_republish, status, last_page_seq, received_count, max_delete_pct, expires_at
		FROM reconcile_sessions WHERE id = $1`+lock, id,
	).Scan(&fs.collectionID, &fs.epochSeq, &fence, &fs.force, &fs.status, &fs.lastPageSeq, &fs.received, &fs.maxDelPct, &fs.expiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if fence == nil {
		return nil, fmt.Errorf("%w: session %s is not a fenced session", ErrBadRequest, id)
	}
	fs.fence = *fence
	return &fs, nil
}

// ApplyFencedReconcilePage repairs drifted/missing records from one page and records them as seen.
// Retrying the same page_seq with the same digest is a no-op.
func (s *Service) ApplyFencedReconcilePage(ctx context.Context, col *db.Collection, sessionID uuid.UUID, pageSeq int, pageDigest string, records []UpsertInput) (*FencedPageResult, error) {
	// Phase 1: validate the session/page (short read-only check; the bookkeeping commit re-validates).
	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	fs, err := loadFencedSession(ctx, tx, sessionID, false)
	if err != nil {
		tx.Rollback(ctx)
		return nil, err
	}
	var prevDigest string
	perr := tx.QueryRow(ctx, `SELECT page_digest FROM reconcile_pages WHERE session_id = $1 AND page_seq = $2`, sessionID, pageSeq).Scan(&prevDigest)
	tx.Rollback(ctx)
	if fs.collectionID != col.ID {
		return nil, fmt.Errorf("%w: session %s belongs to another collection", ErrConflict, sessionID)
	}
	if perr == nil {
		if prevDigest == pageDigest {
			return &FencedPageResult{PageSeq: pageSeq, Replayed: true}, nil
		}
		return nil, fmt.Errorf("%w: page_seq %d retried with different page_digest", ErrConflict, pageSeq)
	}
	if !errors.Is(perr, pgx.ErrNoRows) {
		return nil, perr
	}
	if fs.status != "open" || time.Now().UTC().After(fs.expiresAt) {
		return nil, fmt.Errorf("%w: session %s is %s", ErrConflict, sessionID, fs.status)
	}
	if pageSeq != fs.lastPageSeq+1 {
		return nil, fmt.Errorf("%w: expected page_seq %d, got %d", ErrBadRequest, fs.lastPageSeq+1, pageSeq)
	}
	for i := range records {
		if records[i].ExternalID == "" {
			return nil, fmt.Errorf("%w: page entry %d has no external_id", ErrBadRequest, i)
		}
		if i > 0 && records[i].ExternalID <= records[i-1].ExternalID {
			return nil, fmt.Errorf("%w: page entries must be strictly ascending (COLLATE \"C\")", ErrBadRequest)
		}
		if records[i].Version <= fs.fence {
			return nil, fmt.Errorf("%w: page entry %q version %d must exceed fence %d", ErrBadRequest, records[i].ExternalID, records[i].Version, fs.fence)
		}
	}

	// Phase 2: repair. Each upsert is its own fenced transaction (idempotent on retry: same version+hash => unchanged).
	res := &FencedPageResult{PageSeq: pageSeq, Checked: len(records)}
	if len(records) > 0 {
		ids := make([]string, len(records))
		for i, r := range records {
			ids[i] = r.ExternalID
		}
		existing := make(map[string]RecordState, len(records))
		rows, err := s.Store.Pool.Query(ctx, fmt.Sprintf(`SELECT external_id, epoch_seq, version, content_hash, meta_hash, deleted FROM %s WHERE external_id = ANY($1)`, col.RecordsTable()), ids)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var ext string
			c := RecordState{Exists: true}
			if err := rows.Scan(&ext, &c.Epoch, &c.Version, &c.ContentHash, &c.MetaHash, &c.Deleted); err != nil {
				rows.Close()
				return nil, err
			}
			existing[ext] = c
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
		var upserts, confirm []UpsertInput
		for _, r := range records {
			// The hashes do not cover caller-provided coordinates. Use
			// the normal row-locked upsert for vector identity and versioning.
			if col.Vector == nil && r.Vector == nil && DecidePageEntry(existing[r.ExternalID], r.ContentHash, r.MetaHash, fs.force) == PageConfirm {
				confirm = append(confirm, r)
			} else {
				upserts = append(upserts, r)
			}
		}
		// Identical records are confirmed at the page version in one statement. The hash re-check in
		// the UPDATE makes it atomic against concurrent ingest: anything that changed since the read
		// above falls back to a full fenced upsert.
		raced, err := s.confirmPageVersions(ctx, col, confirm)
		if err != nil {
			return nil, err
		}
		res.Confirmed = len(confirm) - len(raced)
		for _, r := range append(upserts, raced...) {
			if r.SourceEpoch == "" || r.SourceEpoch == "*" {
				r.SourceEpoch = col.SourceEpoch
			}
			out, err := s.UpsertRecord(ctx, col, r)
			if err != nil {
				return nil, fmt.Errorf("repair %q: %w", r.ExternalID, err)
			}
			if out.Status == "accepted" {
				res.Repaired++
			}
		}
	}

	// Phase 3: bookkeeping (seen set + page row + cursor) atomically, re-checking the session.
	tx, err = s.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	fs, err = loadFencedSession(ctx, tx, sessionID, true)
	if err != nil {
		return nil, err
	}
	if fs.status != "open" || fs.lastPageSeq+1 != pageSeq {
		return nil, fmt.Errorf("%w: session %s advanced concurrently", ErrConflict, sessionID)
	}
	if len(records) > 0 {
		ids := make([]string, len(records))
		for i, r := range records {
			ids[i] = r.ExternalID
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO reconcile_seen (session_id, external_id)
			SELECT $1, unnest($2::text[]) ON CONFLICT DO NOTHING`, sessionID, ids); err != nil {
			return nil, err
		}
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO reconcile_pages (session_id, page_seq, page_digest, entry_count, missing_count, stale_count, orphan_delta)
		VALUES ($1, $2, $3, $4, 0, $5, 0)`,
		sessionID, pageSeq, pageDigest, len(records), res.Repaired); err != nil {
		return nil, err
	}
	var last *string
	if len(records) > 0 {
		v := records[len(records)-1].ExternalID
		last = &v
	}
	if _, err := tx.Exec(ctx, `
		UPDATE reconcile_sessions
		SET last_page_seq = $2, received_count = received_count + $3, last_external_id = COALESCE($4, last_external_id)
		WHERE id = $1`, sessionID, pageSeq, len(records), last); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return res, nil
}

// CommitFencedReconcile tombstones fenced orphans (subject to the mass-delete guard) and raises the
// collection's reconcile floor. Replaying a committed session is a no-op.
func (s *Service) CommitFencedReconcile(ctx context.Context, col *db.Collection, sessionID uuid.UUID, expectedCount int64, allowMassDelete bool) (*FencedCommitResult, error) {
	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	fs, err := loadFencedSession(ctx, tx, sessionID, true)
	if err != nil {
		return nil, err
	}
	if fs.collectionID != col.ID {
		return nil, fmt.Errorf("%w: session %s belongs to another collection", ErrConflict, sessionID)
	}
	if fs.status == "committed" {
		return &FencedCommitResult{Received: fs.received, Floor: fs.fence}, nil
	}

	// Serializes against concurrent upserts' FOR SHARE and epoch rotation (same as CommitReconcileSession).
	var colEpochSeq, writeSeq int64
	if err := tx.QueryRow(ctx, `
		UPDATE collections SET write_seq = nextval('delphi_write_seq'), last_reconciled_at = now(), updated_at = now()
		WHERE id = $1 RETURNING epoch_seq, write_seq`, col.ID).Scan(&colEpochSeq, &writeSeq); err != nil {
		return nil, err
	}
	if fs.status != "open" || fs.epochSeq != colEpochSeq {
		return nil, fmt.Errorf("%w: session %s is %s or epoch rotated", ErrConflict, sessionID, fs.status)
	}
	if fs.received != expectedCount {
		return nil, fmt.Errorf("%w: expected_count %d != received_count %d", ErrConflict, expectedCount, fs.received)
	}

	rows, err := tx.Query(ctx, fmt.Sprintf(`
		SELECT r.id, r.external_id
		FROM %s r
		WHERE NOT r.deleted AND r.version <= $2
		  AND NOT EXISTS (SELECT 1 FROM reconcile_seen s WHERE s.session_id = $1 AND s.external_id = r.external_id)
		FOR UPDATE OF r`, col.RecordsTable()), sessionID, fs.fence)
	if err != nil {
		return nil, err
	}
	type orphan struct {
		id  int64
		ext string
	}
	var orphans []orphan
	for rows.Next() {
		var o orphan
		if err := rows.Scan(&o.id, &o.ext); err != nil {
			rows.Close()
			return nil, err
		}
		orphans = append(orphans, o)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	var totalLive int64
	if err := tx.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s WHERE NOT deleted`, col.RecordsTable())).Scan(&totalLive); err != nil {
		return nil, err
	}
	if MassDeleteExceeded(int64(len(orphans)), totalLive, fs.maxDelPct, allowMassDelete) {
		return nil, fmt.Errorf("%w: refusing to delete %d/%d records (exceeds max_delete_pct=%d%%); re-run with allow_mass_delete",
			ErrMassDeleteStop, len(orphans), totalLive, fs.maxDelPct)
	}

	var indexed []events.RecordIndexedEvent
	for _, o := range orphans {
		if err := s.tombstoneRecordTx(ctx, tx, col, o.id, o.ext, colEpochSeq, fs.fence, writeSeq); err != nil {
			return nil, err
		}
		indexed = append(indexed, events.RecordIndexedEvent{
			Collection: col.Name, ExternalID: o.ext, Version: fs.fence, WriteSeq: writeSeq, Deleted: true, SemanticReady: true,
		})
	}
	if _, err := tx.Exec(ctx, `
		UPDATE collections SET reconcile_floor_version = GREATEST(COALESCE(reconcile_floor_version, 0), $2) WHERE id = $1`,
		col.ID, fs.fence); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `UPDATE reconcile_sessions SET status = 'committed', pending_deletes = $2 WHERE id = $1`, sessionID, len(orphans)); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM reconcile_seen WHERE session_id = $1`, sessionID); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	s.Store.ObserveCollectionWriteSeq(col.ID, writeSeq)
	if s.Publisher != nil {
		for _, ev := range indexed {
			s.Publisher.PublishRecordIndexed(ev)
		}
	}
	return &FencedCommitResult{Received: fs.received, Orphaned: len(orphans), Floor: fs.fence, Committed: true}, nil
}

// confirmPageVersions advances identical records to their page version (DecidePageEntry ==
// PageConfirm) without rewriting them. It returns the records that no longer matched by the time of
// the UPDATE (a concurrent ingest write raced the read); the caller upserts those in full.
func (s *Service) confirmPageVersions(ctx context.Context, col *db.Collection, recs []UpsertInput) ([]UpsertInput, error) {
	if len(recs) == 0 {
		return nil, nil
	}
	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	var epochSeq int64
	// Same collection lock as UpsertRecord: serializes against epoch rotation and reconcile commit.
	if err := tx.QueryRow(ctx, `SELECT epoch_seq FROM collections WHERE id = $1 FOR SHARE`, col.ID).Scan(&epochSeq); err != nil {
		return nil, err
	}
	exts := make([]string, len(recs))
	vers := make([]int64, len(recs))
	chs := make([]string, len(recs))
	mhs := make([]string, len(recs))
	for i, r := range recs {
		exts[i], vers[i], chs[i], mhs[i] = r.ExternalID, r.Version, r.ContentHash, r.MetaHash
	}
	rows, err := tx.Query(ctx, fmt.Sprintf(`
		UPDATE %s r SET version = c.v
		  FROM unnest($1::text[], $2::bigint[], $3::text[], $4::text[]) AS c(ext, v, ch, mh)
		 WHERE r.external_id = c.ext AND r.epoch_seq = $5 AND NOT r.deleted
		   AND r.content_hash = c.ch AND r.meta_hash = c.mh AND r.version < c.v
		RETURNING r.external_id`, col.RecordsTable()), exts, vers, chs, mhs, epochSeq)
	if err != nil {
		return nil, err
	}
	done := make(map[string]bool, len(recs))
	for rows.Next() {
		var ext string
		if err := rows.Scan(&ext); err != nil {
			rows.Close()
			return nil, err
		}
		done[ext] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	var raced []UpsertInput
	for _, r := range recs {
		if !done[r.ExternalID] {
			raced = append(raced, r)
		}
	}
	return raced, nil
}
