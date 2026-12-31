package db

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	ChangeEventUpsert            = "upsert"
	ChangeEventDelete            = "delete"
	ChangeEventSemanticReady     = "semantic_ready"
	ChangeEventDerivedUpdated    = "derived_updated"
	ChangeEventRubricInvalidated = "rubric_invalidated"
)

// ChangeEvent represents one durable, cursor-resumable collection lifecycle event.
type ChangeEvent struct {
	Seq            int64
	CollectionID   int
	ExternalID     string
	EventKind      string
	RecordVersion  int64
	RecordWriteSeq int64
	DerivedKey     string
	RubricRev      string
	PreRow         []byte // optional sanitized pre-delete/pre-update row JSONB for scoped tombstone filtering (no title/body/derived)
	OccurredAt     time.Time
}

// AppendChangeEventTx writes a change event inside an existing DB transaction so event durability
// matches the authoritative mutation atomically.
func AppendChangeEventTx(ctx context.Context, tx pgx.Tx, ev ChangeEvent) (int64, error) {
	if tx == nil {
		return 0, nil
	}
	var pre any
	if len(ev.PreRow) > 0 {
		pre = ev.PreRow
	}
	var seq int64
	err := tx.QueryRow(ctx, `
		INSERT INTO public.change_events (
			collection_id, external_id, event_kind, record_version, record_write_seq, derived_key, rubric_rev, pre_row
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)
		RETURNING seq`,
		ev.CollectionID, ev.ExternalID, ev.EventKind, ev.RecordVersion, ev.RecordWriteSeq, ev.DerivedKey, ev.RubricRev, pre,
	).Scan(&seq)
	return seq, err
}

// AppendChangeEvent writes a change event directly using the primary pool.
func (s *Store) AppendChangeEvent(ctx context.Context, ev ChangeEvent) (int64, error) {
	if s == nil || s.Pool == nil {
		return 0, nil
	}
	var pre any
	if len(ev.PreRow) > 0 {
		pre = ev.PreRow
	}
	var seq int64
	err := s.Pool.QueryRow(ctx, `
		INSERT INTO public.change_events (
			collection_id, external_id, event_kind, record_version, record_write_seq, derived_key, rubric_rev, pre_row
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb)
		RETURNING seq`,
		ev.CollectionID, ev.ExternalID, ev.EventKind, ev.RecordVersion, ev.RecordWriteSeq, ev.DerivedKey, ev.RubricRev, pre,
	).Scan(&seq)
	return seq, err
}
