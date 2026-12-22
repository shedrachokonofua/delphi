package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// CollectionIngestStatus stores the latest ingest/control error and cumulative DLQ count
// for a collection (shared across HA replicas in public.collection_ingest_status).
type CollectionIngestStatus struct {
	CollectionName string     `json:"collection"`
	Stream         string     `json:"last_stream,omitempty"`
	LastOp         string     `json:"last_op,omitempty"`
	LastSource     string     `json:"last_source,omitempty"`
	LastError      string     `json:"last_error,omitempty"`
	LastErrorAt    *time.Time `json:"last_error_at,omitempty"`
	DLQCount       int64      `json:"dlq_count"`
	UpdatedAt      *time.Time `json:"updated_at,omitempty"`
}

const maxIngestErrorLen = 2048

// RecordIngestError upserts the last ingest/control error for collectionName and increments dlq_count when isDLQ is true.
func (s *Store) RecordIngestError(ctx context.Context, collectionName, stream, op, source, errMsg string, isDLQ bool) error {
	if s == nil || s.Pool == nil || collectionName == "" {
		return nil
	}
	if len(errMsg) > maxIngestErrorLen {
		errMsg = errMsg[:maxIngestErrorLen]
	}
	_, err := s.Pool.Exec(ctx, `
		INSERT INTO public.collection_ingest_status (
			collection_name, stream, last_op, last_source, last_error, last_error_at, dlq_count, updated_at
		) VALUES (
			$1, $2, $3, $4, $5, now(), CASE WHEN $6 THEN 1 ELSE 0 END, now()
		)
		ON CONFLICT (collection_name) DO UPDATE SET
			stream        = EXCLUDED.stream,
			last_op       = EXCLUDED.last_op,
			last_source   = EXCLUDED.last_source,
			last_error    = EXCLUDED.last_error,
			last_error_at = now(),
			dlq_count     = public.collection_ingest_status.dlq_count + CASE WHEN $6 THEN 1 ELSE 0 END,
			updated_at    = now()`,
		collectionName, stream, op, source, errMsg, isDLQ,
	)
	return err
}

// DecrementCollectionDLQ decrements dlq_count (floored at 0) after messages are redriven from the DLQ.
func (s *Store) DecrementCollectionDLQ(ctx context.Context, collectionName string, n int64) error {
	if s == nil || s.Pool == nil || collectionName == "" || n <= 0 {
		return nil
	}
	_, err := s.Pool.Exec(ctx, `
		UPDATE public.collection_ingest_status
		SET dlq_count  = GREATEST(0, dlq_count - $2),
		    updated_at = now()
		WHERE collection_name = $1`,
		collectionName, n,
	)
	return err
}

// GetCollectionIngestStatus returns the persisted control/ingest error & DLQ status for collectionName.
// Returns a zero-value status (dlq_count=0) when no errors have been recorded yet.
func (s *Store) GetCollectionIngestStatus(ctx context.Context, collectionName string) (*CollectionIngestStatus, error) {
	st := &CollectionIngestStatus{CollectionName: collectionName}
	if s == nil || s.Pool == nil {
		return st, nil
	}
	var updatedAt time.Time
	err := s.Pool.QueryRow(ctx, `
		SELECT stream, last_op, last_source, last_error, last_error_at, dlq_count, updated_at
		FROM public.collection_ingest_status
		WHERE collection_name = $1`, collectionName,
	).Scan(&st.Stream, &st.LastOp, &st.LastSource, &st.LastError, &st.LastErrorAt, &st.DLQCount, &updatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return st, nil
	}
	if err != nil {
		return nil, err
	}
	st.UpdatedAt = &updatedAt
	return st, nil
}

// GetCollectionWriteSeq returns the highest committed write_seq for col
// (max of collections.write_seq and MAX(write_seq) on its records leaf partition),
// updating the in-memory watermark with the observed value.
func (s *Store) GetCollectionWriteSeq(ctx context.Context, col *Collection) (int64, error) {
	if s == nil || s.Pool == nil || col == nil {
		return 0, nil
	}
	var seq int64
	q := fmt.Sprintf(`
		SELECT GREATEST(
			COALESCE((SELECT write_seq FROM public.collections WHERE id = $1), 0),
			COALESCE((SELECT MAX(write_seq) FROM public.%s), 0)
		)`, col.RecordsTable())
	if err := s.Pool.QueryRow(ctx, q, col.ID).Scan(&seq); err != nil {
		return 0, err
	}
	s.ObserveCollectionWriteSeq(col.ID, seq)
	return seq, nil
}

// GetCollectionWriteSeqAtLeast returns the local atomic watermark immediately when it
// already satisfies minWriteSeq (zero DB round-trips), falling through to SQL otherwise
// so cross-pod writes are still observed accurately.
func (s *Store) GetCollectionWriteSeqAtLeast(ctx context.Context, col *Collection, minWriteSeq int64) (int64, error) {
	if s == nil || col == nil {
		return 0, nil
	}
	if minWriteSeq > 0 {
		if cached := s.CachedCollectionWriteSeq(col.ID); cached >= minWriteSeq {
			return cached, nil
		}
	}
	return s.GetCollectionWriteSeq(ctx, col)
}
