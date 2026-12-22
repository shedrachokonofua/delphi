package ingest

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/events"
)

const (
	DefaultTTLSweepInterval  = 15 * time.Minute
	DefaultTTLSweepBatchSize = 500
)

// SweepExpiredRecords soft-deletes up to batchSize expired records (valid_until <= now()) in col,
// advancing write_seq and cleaning up passages/vectors/links/jobs consistently via tombstoneRecordTx.
// Uses FOR UPDATE SKIP LOCKED so multiple HA replicas can run the sweeper safely without contending.
func (s *Service) SweepExpiredRecords(ctx context.Context, col *db.Collection, batchSize int) (int, error) {
	if s == nil || s.Store == nil || s.Store.Pool == nil || col == nil {
		return 0, nil
	}
	if batchSize <= 0 {
		batchSize = DefaultTTLSweepBatchSize
	}
	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	type expiredRow struct {
		id       int64
		extID    string
		epochSeq int64
		version  int64
	}

	q := fmt.Sprintf(`
		SELECT id, external_id, epoch_seq, version
		FROM public.%s
		WHERE NOT deleted AND valid_until IS NOT NULL AND valid_until <= now()
		ORDER BY valid_until ASC, id ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, col.RecordsTable())
	rows, err := tx.Query(ctx, q, batchSize)
	if err != nil {
		return 0, fmt.Errorf("select expired records for %s: %w", col.Name, err)
	}
	var expired []expiredRow
	for rows.Next() {
		var r expiredRow
		if err := rows.Scan(&r.id, &r.extID, &r.epochSeq, &r.version); err != nil {
			rows.Close()
			return 0, err
		}
		expired = append(expired, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if len(expired) == 0 {
		return 0, nil
	}

	evts := make([]events.RecordIndexedEvent, 0, len(expired))
	for _, r := range expired {
		var writeSeq int64
		if err := tx.QueryRow(ctx, `SELECT nextval('delphi_write_seq')`).Scan(&writeSeq); err != nil {
			return 0, err
		}
		newVer := r.version + 1
		if err := s.tombstoneRecordTx(ctx, tx, col, r.id, r.extID, r.epochSeq, newVer, writeSeq); err != nil {
			return 0, fmt.Errorf("tombstone expired record %s/%s: %w", col.Name, r.extID, err)
		}
		evts = append(evts, events.RecordIndexedEvent{
			Collection:    col.Name,
			ExternalID:    r.extID,
			Version:       newVer,
			WriteSeq:      writeSeq,
			Deleted:       true,
			SemanticReady: true,
		})
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	if len(evts) > 0 {
		s.Store.ObserveCollectionWriteSeq(col.ID, evts[len(evts)-1].WriteSeq)
	}
	s.Store.InvalidateFreshness(col.ID)
	if s.Publisher != nil {
		for _, ev := range evts {
			s.Publisher.PublishRecordIndexed(ev)
		}
	}
	if s.Metrics != nil {
		s.Metrics.AddTTLSwept(col.Name, len(expired))
	}
	return len(expired), nil
}

// SweepAllExpiredCollections runs one bounded sweep pass across all collections.
func (s *Service) SweepAllExpiredCollections(ctx context.Context, batchSize int, logger *slog.Logger) (int, error) {
	if s == nil || s.Store == nil {
		return 0, nil
	}
	if logger == nil {
		logger = slog.Default()
	}
	cols, err := s.Store.ListCollections(ctx)
	if err != nil {
		return 0, err
	}
	total := 0
	for i := range cols {
		if ctx.Err() != nil {
			return total, ctx.Err()
		}
		n, err := s.SweepExpiredRecords(ctx, &cols[i], batchSize)
		if err != nil {
			logger.WarnContext(ctx, "ttl sweep failed for collection", "collection", cols[i].Name, "err", err)
			continue
		}
		if n > 0 {
			logger.InfoContext(ctx, "ttl sweep tombstoned expired records", "collection", cols[i].Name, "count", n)
			total += n
		}
	}
	return total, nil
}

// RunTTLSweeper periodically sweeps expired records until ctx is canceled.
func (s *Service) RunTTLSweeper(ctx context.Context, interval time.Duration, batchSize int, logger *slog.Logger) {
	if s == nil || interval <= 0 {
		return
	}
	if batchSize <= 0 {
		batchSize = DefaultTTLSweepBatchSize
	}
	if logger == nil {
		logger = slog.Default()
	}
	logger.Info("delphi valid_until TTL sweeper started", "interval", interval, "batch_size", batchSize)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			sweepCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
			_, err := s.SweepAllExpiredCollections(sweepCtx, batchSize, logger)
			cancel()
			if err != nil && ctx.Err() == nil {
				logger.Warn("delphi ttl sweep cycle failed", "err", err)
			}
		}
	}
}
