package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

const (
	DefaultFilterIndexInterval = time.Minute
	filterIndexBatch           = 500
	// The previous image searches passages_cN_bm25_idx by name, so keep that index long enough to roll back.
	legacyIndexGrace = 7 * 24 * time.Hour
)

// The filter indexer guarantees that every live passage carries the filter tokens of its record.
//
// Writers already store tokens in the same transaction as the record. The indexer re-checks each write once,
// in write_seq order, which covers what writers cannot: rows that predate tokens, and rows written by an older
// replica during a rolling deploy or a rollback. When a collection is fully checked it builds the filtered
// BM25 index and switches search over to it. Each embedding generation then gets the same treatment.

// RunFilterIndexer checks all collections every interval until ctx ends. Any number of replicas may run it;
// an advisory lock lets one work at a time.
func (s *Service) RunFilterIndexer(ctx context.Context, interval time.Duration, logger *slog.Logger) {
	if s == nil || interval <= 0 {
		return
	}
	if logger == nil {
		logger = slog.Default()
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.IndexFilters(ctx, logger); err != nil && ctx.Err() == nil {
				logger.Warn("filter indexer pass failed", "err", err)
			}
		}
	}
}

// IndexFilters runs one pass over every collection. A collection that fails is logged and retried next pass.
func (s *Service) IndexFilters(ctx context.Context, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}
	conn, err := s.Store.Pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	var locked bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock(hashtext('delphi_filter_index'))`).Scan(&locked); err != nil || !locked {
		return err
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, _ = conn.Exec(unlockCtx, `SELECT pg_advisory_unlock(hashtext('delphi_filter_index'))`)
	}()

	cols, err := s.Store.ListCollections(ctx)
	if err != nil {
		return err
	}
	for i := range cols {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !cols[i].HasPassages() {
			continue
		}
		if err := indexCollectionFilters(ctx, conn, &cols[i], logger); err != nil {
			logger.WarnContext(ctx, "filter indexing failed", "collection", cols[i].Name, "err", err)
			continue // vectors copy their tokens from the passages
		}
		if err := indexVectorFilters(ctx, conn, &cols[i], logger); err != nil {
			logger.WarnContext(ctx, "vector filter indexing failed", "collection", cols[i].Name, "err", err)
		}
	}
	return nil
}

func indexCollectionFilters(ctx context.Context, conn *pgxpool.Conn, col *db.Collection, logger *slog.Logger) error {
	fixed, err := verifyFilterTokens(ctx, conn, col)
	if err != nil {
		return err
	}
	if fixed > 0 {
		logger.InfoContext(ctx, "filter tokens corrected", "collection", col.Name, "records", fixed)
	}
	if col.FilterIndexReady {
		return dropLegacyPassageIndex(ctx, conn, col, logger)
	}

	started := time.Now()
	if err := buildFilterIndex(ctx, conn, col); err != nil {
		return err
	}
	// An older replica may have written during the build.
	if _, err := verifyFilterTokens(ctx, conn, col); err != nil {
		return err
	}
	if _, err := conn.Exec(ctx, `UPDATE collections SET filter_index_ready_at = now() WHERE id = $1`, col.ID); err != nil {
		return err
	}
	logger.InfoContext(ctx, "filtered search index ready", "collection", col.Name, "build", time.Since(started).Round(time.Millisecond))
	return nil
}

// verifyFilterTokens checks every record written since the last pass and returns how many it corrected.
func verifyFilterTokens(ctx context.Context, conn *pgxpool.Conn, col *db.Collection) (int, error) {
	var from, newest int64
	if err := conn.QueryRow(ctx, fmt.Sprintf(`
		SELECT filter_index_seq, COALESCE((SELECT max(write_seq) FROM %s), 0) FROM collections WHERE id = $1`, col.RecordsTable()), col.ID,
	).Scan(&from, &newest); err != nil {
		return 0, err
	}
	if newest <= from {
		return 0, nil
	}
	upTo, err := settledWriteSeq(ctx, conn, col.ID)
	if err != nil {
		return 0, err
	}

	fixed := 0
	afterSeq, afterID := from, int64(1<<62)
	for {
		stale, last, err := staleTokenRecords(ctx, conn, col, afterSeq, afterID, upTo)
		if err != nil {
			return fixed, err
		}
		if last.id == 0 {
			break
		}
		if len(stale) > 0 {
			if err := rewriteFilterTokens(ctx, conn, col, stale); err != nil {
				return fixed, err
			}
			fixed += len(stale)
		}
		afterSeq, afterID = last.seq, last.id
		// One write_seq can span batches, so only the ones before it are complete. A restart resumes here.
		if err := saveFilterIndexSeq(ctx, conn, col.ID, last.seq-1); err != nil {
			return fixed, err
		}
	}
	return fixed, saveFilterIndexSeq(ctx, conn, col.ID, upTo)
}

func saveFilterIndexSeq(ctx context.Context, conn *pgxpool.Conn, colID int, seq int64) error {
	_, err := conn.Exec(ctx, `UPDATE collections SET filter_index_seq = GREATEST(filter_index_seq, $2) WHERE id = $1`, colID, seq)
	return err
}

// settledWriteSeq returns a write_seq at or below which every write to the collection has committed or rolled
// back. Writers draw their write_seq while holding a share lock on the collection row, so once this holds the
// row exclusively no lower number is still in flight.
func settledWriteSeq(ctx context.Context, conn *pgxpool.Conn, colID int) (int64, error) {
	var seq int64
	err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '2s'`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT 1 FROM collections WHERE id = $1 FOR UPDATE`, colID); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT last_value FROM delphi_write_seq`).Scan(&seq)
	})
	return seq, err
}

type recordPos struct{ seq, id int64 }

// staleTokenRecords reads one batch in (write_seq, id) order and returns the ids whose passages carry other
// tokens than the record calls for. It takes no locks: a clean collection costs reads only.
func staleTokenRecords(ctx context.Context, conn *pgxpool.Conn, col *db.Collection, afterSeq, afterID, upTo int64) ([]int64, recordPos, error) {
	rows, err := conn.Query(ctx, fmt.Sprintf(`
		SELECT r.id, r.write_seq, r.fields, r.tags,
		       ARRAY(SELECT DISTINCT p.filter_tokens FROM %s p WHERE p.record_id = r.id)
		FROM %s r
		WHERE (r.write_seq, r.id) > ($1, $2) AND r.write_seq <= $3
		ORDER BY r.write_seq, r.id
		LIMIT %d`, col.PassagesTable(), col.RecordsTable(), filterIndexBatch), afterSeq, afterID, upTo)
	if err != nil {
		return nil, recordPos{}, err
	}
	defer rows.Close()
	var stale []int64
	var last recordPos
	for rows.Next() {
		var fieldsRaw []byte
		var tags, stored []string
		if err := rows.Scan(&last.id, &last.seq, &fieldsRaw, &tags, &stored); err != nil {
			return nil, recordPos{}, err
		}
		want, err := storedRecordTokens(fieldsRaw, tags)
		if err != nil {
			return nil, recordPos{}, fmt.Errorf("record %d: %w", last.id, err)
		}
		if slices.ContainsFunc(stored, func(t string) bool { return t != want }) {
			stale = append(stale, last.id)
		}
	}
	return stale, last, rows.Err()
}

// rewriteFilterTokens recomputes tokens under a row lock, so a concurrent metadata edit cannot be overwritten
// with older values, and a concurrent embedding cannot be published with the tokens it replaces. The short lock_timeout makes the indexer, never an ingesting writer, give way.
func rewriteFilterTokens(ctx context.Context, conn *pgxpool.Conn, col *db.Collection, ids []int64) error {
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL lock_timeout = '500ms'`); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, fmt.Sprintf(`SELECT id, fields, tags FROM %s WHERE id = ANY($1) ORDER BY id FOR NO KEY UPDATE`, col.RecordsTable()), ids)
		if err != nil {
			return err
		}
		found := make([]int64, 0, len(ids))
		tokens := make([]string, 0, len(ids))
		for rows.Next() {
			var id int64
			var fieldsRaw []byte
			var tags []string
			if err := rows.Scan(&id, &fieldsRaw, &tags); err != nil {
				rows.Close()
				return err
			}
			want, err := storedRecordTokens(fieldsRaw, tags)
			if err != nil {
				rows.Close()
				return fmt.Errorf("record %d: %w", id, err)
			}
			found = append(found, id)
			tokens = append(tokens, want)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, fmt.Sprintf(`
			UPDATE %s p SET filter_tokens = v.tokens
			FROM unnest($1::bigint[], $2::text[]) AS v(record_id, tokens)
			WHERE p.record_id = v.record_id AND p.filter_tokens <> v.tokens`, col.PassagesTable()), found, tokens)
		return err
	})
}

func storedRecordTokens(fieldsRaw []byte, tags []string) (string, error) {
	fields := map[string]string{}
	if err := json.Unmarshal(fieldsRaw, &fields); err != nil {
		return "", fmt.Errorf("decode fields: %w", err)
	}
	return filter.RecordTokens(fields, tags), nil
}

// buildFilterIndex creates the index without blocking writers. An interrupted concurrent build leaves an
// invalid index behind, which is dropped and built again.
func buildFilterIndex(ctx context.Context, conn *pgxpool.Conn, col *db.Collection) error {
	if err := dropInvalidIndex(ctx, conn, col.PassagesFilterBM25Idx()); err != nil {
		return err
	}
	for _, stmt := range db.FilterIndexDDL(col.ID, col.TextConfig, true) {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

func dropInvalidIndex(ctx context.Context, conn *pgxpool.Conn, name string) error {
	var invalid bool
	if err := conn.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM pg_index WHERE indexrelid = to_regclass($1) AND NOT indisvalid)`, "public."+name,
	).Scan(&invalid); err != nil || !invalid {
		return err
	}
	_, err := conn.Exec(ctx, `DROP INDEX CONCURRENTLY public.`+name)
	return err
}

func dropLegacyPassageIndex(ctx context.Context, conn *pgxpool.Conn, col *db.Collection, logger *slog.Logger) error {
	var due bool
	if err := conn.QueryRow(ctx, `
		SELECT filter_index_ready_at < now() - make_interval(secs => $2) AND to_regclass($3) IS NOT NULL
		FROM collections WHERE id = $1`, col.ID, legacyIndexGrace.Seconds(), "public."+col.PassagesBM25Idx(),
	).Scan(&due); err != nil || !due {
		return err
	}
	if _, err := conn.Exec(ctx, `DROP INDEX CONCURRENTLY IF EXISTS public.`+col.PassagesBM25Idx()); err != nil {
		return err
	}
	logger.InfoContext(ctx, "dropped superseded passage index", "collection", col.Name, "index", col.PassagesBM25Idx())
	return nil
}
