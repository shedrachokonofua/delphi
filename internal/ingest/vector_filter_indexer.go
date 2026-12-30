package ingest

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

const (
	// vectorFillBatch bounds one update of missing tokens, so it holds its row locks only briefly.
	vectorFillBatch = 2000
	// Filling in a generation rewrites every row. Vacuuming along the way lets later rows reuse the space of
	// earlier ones, so the table that every unfiltered search reads grows by a fraction instead of doubling.
	vectorFillVacuum = 50000
)

// The vector side of the filter indexer copies the tokens of verified passages beside their vectors. Two things can
// leave a vector behind: a writer that did not know the column leaves NULL, which an index over exactly those rows
// finds, and an edit by such a writer leaves the previous tokens, which re-checking each write once finds.

// indexVectorFilters brings every generation of a collection up to date. The collection's passages must have been
// verified in the same pass.
func indexVectorFilters(ctx context.Context, conn *pgxpool.Conn, col *db.Collection, logger *slog.Logger) error {
	if !col.HasManagedVectors() {
		return nil
	}
	rows, err := conn.Query(ctx, `
		SELECT id, filter_index_ready_at IS NOT NULL FROM embedding_generations
		WHERE collection_id = $1 AND status IN ('active', 'building', 'ready') ORDER BY id`, col.ID)
	if err != nil {
		return err
	}
	type generation struct {
		id    int64
		ready bool
	}
	gens, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (g generation, err error) {
		err = row.Scan(&g.id, &g.ready)
		return g, err
	})
	if err != nil {
		return err
	}
	for _, g := range gens {
		if err := indexEmbeddingHashes(ctx, conn, col, g.id, logger); err != nil {
			return err
		}
		started := time.Now()
		if !g.ready {
			// Passages are verified up to the collection's own position. Edits after it are checked again below.
			if _, err := conn.Exec(ctx, `
				UPDATE embedding_generations g SET filter_index_seq = c.filter_index_seq
				FROM collections c WHERE g.id = $1 AND c.id = g.collection_id AND g.filter_index_seq IS NULL`, g.id); err != nil {
				return err
			}
			// Most rows are filled in before the indexes exist, which is much cheaper than after.
			if _, err := fillVectorTokens(ctx, conn, col, g.id); err != nil {
				return err
			}
			for _, idx := range db.VectorFilterIndexes(g.id) {
				if err := dropInvalidIndex(ctx, conn, idx.Name); err != nil {
					return err
				}
				if _, err := conn.Exec(ctx, idx.CreateSQL(true)); err != nil {
					return err
				}
			}
		}
		filled, err := fillVectorTokens(ctx, conn, col, g.id)
		if err != nil {
			return err
		}
		fixed, err := verifyVectorTokens(ctx, conn, col, g.id)
		if err != nil {
			return err
		}
		if filled+fixed > 0 {
			logger.InfoContext(ctx, "vector filter tokens corrected", "collection", col.Name, "generation", g.id, "missing", filled, "stale", fixed)
		}
		if g.ready {
			continue
		}
		// The planner needs to know how common each token is.
		if _, err := conn.Exec(ctx, fmt.Sprintf(`ANALYZE passage_bits_g%d (filter_tokens)`, g.id)); err != nil {
			return err
		}
		if _, err := conn.Exec(ctx, `UPDATE embedding_generations SET filter_index_ready_at = now() WHERE id = $1`, g.id); err != nil {
			return err
		}
		logger.InfoContext(ctx, "filtered vector index ready", "collection", col.Name, "generation", g.id, "build", time.Since(started).Round(time.Millisecond))
	}
	return nil
}

// indexEmbeddingHashes gives a generation from an earlier release the index that lets workers reuse its embeddings.
func indexEmbeddingHashes(ctx context.Context, conn *pgxpool.Conn, col *db.Collection, genID int64, logger *slog.Logger) error {
	idx := db.EmbeddingHashIndex(genID)
	if err := dropInvalidIndex(ctx, conn, idx.Name); err != nil {
		return err
	}
	var exists bool
	if err := conn.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, "public."+idx.Name).Scan(&exists); err != nil || exists {
		return err
	}
	started := time.Now()
	if _, err := conn.Exec(ctx, idx.CreateSQL(true)); err != nil {
		return err
	}
	logger.InfoContext(ctx, "embedding reuse ready", "collection", col.Name, "generation", genID, "build", time.Since(started).Round(time.Millisecond))
	return nil
}

// fillVectorTokens gives every vector without tokens those of its passage.
func fillVectorTokens(ctx context.Context, conn *pgxpool.Conn, col *db.Collection, genID int64) (int, error) {
	filled, vacuumed := 0, 0
	for after := int64(0); ; {
		rows, err := conn.Query(ctx, fmt.Sprintf(`
			SELECT b.passage_id, p.filter_tokens
			FROM (SELECT passage_id FROM passage_bits_g%[1]d
			      WHERE generation_id = %[1]d AND filter_tokens IS NULL AND passage_id > $1 ORDER BY passage_id LIMIT %[2]d) b
			LEFT JOIN %[3]s p ON p.id = b.passage_id
			ORDER BY b.passage_id`, genID, vectorFillBatch, col.PassagesTable()), after)
		if err != nil {
			return filled, err
		}
		var up vectorTokenUpdate
		n := 0
		for rows.Next() {
			var tokens *string
			if err := rows.Scan(&after, &tokens); err != nil {
				rows.Close()
				return filled, err
			}
			n++
			if tokens != nil { // else the passage was just replaced, and the vector goes with it
				up.add(after, nil, filter.TokenIDs(*tokens))
			}
		}
		if err := rows.Err(); err != nil {
			return filled, err
		}
		if n == 0 {
			return filled, nil
		}
		if err := up.apply(ctx, conn, genID); err != nil {
			return filled, err
		}
		filled += len(up.passages)
		if filled-vacuumed >= vectorFillVacuum {
			vacuumed = filled
			if _, err := conn.Exec(ctx, fmt.Sprintf(`VACUUM passage_bits_g%d`, genID)); err != nil {
				return filled, err
			}
		}
	}
}

// verifyVectorTokens compares the vectors of every record written since the last pass with their passages, as far as
// those are verified themselves.
func verifyVectorTokens(ctx context.Context, conn *pgxpool.Conn, col *db.Collection, genID int64) (int, error) {
	var from, upTo int64
	if err := conn.QueryRow(ctx, `
		SELECT g.filter_index_seq, c.filter_index_seq
		FROM embedding_generations g JOIN collections c ON c.id = g.collection_id WHERE g.id = $1`, genID,
	).Scan(&from, &upTo); err != nil {
		return 0, err
	}
	fixed := 0
	for afterSeq, afterID := from, int64(1<<62); afterSeq < upTo; {
		rows, err := conn.Query(ctx, fmt.Sprintf(`
			SELECT r.write_seq, r.id, b.passage_id, p.filter_tokens, b.filter_tokens
			FROM (SELECT write_seq, id FROM %s
			      WHERE (write_seq, id) > ($1, $2) AND write_seq <= $3 ORDER BY write_seq, id LIMIT %d) r
			LEFT JOIN (passage_bits_g%d b JOIN %s p ON p.id = b.passage_id) ON b.record_id = r.id
			ORDER BY r.write_seq, r.id`, col.RecordsTable(), filterIndexBatch, genID, col.PassagesTable()), afterSeq, afterID, upTo)
		if err != nil {
			return fixed, err
		}
		var up vectorTokenUpdate
		n := 0
		for rows.Next() {
			var passageID *int64
			var tokens *string
			var stored []int32
			if err := rows.Scan(&afterSeq, &afterID, &passageID, &tokens, &stored); err != nil {
				rows.Close()
				return fixed, err
			}
			n++
			if passageID == nil {
				continue // nothing embedded
			}
			if want := filter.TokenIDs(*tokens); !slices.Equal(stored, want) {
				up.add(*passageID, stored, want)
			}
		}
		if err := rows.Err(); err != nil {
			return fixed, err
		}
		if n == 0 {
			break
		}
		if err := up.apply(ctx, conn, genID); err != nil {
			return fixed, err
		}
		fixed += len(up.passages)
	}
	if upTo <= from {
		return fixed, nil
	}
	_, err := conn.Exec(ctx, `UPDATE embedding_generations SET filter_index_seq = $2 WHERE id = $1`, genID, upTo)
	return fixed, err
}

// vectorTokenUpdate collects corrections. Arrays travel as text, because PostgreSQL cannot unnest an array of arrays.
type vectorTokenUpdate struct {
	passages []int64
	stored   []*string
	want     []string
}

func (u *vectorTokenUpdate) add(passageID int64, stored, want []int32) {
	var old *string
	if stored != nil {
		s := arrayLiteral(stored)
		old = &s
	}
	u.passages = append(u.passages, passageID)
	u.stored = append(u.stored, old)
	u.want = append(u.want, arrayLiteral(want))
}

// apply stores the corrections. A vector whose tokens changed since they were read is left alone: an edit came first
// and stored newer ones. Like the rest of the indexer it gives way to writers instead of blocking them.
func (u *vectorTokenUpdate) apply(ctx context.Context, conn *pgxpool.Conn, genID int64) error {
	if len(u.passages) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	batch.Queue(`SELECT set_config('lock_timeout', '500ms', true)`)
	batch.Queue(fmt.Sprintf(`
		UPDATE passage_bits_g%[1]d b SET filter_tokens = v.want::int4[]
		FROM unnest($1::bigint[], $2::text[], $3::text[]) AS v(passage_id, stored, want)
		WHERE b.generation_id = %[1]d AND b.passage_id = v.passage_id
		  AND b.filter_tokens IS NOT DISTINCT FROM v.stored::int4[]`, genID), u.passages, u.stored, u.want)
	return conn.SendBatch(ctx, batch).Close()
}

func arrayLiteral(ids []int32) string {
	parts := make([]string, len(ids))
	for i, id := range ids {
		parts[i] = strconv.Itoa(int(id))
	}
	return "{" + strings.Join(parts, ",") + "}"
}
