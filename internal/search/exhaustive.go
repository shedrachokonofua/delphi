package search

import (
	"context"
	"fmt"
	"sort"

	pgvector "github.com/pgvector/pgvector-go"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/ingest"
)

// ExhaustiveScore pairs a record external_id with its exhaustive hybrid relevance score.
type ExhaustiveScore struct {
	ExternalID string
	Score      float64
}

// ScoreExhaustive scores all matching records in a collection (lifting the 250-result Search cap
// up to maxRecords, e.g. 25,000) strictly enforcing MandatoryFilter, combining full BM25 lexical
// scoring and binary+FP16 vector scoring via RRF.
func (e *Engine) ScoreExhaustive(
	ctx context.Context,
	col *db.Collection,
	mandatoryFilter *filter.Node,
	query string,
	profileName string,
	maxRecords int,
) ([]ExhaustiveScore, error) {
	if maxRecords <= 0 {
		maxRecords = 25000
	}
	if maxRecords > 50000 {
		maxRecords = 50000
	}
	_, prof, err := col.ResolveProfile(profileName)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrBadRequest, err)
	}

	ops := ParseLexicalOperators(query)
	lexQ := ExpandIdentifierQuery(ops.CleanQuery)
	if lexQ == "" {
		lexQ = query
	}

	scores := map[string]float64{}
	rrfK := float64(prof.RRFK)
	if rrfK <= 0 {
		rrfK = 60
	}

	// 1. Exhaustive Lexical Leg (BM25 over passages/records, up to maxRecords)
	if prof.Mode != "semantic" && lexQ != "" {
		tx, err := e.Store.Pool.Begin(ctx)
		if err != nil {
			return nil, err
		}
		_, _ = tx.Exec(ctx, `SET LOCAL plan_cache_mode = force_custom_plan`)
		compiled, cerr := filter.CompileScoped(col, mandatoryFilter, nil, nil, "", nil, "r", "r", 2)
		if cerr != nil {
			_ = tx.Rollback(ctx)
			return nil, cerr
		}
		args := append([]any{lexQ}, compiled.Args...)
		var q string
		if col.HasPassages() {
			q = fmt.Sprintf(`
				SELECT r.external_id, MIN(p.chunk_text <@> to_bm25query($1, '%s')) AS best_neg_bm25
				FROM %s p
				JOIN %s r ON r.id = p.record_id
				WHERE NOT r.deleted AND (%s)
				GROUP BY r.external_id
				HAVING MIN(p.chunk_text <@> to_bm25query($1, '%s')) < 0
				ORDER BY best_neg_bm25 ASC
				LIMIT %d`,
				col.PassagesBM25Idx(), col.PassagesTable(), col.RecordsTable(), compiled.SQL, col.PassagesBM25Idx(), maxRecords,
			)
		} else {
			q = fmt.Sprintf(`
				SELECT r.external_id, (r.body <@> to_bm25query($1, '%s')) AS best_neg_bm25
				FROM %s r
				WHERE NOT r.deleted AND r.body IS NOT NULL AND (%s)
				  AND (r.body <@> to_bm25query($1, '%s')) < 0
				ORDER BY best_neg_bm25 ASC
				LIMIT %d`,
				col.RecordsBM25Idx(), col.RecordsTable(), compiled.SQL, col.RecordsBM25Idx(), maxRecords,
			)
		}
		rows, qerr := tx.Query(ctx, q, args...)
		if qerr == nil {
			rank := 0
			for rows.Next() {
				var extID string
				var neg float64
				if rows.Scan(&extID, &neg) == nil && neg < 0 {
					rank++
					scores[extID] += 1.0 / (rrfK + float64(rank))
				}
			}
			rows.Close()
		}
		_ = tx.Rollback(ctx)
	}

	// 2. Exhaustive Semantic Vector Leg (binary candidate scan + FP16 exact cosine, up to maxRecords)
	if prof.Mode != "lexical" && e.Scheduler != nil && col.HasVectors() && col.ActiveGeneration > 0 {
		litellmModel := e.Store.GetGenerationLiteLLMModel(ctx, col.ActiveGeneration)
		qv, embErr := e.Scheduler.EmbedInteractive(ctx, litellmModel, prof.QueryInstruct, query)
		if embErr == nil && len(qv) > 0 {
			compiled, cerr := filter.CompileScoped(col, mandatoryFilter, nil, nil, "", nil, "b", "r", 4)
			if cerr == nil {
				bitsStr := ingest.BinaryQuantize(qv)
				hv := pgvector.NewHalfVector(qv)
				vecDim := len(qv)
				fromBits := fmt.Sprintf("FROM %s b", col.BitsTable())
				if compiled.NeedsRecordsJoin {
					fromBits = fmt.Sprintf("FROM %s b JOIN %s r ON r.id = b.record_id", col.BitsTable(), col.RecordsTable())
				}
				sqlStr := fmt.Sprintf(`
					WITH cand AS MATERIALIZED (
						SELECT b.passage_id, b.record_id
						%s
						WHERE (%s)
						ORDER BY b.bits <~> $1::bit(%d)
						LIMIT $3
					),
					rescored AS (
						SELECT c.record_id, MAX(1.0 - (v.embedding <=> $2)) AS cosine
						FROM cand c
						JOIN %s v ON v.generation_id = %d AND v.passage_id = c.passage_id
						GROUP BY c.record_id
					)
					SELECT r.external_id, rs.cosine
					FROM rescored rs
					JOIN %s r ON r.id = rs.record_id
					WHERE NOT r.deleted AND rs.cosine > 0
					ORDER BY rs.cosine DESC
					LIMIT %d`,
					fromBits, compiled.SQL, vecDim,
					col.VectorsTable(), col.ActiveGeneration,
					col.RecordsTable(), maxRecords,
				)
				args := append([]any{bitsStr, hv, maxRecords}, compiled.Args...)
				rows, qerr := e.Store.Pool.Query(ctx, sqlStr, args...)
				if qerr == nil {
					rank := 0
					for rows.Next() {
						var extID string
						var cos float64
						if rows.Scan(&extID, &cos) == nil {
							rank++
							scores[extID] += 1.0 / (rrfK + float64(rank))
						}
					}
					rows.Close()
				}
			}
		}
	}

	out := make([]ExhaustiveScore, 0, len(scores))
	for ext, sc := range scores {
		out = append(out, ExhaustiveScore{ExternalID: ext, Score: sc})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].ExternalID < out[j].ExternalID
	})
	return out, nil
}
