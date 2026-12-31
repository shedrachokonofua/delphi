package search

import (
	"context"
	"fmt"
	"sort"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/nearest"
)

// ExhaustiveScore pairs a record external_id with its exhaustive hybrid relevance score.
type ExhaustiveScore struct {
	ExternalID string
	Score      float64
}

// ScoreExhaustive scores matching records in a collection (up to maxRecords, default 25,000, max 50,000)
// strictly enforcing MandatoryFilter, combining BM25 lexical scoring and binary+FP16 vector scoring via RRF.
// It returns honest SemanticCoverage disclosing eligible, processed, excluded, unembedded, capped, and degraded legs.
func (e *Engine) ScoreExhaustive(
	ctx context.Context,
	col *db.Collection,
	mandatoryFilter *filter.Node,
	query string,
	profileName string,
	maxRecords int,
) ([]ExhaustiveScore, db.SemanticCoverage, error) {
	if maxRecords <= 0 {
		maxRecords = 25000
	}
	if maxRecords > 50000 {
		maxRecords = 50000
	}
	cov := db.SemanticCoverage{Limit: maxRecords}
	_, prof, err := col.ResolveProfile(profileName)
	if err != nil {
		return nil, cov, fmt.Errorf("%w: %v", ErrBadRequest, err)
	}

	// Measure total authorized eligible records once so capped/excluded counts are exact.
	eligCompiled, cerr := filter.CompilePredicateOnly(col, mandatoryFilter, "r", "r", 1)
	if cerr != nil {
		return nil, cov, cerr
	}
	if err := e.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT count(*) FROM %s r WHERE NOT r.deleted AND (%s)`,
		col.RecordsTable(), eligCompiled.SQL), eligCompiled.Args...,
	).Scan(&cov.Eligible); err != nil {
		return nil, cov, err
	}

	ops := ParseLexicalOperators(query)
	lexQ := ExpandIdentifierQuery(ops.CleanQuery)
	if lexQ == "" {
		lexQ = query
	}

	scores := map[string]float64{}
	evaluated := map[string]struct{}{}
	rrfK := float64(prof.RRFK)
	if rrfK <= 0 {
		rrfK = 60
	}

	// 1. Exhaustive Lexical Leg (BM25 over passages/records, up to maxRecords)
	if prof.Mode != "semantic" && lexQ != "" {
		compiled, cerr := filter.CompileScoped(col, mandatoryFilter, nil, nil, "", nil, "r", "r", 2)
		if cerr != nil {
			return nil, cov, cerr
		}
		args := append([]any{lexQ}, compiled.Args...)
		var q string
		if col.HasPassages() {
			text, idx := col.PassageText("p")
			q = fmt.Sprintf(`
				SELECT r.external_id, MIN(%s <@> to_bm25query($1, '%s')) AS best_neg_bm25
				FROM %s p
				JOIN %s r ON r.id = p.record_id
				WHERE NOT r.deleted AND (%s)
				GROUP BY r.external_id
				HAVING MIN(%s <@> to_bm25query($1, '%s')) < 0
				ORDER BY best_neg_bm25 ASC
				LIMIT %d`,
				text, idx, col.PassagesTable(), col.RecordsTable(), compiled.SQL, text, idx, maxRecords+1,
			)
		} else {
			q = fmt.Sprintf(`
				SELECT r.external_id, (r.body <@> to_bm25query($1, '%s')) AS best_neg_bm25
				FROM %s r
				WHERE NOT r.deleted AND r.body IS NOT NULL AND (%s)
				  AND (r.body <@> to_bm25query($1, '%s')) < 0
				ORDER BY best_neg_bm25 ASC
				LIMIT %d`,
				col.RecordsBM25Idx(), col.RecordsTable(), compiled.SQL, col.RecordsBM25Idx(), maxRecords+1,
			)
		}
		rows, qerr := e.Store.Pool.Query(ctx, q, args...)
		if qerr != nil {
			cov.AddDegradedLeg("lexical_error")
		} else {
			rank := 0
			for rows.Next() {
				var extID string
				var neg float64
				if rows.Scan(&extID, &neg) == nil && neg < 0 {
					rank++
					if rank > maxRecords {
						cov.Capped = true
						break
					}
					evaluated[extID] = struct{}{}
					scores[extID] += 1.0 / (rrfK + float64(rank))
				}
			}
			if rows.Err() != nil {
				cov.AddDegradedLeg("lexical_error")
			}
			rows.Close()
		}
	}

	// 2. Exhaustive Semantic Vector Leg (binary candidate scan + FP16 exact cosine, up to maxRecords)
	if prof.Mode != "lexical" {
		if !col.HasManagedVectors() || col.ActiveGeneration == 0 {
			cov.AddDegradedLeg("vector_unavailable")
		} else if e.Scheduler == nil {
			cov.AddDegradedLeg("vector_embed_unavailable")
		} else {
			// Count eligible embedded records so unembedded is reported honestly.
			embCompiled, ecerr := filter.CompilePredicateOnly(col, mandatoryFilter, "r", "r", 2)
			if ecerr == nil {
				var embRecords int64
				embArgs := append([]any{col.ActiveGeneration}, embCompiled.Args...)
				if err := e.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
					SELECT count(DISTINCT b.record_id)
					FROM %s b
					JOIN %s r ON r.id = b.record_id
					WHERE b.generation_id = $1 AND NOT r.deleted AND (%s)`,
					col.BitsTable(), col.RecordsTable(), embCompiled.SQL), embArgs...,
				).Scan(&embRecords); err == nil {
					cov.Unembedded = max(0, cov.Eligible-embRecords)
				} else {
					cov.AddDegradedLeg("coverage_count_failed")
				}
			}

			litellmModel := e.Store.GetGenerationLiteLLMModel(ctx, col.ActiveGeneration)
			qv, embErr := e.Scheduler.EmbedInteractive(ctx, litellmModel, prof.QueryInstruct, query)
			if embErr != nil || len(qv) == 0 {
				cov.AddDegradedLeg("vector_embed_unavailable")
			} else {
				found, ferr := nearest.Find(ctx, e.Store, col, qv, ingest.BinaryQuantize(qv), maxRecords+1, nearest.Filter{Mandatory: mandatoryFilter})
				if ferr != nil {
					cov.AddDegradedLeg("vector_query_error")
				} else {
					if len(found) > maxRecords {
						cov.Capped = true
						found = found[:maxRecords]
					}
					rank := 0
					seen := map[string]bool{} // a record ranks by its closest passage
					for _, p := range found {
						if p.Cosine <= 0 || seen[p.ExternalID] {
							continue
						}
						seen[p.ExternalID] = true
						evaluated[p.ExternalID] = struct{}{}
						rank++
						scores[p.ExternalID] += 1.0 / (rrfK + float64(rank))
					}
				}
			}
		}
	}

	if cov.Capped || len(cov.DegradedLegs) > 0 {
		cov.Processed = min(cov.Eligible, int64(len(evaluated)))
		cov.Excluded = max(0, cov.Eligible-cov.Processed-cov.Unembedded)
	} else {
		cov.Processed = max(0, cov.Eligible-cov.Unembedded)
		cov.Excluded = 0
	}
	cov.Finalize()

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
	return out, cov, nil
}
