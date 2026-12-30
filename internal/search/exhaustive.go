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
	// Pool connections pin plan_cache_mode = force_custom_plan via RuntimeParams (no per-query tx needed).
	if prof.Mode != "semantic" && lexQ != "" {
		compiled, cerr := filter.CompileScoped(col, mandatoryFilter, nil, nil, "", nil, "r", "r", 2)
		if cerr != nil {
			return nil, cerr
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
				text, idx, col.PassagesTable(), col.RecordsTable(), compiled.SQL, text, idx, maxRecords,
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
		rows, qerr := e.Store.Pool.Query(ctx, q, args...)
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
	}

	// 2. Exhaustive Semantic Vector Leg (binary candidate scan + FP16 exact cosine, up to maxRecords)
	if prof.Mode != "lexical" && e.Scheduler != nil && col.HasManagedVectors() && col.ActiveGeneration > 0 {
		litellmModel := e.Store.GetGenerationLiteLLMModel(ctx, col.ActiveGeneration)
		qv, embErr := e.Scheduler.EmbedInteractive(ctx, litellmModel, prof.QueryInstruct, query)
		if embErr == nil && len(qv) > 0 {
			found, ferr := nearest.Find(ctx, e.Store, col, qv, ingest.BinaryQuantize(qv), maxRecords, nearest.Filter{Mandatory: mandatoryFilter})
			if ferr == nil {
				rank := 0
				seen := map[string]bool{} // a record ranks by its closest passage
				for _, p := range found {
					if p.Cosine <= 0 || seen[p.ExternalID] {
						continue
					}
					seen[p.ExternalID] = true
					rank++
					scores[p.ExternalID] += 1.0 / (rrfK + float64(rank))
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
