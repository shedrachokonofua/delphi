package search

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/fuzzy"
)

// FieldFilter specifies one mandatory field-scoped fuzzy/exact/prefix/substring predicate.
type FieldFilter struct {
	Field         string
	Op            string // fuzzy | exact | prefix | substring
	Value         string
	Threshold     float64
	MatchMode     string // auto | exact | prefix | substring | trigram
	CaseFold      *bool
	StripAccents  *bool
	MaxCandidates int
}

// FieldMatch explains why a record satisfied a field-scoped fuzzy filter (matched value, similarity, canonical ID).
type FieldMatch struct {
	Field        string
	MatchedValue string
	CanonicalID  string
	Similarity   float64
	MatchType    string
}

// FuzzyExecution summarizes candidate counts, entity resolutions, fallback behavior, and latency.
type FuzzyExecution struct {
	TimingMs         int
	CandidateCount   int
	ResolvedEntities int
	FallbackUsed     string
}

func (e *Engine) fuzzyEngine() *fuzzy.Engine {
	if e.Fuzzy != nil {
		return e.Fuzzy
	}
	return fuzzy.NewEngine(e.Store, e.Metrics)
}

func (e *Engine) resolveMandatoryFieldFilters(
	ctx context.Context,
	col *db.Collection,
	filters []FieldFilter,
	mandatoryFilter *filter.Node,
) ([]int64, map[int64][]FieldMatch, *FuzzyExecution, error) {
	if len(filters) == 0 {
		return nil, nil, nil, nil
	}
	fe := e.fuzzyEngine()
	var (
		allowedSet   map[int64]bool
		matchesByRec = map[int64][]FieldMatch{}
		entitySet    = map[string]bool{}
		totalTiming  int
		totalCands   int
		fallback     string
	)

	for idx, f := range filters {
		mode := strings.ToLower(strings.TrimSpace(f.MatchMode))
		if mode == "" {
			switch strings.ToLower(strings.TrimSpace(f.Op)) {
			case "exact", "prefix", "substring", "trigram":
				mode = strings.ToLower(strings.TrimSpace(f.Op))
			case "", "fuzzy":
				mode = "auto"
			default:
				return nil, nil, nil, fmt.Errorf("%w: unsupported field filter op %q", ErrBadRequest, f.Op)
			}
		}
		res, err := fe.ResolveFilter(ctx, col, fuzzy.FilterSpec{
			Field:         f.Field,
			Value:         f.Value,
			MatchMode:     mode,
			Threshold:     f.Threshold,
			CaseFold:      f.CaseFold,
			StripAccents:  f.StripAccents,
			MaxCandidates: f.MaxCandidates,
			MetricOp:      "filter",
		}, mandatoryFilter)
		if err != nil {
			if errors.Is(err, fuzzy.ErrBadRequest) {
				return nil, nil, nil, fmt.Errorf("%w: %v", ErrBadRequest, err)
			}
			return nil, nil, nil, err
		}

		totalTiming += res.TimingMs
		totalCands += res.CandidateCount
		if fallback == "" && res.FallbackUsed != "" {
			fallback = res.FallbackUsed
		}
		for _, cid := range res.ResolvedCanonicalIDs {
			entitySet[cid] = true
		}

		curSet := make(map[int64]bool, len(res.RecordIDs))
		for _, rid := range res.RecordIDs {
			curSet[rid] = true
		}
		if idx == 0 {
			allowedSet = curSet
		} else {
			for rid := range allowedSet {
				if !curSet[rid] {
					delete(allowedSet, rid)
				}
			}
		}
		for rid, m := range res.MatchByRecord {
			if allowedSet[rid] {
				matchesByRec[rid] = append(matchesByRec[rid], FieldMatch{
					Field:        m.Field,
					MatchedValue: m.MatchedValue,
					CanonicalID:  m.CanonicalID,
					Similarity:   m.Similarity,
					MatchType:    m.MatchType,
				})
			}
		}
		if len(allowedSet) == 0 {
			// Early exit: mandatory filter intersection is empty -> guaranteed 0 results!
			return []int64{}, map[int64][]FieldMatch{}, &FuzzyExecution{
				TimingMs:         totalTiming,
				CandidateCount:   totalCands,
				ResolvedEntities: len(entitySet),
				FallbackUsed:     fallback,
			}, nil
		}
	}

	// Prune matchesByRec strictly to surviving intersected record IDs
	allowedIDs := make([]int64, 0, len(allowedSet))
	for rid := range allowedSet {
		allowedIDs = append(allowedIDs, rid)
	}
	sort.Slice(allowedIDs, func(i, j int) bool { return allowedIDs[i] < allowedIDs[j] })
	for rid := range matchesByRec {
		if !allowedSet[rid] {
			delete(matchesByRec, rid)
		}
	}

	return allowedIDs, matchesByRec, &FuzzyExecution{
		TimingMs:         totalTiming,
		CandidateCount:   totalCands,
		ResolvedEntities: len(entitySet),
		FallbackUsed:     fallback,
	}, nil
}

// searchFuzzyOnlyRecords serves mandatory field-scoped fuzzy filter queries with no full-text query,
// ordered by best field-match similarity descending (strictly enforcing MandatoryFilter + user filter).
func (e *Engine) searchFuzzyOnlyRecords(
	ctx context.Context,
	col *db.Collection,
	req Request,
	rootFilter *filter.Node,
	allowedIDs []int64,
	matchesByRec map[int64][]FieldMatch,
	limit int,
	view string,
	execInfo Execution,
	tTotal time.Time,
) (*Response, error) {
	compiled, err := filter.CompileScoped(col, req.MandatoryFilter, rootFilter, req.Refinements, "", req.AsOf, "r", "r", 2)
	if err != nil {
		return nil, err
	}
	args := append([]any{allowedIDs}, compiled.Args...)
	rows, err := e.Store.Pool.Query(ctx, fmt.Sprintf(`
		SELECT r.id, r.external_id, r.version, r.title, COALESCE(r.body,''), r.fields
		FROM %s r
		WHERE NOT r.deleted AND r.id = ANY($1::bigint[]) AND (%s)`,
		col.RecordsTable(), compiled.SQL,
	), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type rowItem struct {
		id     int64
		extID  string
		ver    int64
		title  *string
		body   string
		fields map[string]string
		score  float64
		fm     []FieldMatch
	}
	var items []rowItem
	for rows.Next() {
		var id, ver int64
		var extID, body string
		var title *string
		var fieldsRaw []byte
		if err := rows.Scan(&id, &extID, &ver, &title, &body, &fieldsRaw); err != nil {
			return nil, err
		}
		flds := map[string]string{}
		_ = json.Unmarshal(fieldsRaw, &flds)
		fms := matchesByRec[id]
		best := 0.0
		for _, m := range fms {
			if m.Similarity > best {
				best = m.Similarity
			}
		}
		items = append(items, rowItem{
			id: id, extID: extID, ver: ver, title: title, body: body, fields: flds, score: best, fm: fms,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	sort.Slice(items, func(i, j int) bool {
		if items[i].score != items[j].score {
			return items[i].score > items[j].score
		}
		return items[i].id < items[j].id
	})

	totalEst := len(items)
	if len(items) > limit {
		items = items[:limit]
	}
	hits := make([]Hit, 0, len(items))
	for _, it := range items {
		h := Hit{
			Collection:       col.Name,
			RecordExternalID: it.extID,
			Version:          it.ver,
			Score:            it.score,
			Modality:         "text",
			Citation:         buildVersionedCitation(col.Name, it.extID, it.ver, nil),
			FieldMatches:     it.fm,
		}
		if view != "ids_only" {
			h.Title = it.title
			h.Fields = it.fields
			snip := makeSnippet(it.body, "", 240)
			h.Snippet = &snip
		}
		if view == "full" {
			b := it.body
			h.Text = &b
		}
		hits = append(hits, h)
	}
	if len(hits) == 0 {
		execInfo.Outcome = "no_hits"
	} else {
		execInfo.Outcome = "unjudged"
	}

	var facets map[string]FacetResult
	if len(req.Facets) > 0 {
		facets, err = e.computeFacets(ctx, col, req.Facets, req.MandatoryFilter, rootFilter, req.Refinements, req.AsOf, "lexical", allowedIDs, allowedIDs, false)
		if err != nil {
			return nil, err
		}
	}
	freshness, _ := e.Store.GetFreshness(ctx, col)
	execInfo.Freshness = freshness
	execInfo.TimingTotalMs = int(time.Since(tTotal).Milliseconds())

	return &Response{
		Hits:          hits,
		Facets:        facets,
		TotalEstimate: &totalEst,
		Execution:     execInfo,
	}, nil
}
