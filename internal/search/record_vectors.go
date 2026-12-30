package search

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/nearest"
)

// Resolve before starting lexical work, routing, or any provider request.
// One raw vector without text requests semantic retrieval. Adding text
// requests hybrid fusion over the same record identities.
func (req Request) resolveRetrieval(col *db.Collection, mode, target string) (string, string, error) {
	if col == nil || col.Vector == nil {
		if req.VectorQuery != nil {
			return "", "", fmt.Errorf("%w: vector_query requires a provided vector collection", ErrBadRequest)
		}
		return resolveEffectiveModeTarget(col, mode, target, req.SimilarTo != nil)
	}
	invalid := func(reason string) (string, string, error) {
		return "", "", fmt.Errorf("%w: %s", ErrBadRequest, reason)
	}
	if len(req.QueryMedia) > 0 {
		return invalid("provided vectors cannot embed query media")
	}
	if req.VectorQuery == nil && req.SimilarTo == nil {
		if req.Mode == "semantic" || req.Mode == "hybrid" {
			return invalid("provided vector retrieval requires vector_query or similar_to")
		}
		if req.Target == "" {
			target = "records"
		}
		return "lexical", target, nil
	}
	if req.VectorQuery != nil {
		if req.SimilarTo != nil {
			return invalid("vector_query and similar_to are mutually exclusive")
		}
		if err := col.Vector.ValidateValues(req.VectorQuery); err != nil {
			return invalid(err.Error())
		}
	}
	if req.Target == "passages" || len(req.Modalities) > 0 || len(req.Sort) > 0 || req.Cursor != nil || req.MMRDiversity > 0 || (req.Route != nil && *req.Route) {
		return invalid("record vectors require relevance order over records without modality, cursor, passage diversity or routing")
	}
	hasText := req.Query != nil && strings.TrimSpace(*req.Query) != ""
	for _, s := range req.Queries {
		hasText = hasText || strings.TrimSpace(s) != ""
	}
	if hasText && req.SimilarTo != nil {
		return invalid("use vector_query to combine a supplied vector with text")
	}
	mode = "semantic"
	if hasText {
		mode = "hybrid"
	}
	if req.Mode != "" && req.Mode != mode {
		return invalid("requested mode is incompatible with the supplied vector and text")
	}
	return mode, "records", nil
}

func (e *Engine) runRecordVectorLeg(ctx context.Context, col *db.Collection, req Request, where *filter.Node, allowed []int64, limit int, cands map[string]*candItem) ([]string, error) {
	f := nearest.Filter{Mandatory: req.MandatoryFilter, Where: where, Refinements: req.Refinements, AsOf: req.AsOf, RecordIDs: allowed}
	values := req.VectorQuery
	if sim := req.SimilarTo; sim != nil {
		seed, err := nearest.Seed(ctx, e.Store, col, sim.RecordExternalID, f)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, fmt.Errorf("%w: no accessible reference vector", ErrBadRequest)
		}
		if err != nil {
			return nil, err
		}
		values = seed
		if sim.ExcludeSelf {
			f.ExcludeExternalID = sim.RecordExternalID
		}
	}
	results, err := nearest.Records(ctx, e.Store, col, values, limit, f)
	if err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(results))
	for i, r := range results {
		key := fmt.Sprintf("r:%d", r.ID)
		c := cands[key]
		if c == nil {
			c = &candItem{key: key, recordID: r.ID, externalID: r.ExternalID, version: r.Version, groupVal: r.GroupKey, occurredAt: r.OccurredAt}
			cands[key] = c
		}
		c.hasVec = true
		c.vecRank = i + 1
		c.recordScore = &r.Score
		keys = append(keys, key)
	}
	return keys, nil
}
