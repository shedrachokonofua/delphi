package search

import (
	"errors"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/db"
)

func TestRecordRetrievalResolution(t *testing.T) {
	col := &db.Collection{Vector: &db.RecordVectorConfig{Source: "provided", Dimensions: 3, Metric: "inner_product"}}
	query, blank := "blueprint", "  "
	q := []float32{1, -1, 0}
	for _, c := range []struct {
		request Request
		mode    string
	}{
		{Request{Query: &query}, "lexical"},
		{Request{Queries: []string{"", query}, VectorQuery: q}, "hybrid"},
		{Request{Query: &blank, VectorQuery: q}, "semantic"},
		{Request{SimilarTo: &SimilarToSpec{RecordExternalID: "spec"}}, "semantic"},
	} {
		mode, target, err := c.request.resolveRetrieval(col, "hybrid", "passages")
		if err != nil || mode != c.mode || target != "records" {
			t.Fatalf("got %q, %q, %v", mode, target, err)
		}
	}
	for _, r := range []Request{
		{VectorQuery: q, Mode: "lexical"}, {VectorQuery: q, Mode: "hybrid"}, {VectorQuery: q, Target: "passages"},
		{VectorQuery: q, SimilarTo: &SimilarToSpec{}}, {VectorQuery: q, Modalities: []string{"text"}},
		{VectorQuery: q, Sort: []SortSpec{{}}}, {VectorQuery: q, Cursor: &query}, {VectorQuery: q, MMRDiversity: 0.75},
		{VectorQuery: []float32{}}, {VectorQuery: q[:2]}, {QueryMedia: []QueryMediaInput{{}}},
		{Query: &query, Mode: "semantic"}, {Query: &query, SimilarTo: &SimilarToSpec{}},
	} {
		if _, _, err := r.resolveRetrieval(col, "hybrid", "passages"); !errors.Is(err, ErrBadRequest) {
			t.Fatalf("expected request error, got %v", err)
		}
	}
	if _, _, err := (Request{VectorQuery: q}).resolveRetrieval(&db.Collection{}, "hybrid", "passages"); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("a supplied query on a managed collection must fail, got %v", err)
	}
}
