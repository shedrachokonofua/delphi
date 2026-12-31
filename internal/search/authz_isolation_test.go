package search

import (
	"context"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/judge"
)

type captureScopeJudge struct {
	name          string
	egress        bool
	capturedScope string
}

func (j *captureScopeJudge) Name() string          { return j.name }
func (j *captureScopeJudge) RequiresEgress() bool  { return j.egress }
func (j *captureScopeJudge) Prewarm(context.Context) {}
func (j *captureScopeJudge) Score(_ context.Context, req judge.ScoreRequest) (*judge.ScoreResponse, error) {
	j.capturedScope = req.CacheScope
	scores := make(map[string]judge.ScoreItem, len(req.Candidates))
	for _, c := range req.Candidates {
		scores[c.Key] = judge.ScoreItem{Key: c.Key, RawScore: 0.5, DecisionType: "score"}
	}
	return &judge.ScoreResponse{
		Provider:         j.name,
		ModelRev:         "test-v1",
		CalibrationState: "none",
		JudgedCount:      len(scores),
		BudgetedCount:    len(req.Candidates),
		Scores:           scores,
	}, nil
}

func TestCompileHopScope(t *testing.T) {
	col := &db.Collection{
		ID:          1,
		Name:        "notes",
		FieldSchema: map[string]db.FieldDef{"owner": {Type: "keyword", Filterable: true, Slot: "slot_k1"}},
	}
	sqlNil, argsNil, err := compileHopScope(col, nil, "sr", 3)
	if err != nil {
		t.Fatalf("nil scope failed: %v", err)
	}
	if sqlNil != "TRUE" || len(argsNil) != 0 {
		t.Fatalf("expected TRUE/empty args for nil scope, got %q %v", sqlNil, argsNil)
	}

	owner := "alice"
	node := &filter.Node{Field: "owner", Op: "eq", StringValue: &owner}
	sqlScoped, argsScoped, err := compileHopScope(col, node, "sr", 3)
	if err != nil {
		t.Fatalf("scoped compile failed: %v", err)
	}
	if sqlScoped == "TRUE" || sqlScoped == "" || len(argsScoped) != 1 || argsScoped[0] != "alice" {
		t.Fatalf("unexpected scoped output: sql=%q args=%v", sqlScoped, argsScoped)
	}
}

func TestFederatedCacheScopeIsolation(t *testing.T) {
	// Verify deterministic sorted scope hash differs whenever any target ScopeHash differs.
	mk := func(a, b string) string {
		return HashCacheKey(ScopedCacheKey("federated", "alpha="+a, "beta="+b))
	}
	if mk("s1", "s2") == mk("s1", "s3") {
		t.Fatal("federated cache scope collided across differing target ScopeHash values")
	}
	if mk("s1", "unscoped") == mk("s1", "s1") {
		t.Fatal("federated cache scope collided between scoped and unscoped targets")
	}
}
