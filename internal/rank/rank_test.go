package rank

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/judge"
)

type fakeRankJudge struct {
	name      string
	egress    bool
	gotReq    judge.ScoreRequest
	failErr   error
	omitKey   string
	scoreMap  map[string]float64
	probMap   map[string]float64
	calibrated bool
}

func (f *fakeRankJudge) Name() string          { return f.name }
func (f *fakeRankJudge) RequiresEgress() bool  { return f.egress }
func (f *fakeRankJudge) Prewarm(context.Context) {}
func (f *fakeRankJudge) Score(_ context.Context, req judge.ScoreRequest) (*judge.ScoreResponse, error) {
	f.gotReq = req
	if f.failErr != nil {
		return nil, f.failErr
	}
	scores := make(map[string]judge.ScoreItem, len(req.Candidates))
	for _, c := range req.Candidates {
		if c.Key == f.omitKey {
			continue
		}
		sc := f.scoreMap[c.Key]
		var prob *float64
		if f.probMap != nil {
			if p, ok := f.probMap[c.Key]; ok {
				pv := p
				prob = &pv
			}
		}
		scores[c.Key] = judge.ScoreItem{Key: c.Key, RawScore: sc, Prob: prob, DecisionType: "score"}
	}
	cal := "none"
	if f.calibrated {
		cal = "calibrated"
	}
	return &judge.ScoreResponse{
		Provider:         f.name,
		ModelRev:         "fake-v1",
		CalibrationState: cal,
		JudgedCount:      len(scores),
		BudgetedCount:    len(req.Candidates),
		Scores:           scores,
	}, nil
}

func TestRankTransientNoCacheDealbreakersAndEgress(t *testing.T) {
	local := &fakeRankJudge{
		name:       "local_rerank",
		egress:     false,
		scoreMap:   map[string]float64{"boot-a": 0.91, "boot-b": 0.42},
		probMap:    map[string]float64{"boot-a": 0.91, "boot-b": 0.42},
		calibrated: true,
	}
	cloud := &fakeRankJudge{
		name:   "gemini_decision",
		egress: true,
		scoreMap: map[string]float64{"boot-a": 0.95},
	}
	eng := NewEngine(nil, local, cloud)

	// 1. Default egress_policy=local_only must reject cloud provider cleanly.
	if _, err := eng.Rank(context.Background(), Request{
		Provider:   "gemini_decision",
		Candidates: []Candidate{{ID: "boot-a", Text: "leather boot"}},
	}); !errors.Is(err, ErrEgressForbidden) {
		t.Fatalf("expected ErrEgressForbidden for local_only + cloud provider, got %v", err)
	}
	// 2. allow_external without CallerCanEgress must still fail closed.
	if _, err := eng.Rank(context.Background(), Request{
		Provider:        "gemini_decision",
		EgressPolicy:    EgressAllowExtern,
		CallerCanEgress: false,
		Candidates:      []Candidate{{ID: "boot-a", Text: "leather boot"}},
	}); !errors.Is(err, ErrEgressForbidden) {
		t.Fatalf("expected ErrEgressForbidden when caller lacks egress right, got %v", err)
	}

	// 3. Dealbreaker eliminates over-budget boot; judge receives NoCache=true and never persists.
	res, err := eng.Rank(context.Background(), Request{
		Query:    "winter chelsea boots",
		Provider: "local_rerank",
		Preferences: &Preferences{
			Summary:          "matte black leather, lug sole",
			NegativeExamples: []string{"glossy patent leather"},
		},
		Rubric: &Rubric{
			Criteria:     []Criterion{{Name: "weatherproof", Weight: 2}, {Name: "silhouette", Weight: 1}},
			Dealbreakers: []Dealbreaker{{Field: "price", Op: "gt", Value: "600"}},
		},
		Candidates: []Candidate{
			{ID: "boot-a", Title: "Matte Chelsea", Text: "Waterproof suede", Attributes: map[string]string{"price": "420", "weatherproof": "yes"}},
			{ID: "boot-b", Title: "Patent Boot", Text: "Glossy finish", Attributes: map[string]string{"price": "390", "weatherproof": "no"}},
			{ID: "boot-c", Title: "Over Budget", Text: "Expensive boot", Attributes: map[string]string{"price": "950"}},
		},
	})
	if err != nil {
		t.Fatalf("rank failed: %v", err)
	}
	if !local.gotReq.NoCache {
		t.Fatal("transient ranking MUST set NoCache=true on judge requests")
	}
	if res.Persisted || res.EgressUsed || res.Outcome != OutcomeOK {
		t.Fatalf("unexpected result metadata: %+v", res)
	}
	if res.Coverage.Eligible != 3 || res.Coverage.Processed != 2 || res.Coverage.Excluded != 1 {
		t.Fatalf("unexpected coverage: %+v", res.Coverage)
	}
	if res.Items[0].ID != "boot-a" || res.Items[0].Rank != 1 || res.Items[0].Uncertainty >= res.Items[1].Uncertainty {
		t.Fatalf("unexpected ranking order/uncertainty: %+v", res.Items)
	}
	if len(res.Items[0].CriterionScores) != 0 || !strings.Contains(res.Items[0].Explanation, "weatherproof=yes") {
		t.Fatalf("expected no fabricated criterion scores and grounded explanation, got %+v", res.Items[0])
	}
	if _, err := eng.Rank(context.Background(), Request{
		Provider:   "local_rerank",
		Candidates: []Candidate{{ID: "boot-a", Text: "leather boot"}},
		Rubric:     &Rubric{Criteria: []Criterion{{Name: "waterproof", Required: true}}},
	}); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for unsupported Required criterion, got %v", err)
	}
	if res.Items[2].ID != "boot-c" || res.Items[2].Rank != 0 || len(res.Items[2].DealbreakersHit) != 1 {
		t.Fatalf("expected eliminated dealbreaker item last with rank=0, got %+v", res.Items[2])
	}
}

func TestRankGracefulAbstention(t *testing.T) {
	// Timeout -> degraded, abstained items, no fabricated scores.
	timeoutJudge := &fakeRankJudge{name: "local_rerank", failErr: context.DeadlineExceeded}
	eng := NewEngine(nil, timeoutJudge)
	res, err := eng.Rank(context.Background(), Request{
		Candidates: []Candidate{{ID: "h1", Text: "hotel 1"}},
	})
	if err != nil {
		t.Fatalf("expected graceful degradation, got error: %v", err)
	}
	if res.Outcome != OutcomeDegraded || res.AbstainReason != "provider_timeout" || !res.Items[0].Abstained {
		t.Fatalf("unexpected degraded result: %+v", res)
	}

	// Ambiguous top margin -> abstain.
	closeJudge := &fakeRankJudge{name: "local_rerank", scoreMap: map[string]float64{"h1": 0.62, "h2": 0.61}}
	eng2 := NewEngine(nil, closeJudge)
	margin := 0.10
	res2, err := eng2.Rank(context.Background(), Request{
		MinMargin:  &margin,
		Candidates: []Candidate{{ID: "h1", Text: "a"}, {ID: "h2", Text: "b"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res2.Outcome != OutcomeAbstain || !strings.Contains(res2.AbstainReason, "margin_below_threshold") {
		t.Fatalf("expected margin abstention, got %+v", res2)
	}

	// Low confidence -> abstain.
	below := 0.75
	res3, err := eng2.Rank(context.Background(), Request{
		AbstainBelow: &below,
		Candidates:   []Candidate{{ID: "h1", Text: "a"}, {ID: "h2", Text: "b"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if res3.Outcome != OutcomeAbstain || !strings.Contains(res3.AbstainReason, "top_score_below_threshold") {
		t.Fatalf("expected threshold abstention, got %+v", res3)
	}
}
