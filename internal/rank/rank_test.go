package rank

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/png"
	"strings"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/judge"
)

type fakeRankJudge struct {
	name       string
	egress     bool
	supportsIm bool
	gotReq     judge.ScoreRequest
	failErr    error
	omitKey    string
	scoreMap   map[string]float64
	probMap    map[string]float64
	calibrated bool
}

func (f *fakeRankJudge) Name() string          { return f.name }
func (f *fakeRankJudge) RequiresEgress() bool  { return f.egress }
func (f *fakeRankJudge) SupportsImages() bool  { return f.supportsIm }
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
			NegativeExamples: []Example{{Text: "glossy patent leather"}},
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

func makeTinyPNGBase64(t *testing.T, c color.RGBA) string {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 4, 4))
	for y := 0; y < 4; y++ {
		for x := 0; x < 4; x++ {
			img.SetRGBA(x, y, c)
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(buf.Bytes())
}

func TestRankTypedExamplesVisualHonestyAndLimits(t *testing.T) {
	pngA := makeTinyPNGBase64(t, color.RGBA{20, 20, 20, 255})
	pngB := makeTinyPNGBase64(t, color.RGBA{200, 20, 20, 255})

	// 1. Legacy plain string examples and typed object examples both decode cleanly; image_uri is rejected.
	var prefs Preferences
	if err := json.Unmarshal([]byte(`{
		"positive_examples": ["matte chelsea", {"text": "vibram lug", "attributes": {"sole": "lug"}}],
		"negative_examples": ["patent leather"]
	}`), &prefs); err != nil {
		t.Fatalf("decode mixed legacy/typed examples: %v", err)
	}
	if len(prefs.PositiveExamples) != 2 || prefs.PositiveExamples[0].Text != "matte chelsea" || prefs.PositiveExamples[1].Attributes["sole"] != "lug" {
		t.Fatalf("unexpected decoded positive examples: %+v", prefs.PositiveExamples)
	}
	var bad Example
	if err := json.Unmarshal([]byte(`{"text":"sneaker","image_uri":"https://evil.example/x.png"}`), &bad); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for example image_uri, got %v", err)
	}

	// 2. Non-visual judge never claims visual comparison even when candidate and example images are supplied.
	textOnly := &fakeRankJudge{name: "local_rerank", supportsIm: false, scoreMap: map[string]float64{"c1": 0.8}}
	resNoVis, err := NewEngine(nil, textOnly).Rank(context.Background(), Request{
		Preferences: &Preferences{
			PositiveExamples: []Example{{Text: "black boot", ImageBase64: pngA, ImageMime: "image/png"}},
		},
		Candidates: []Candidate{{ID: "c1", Text: "boot", ImageBase64: pngB, ImageMime: "image/png"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resNoVis.VisualEvidenceUsed || !strings.Contains(resNoVis.VisualNote, "does not support image") {
		t.Fatalf("expected honest non-visual note, got used=%v note=%q", resNoVis.VisualEvidenceUsed, resNoVis.VisualNote)
	}
	if textOnly.gotReq.QueryImageDataURI != "" {
		t.Fatal("non-visual judge must not receive QueryImageDataURI")
	}

	// 3. Visual judge receives first positive image as QueryImageDataURI; extra positive and negative images
	// are skipped honestly instead of consuming budget or overclaiming visual comparison.
	visJudge := &fakeRankJudge{name: "local_rerank", supportsIm: true, scoreMap: map[string]float64{"c1": 0.9}}
	resVis, err := NewEngine(nil, visJudge).Rank(context.Background(), Request{
		Preferences: &Preferences{
			PositiveExamples: []Example{
				{Text: "liked black", Attributes: map[string]string{"color": "black"}, ImageBase64: pngA, ImageMime: "image/png"},
				{Text: "second liked", ImageBase64: pngB, ImageMime: "image/png"},
			},
			NegativeExamples: []Example{
				{Text: "disliked glossy", ImageBase64: pngB, ImageMime: "image/png"},
			},
		},
		Candidates: []Candidate{{ID: "c1", Text: "chelsea", ImageBase64: pngA, ImageMime: "image/png"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !resVis.VisualEvidenceUsed || !strings.HasPrefix(visJudge.gotReq.QueryImageDataURI, "data:image/") {
		t.Fatalf("expected visual evidence used with QueryImageDataURI, got used=%v note=%q", resVis.VisualEvidenceUsed, resVis.VisualNote)
	}
	if !strings.Contains(resVis.VisualNote, "1 candidate image(s) and 1 reference example image(s)") || !strings.Contains(resVis.VisualNote, "2 negative or extra") {
		t.Fatalf("expected honest skipped-example visual note, got %q", resVis.VisualNote)
	}
	if !strings.Contains(visJudge.gotReq.Criteria, "color=black") || !strings.Contains(visJudge.gotReq.Criteria, "disliked glossy") {
		t.Fatalf("expected example attributes and text in criteria, got %q", visJudge.gotReq.Criteria)
	}
	foundSkipped := false
	for _, leg := range resVis.Coverage.DegradedLegs {
		if leg == "extra_example_image_skipped" {
			foundSkipped = true
		}
	}
	if !foundSkipped {
		t.Fatalf("expected extra_example_image_skipped degraded leg, got %v", resVis.Coverage.DegradedLegs)
	}

	// 4. Shared MaxImagesPerReq=16 budget covers positive example image (1) + 15 candidate images; 16th candidate hits budget.
	cands := make([]Candidate, 16)
	scores := map[string]float64{}
	for i := range cands {
		id := "c" + string(rune('a'+i))
		cands[i] = Candidate{ID: id, Text: "item " + id, ImageBase64: pngA, ImageMime: "image/png"}
		scores[id] = 0.5
	}
	budgetJudge := &fakeRankJudge{name: "local_rerank", supportsIm: true, scoreMap: scores}
	resBudget, err := NewEngine(nil, budgetJudge).Rank(context.Background(), Request{
		Preferences: &Preferences{PositiveExamples: []Example{{Text: "ref", ImageBase64: pngB, ImageMime: "image/png"}}},
		Candidates:  cands,
	})
	if err != nil {
		t.Fatal(err)
	}
	foundBudget := false
	for _, leg := range resBudget.Coverage.DegradedLegs {
		if leg == "image_budget_exceeded" {
			foundBudget = true
		}
	}
	if !foundBudget || !strings.Contains(resBudget.VisualNote, "15 candidate image(s) and 1 reference example image(s)") {
		t.Fatalf("expected shared 16-image budget cap (15 cand + 1 ex), got note=%q legs=%v", resBudget.VisualNote, resBudget.Coverage.DegradedLegs)
	}

	// 5. Negative example image alone without candidate images never claims visual comparison.
	negOnlyJudge := &fakeRankJudge{name: "local_rerank", supportsIm: true, scoreMap: map[string]float64{"c1": 0.6}}
	resNegImg, err := NewEngine(nil, negOnlyJudge).Rank(context.Background(), Request{
		Preferences: &Preferences{NegativeExamples: []Example{{Text: "bad", ImageBase64: pngB, ImageMime: "image/png"}}},
		Candidates:  []Candidate{{ID: "c1", Text: "boot"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resNegImg.VisualEvidenceUsed || negOnlyJudge.gotReq.QueryImageDataURI != "" || !strings.Contains(resNegImg.VisualNote, "not supported") {
		t.Fatalf("expected negative-only example image not to claim visual scoring, got used=%v note=%q", resNegImg.VisualEvidenceUsed, resNegImg.VisualNote)
	}

	// 6. Profile validation: missing collection, unauthenticated caller, and unavailable store.
	if _, err := NewEngine(nil, textOnly).Rank(context.Background(), Request{
		Profile:    &ProfileRef{Collection: ""},
		Candidates: []Candidate{{ID: "c1", Text: "a"}},
	}); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for empty profile.collection, got %v", err)
	}
	if _, err := NewEngine(nil, textOnly).Rank(context.Background(), Request{
		Profile:    &ProfileRef{Collection: "closet"},
		Candidates: []Candidate{{ID: "c1", Text: "a"}},
	}); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for unauthenticated profile request, got %v", err)
	}
	resUnavail, err := NewEngine(nil, textOnly).Rank(context.Background(), Request{
		Profile:    &ProfileRef{Collection: "closet"},
		Issuer:     "iss",
		Subject:    "sub",
		Candidates: []Candidate{{ID: "c1", Text: "a"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if resUnavail.ProfileCoverage == nil || resUnavail.ProfileCoverage.MissingReason != "profile_unavailable" || resUnavail.Outcome != OutcomeDegraded {
		t.Fatalf("expected degraded profile_unavailable, got %+v", resUnavail)
	}
}
