package judge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// decisionServer answers scoring requests. Each passage text is its own probability, so a test can see whether every
// candidate got the score of its own text.
type decisionServer struct {
	*httptest.Server
	mu       sync.Mutex
	requests [][]string // passage texts of every request
	fail     func(request int) int
	delay    time.Duration
}

func newDecisionServer(t *testing.T) *decisionServer {
	s := &decisionServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Input     string `json:"input"`
			Questions []struct {
				Name string `json:"name"`
				Type string `json:"type"`
			} `json:"questions"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		_, list, _ := strings.Cut(req.Input, "Candidate Passages:\n")
		var texts []string
		answers := make([]map[string]any, len(req.Questions))
		for i, q := range req.Questions {
			_, rest, ok := strings.Cut(list, fmt.Sprintf("[P%d]\n", i))
			if !ok {
				t.Errorf("question %s has no passage", q.Name)
			}
			text, _, _ := strings.Cut(rest, "\n\n")
			texts = append(texts, text)
			p, _ := strconv.ParseFloat(strings.Fields(text)[0], 64)
			// Answer in reverse, so only the names say which answer is whose.
			answers[len(answers)-1-i] = map[string]any{"type": q.Type, "name": q.Name, "probability": p, "score": p * 5}
		}
		s.mu.Lock()
		n := len(s.requests)
		s.requests = append(s.requests, texts)
		s.mu.Unlock()
		if s.delay > 0 {
			select {
			case <-time.After(s.delay):
			case <-r.Context().Done():
				return
			}
		}
		if s.fail != nil {
			if code := s.fail(n); code != 0 {
				http.Error(w, "no", code)
				return
			}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"model": "m1", "answers": answers})
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *decisionServer) judge() *LiteLLMDecisionJudge {
	return NewLiteLLMDecisionJudge("decision", s.URL, "key", "m", true)
}

func (s *decisionServer) scored() (requests, passages int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.requests {
		passages += len(r)
	}
	return len(s.requests), passages
}

// candidates returns n candidates of about the given tokens each, whose text starts with their probability.
func candidates(n, tokens int) []Candidate {
	out := make([]Candidate, n)
	for i := range out {
		out[i] = Candidate{Key: fmt.Sprintf("p:%d", i), Text: fmt.Sprintf("%.4f %s", float64(i+1)/1000, strings.Repeat("x", tokens*4)), TokenCount: tokens}
	}
	return out
}

func checkScores(t *testing.T, resp *ScoreResponse, cands []Candidate) {
	t.Helper()
	if resp.JudgedCount != len(cands) || resp.BudgetedCount != len(cands) {
		t.Fatalf("judged %d and budgeted %d of %d", resp.JudgedCount, resp.BudgetedCount, len(cands))
	}
	for _, c := range cands {
		want, _ := strconv.ParseFloat(strings.Fields(c.Text)[0], 64)
		got, ok := resp.Scores[c.Key]
		if !ok || got.Key != c.Key || got.Prob == nil || *got.Prob != want || got.RawScore != want {
			t.Fatalf("%s: got %+v, want probability %v", c.Key, got, want)
		}
	}
}

func TestScoreSplitsLargeSetsAndReusesScores(t *testing.T) {
	srv := newDecisionServer(t)
	j := srv.judge()
	cands := candidates(100, 400)
	req := ScoreRequest{Query: "q", Candidates: cands, MaxCandidates: 128, MaxTokens: 100000}

	resp, err := j.Score(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	checkScores(t, resp, cands)
	if resp.ModelRev != "m1" || resp.CalibrationRev == nil || *resp.CalibrationRev != "m1:decisions" || resp.CalibrationState != "calibrated" {
		t.Fatalf("calibration: %+v", resp)
	}
	requests, passages := srv.scored()
	if requests < 4 || requests > 5 || passages != 100 {
		t.Fatalf("%d passages in %d requests, want 100 in 4 or 5", passages, requests)
	}
	for _, r := range srv.requests {
		if len(r) < 18 || len(r) > 27 {
			t.Fatalf("a request holds %d passages, want an even split", len(r))
		}
	}

	// The same search again asks nothing, and still reports the model that gave the scores.
	resp, err = j.Score(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	checkScores(t, resp, cands)
	if n, _ := srv.scored(); n != requests || resp.ModelRev != "m1" {
		t.Fatalf("repeat sent %d requests, model %q", n-requests, resp.ModelRev)
	}

	// Anything a score depends on makes it a different question.
	for name, other := range map[string]ScoreRequest{
		"query":    {Query: "other"},
		"criteria": {Query: "q", Criteria: "c"},
		"mode":     {Query: "q", Mode: "rubric"},
		"scope":    {Query: "q", CacheScope: "tenant"},
	} {
		before, _ := srv.scored()
		other.Candidates = cands[:1]
		if _, err := j.Score(context.Background(), other); err != nil {
			t.Fatal(err)
		}
		if after, _ := srv.scored(); after != before+1 {
			t.Errorf("another %s reused a score", name)
		}
	}
}

func TestScoreSendsEqualTextsOnce(t *testing.T) {
	srv := newDecisionServer(t)
	cands := candidates(3, 10)
	cands[2].Text = cands[0].Text
	resp, err := srv.judge().Score(context.Background(), ScoreRequest{Query: "q", Candidates: cands})
	if err != nil {
		t.Fatal(err)
	}
	checkScores(t, resp, cands)
	if requests, passages := srv.scored(); requests != 1 || passages != 2 {
		t.Fatalf("sent %d passages in %d requests, want 2 in 1", passages, requests)
	}
}

func TestScoreKeepsToTheBudgetWhenScoresAreReused(t *testing.T) {
	srv := newDecisionServer(t)
	j := srv.judge()
	for range 2 {
		resp, err := j.Score(context.Background(), ScoreRequest{Query: "q", Candidates: candidates(10, 100), MaxTokens: 350})
		if err != nil {
			t.Fatal(err)
		}
		if resp.JudgedCount != 3 || resp.BudgetedCount != 3 {
			t.Fatalf("judged %d and budgeted %d, want 3", resp.JudgedCount, resp.BudgetedCount)
		}
	}
	if _, passages := srv.scored(); passages != 3 {
		t.Fatalf("scored %d passages, want 3", passages)
	}
}

func TestScoreRetriesOnceThenFailsWhole(t *testing.T) {
	cands := candidates(100, 400)
	req := ScoreRequest{Query: "q", Candidates: cands, MaxCandidates: 128, MaxTokens: 100000}

	srv := newDecisionServer(t)
	srv.fail = func(n int) int {
		if n == 1 {
			return http.StatusServiceUnavailable
		}
		return 0
	}
	resp, err := srv.judge().Score(context.Background(), req)
	if err != nil {
		t.Fatalf("one passing failure: %v", err)
	}
	checkScores(t, resp, cands)

	srv = newDecisionServer(t)
	srv.fail = func(int) int { return http.StatusServiceUnavailable }
	if resp, err := srv.judge().Score(context.Background(), req); err == nil {
		t.Fatalf("lasting failure returned %+v", resp)
	}

	srv = newDecisionServer(t)
	srv.fail = func(int) int { return http.StatusBadRequest }
	if _, err := srv.judge().Score(context.Background(), ScoreRequest{Query: "q", Candidates: cands[:1]}); err == nil {
		t.Fatal("a rejected request returned scores")
	}
	if n, _ := srv.scored(); n != 1 {
		t.Fatalf("a rejected request was sent %d times", n)
	}
}

func TestScoreReportsAMissedDeadline(t *testing.T) {
	srv := newDecisionServer(t)
	srv.delay = 5 * time.Second
	start := time.Now()
	_, err := srv.judge().Score(context.Background(), ScoreRequest{Query: "q", Candidates: candidates(2, 10), DeadlineMs: 50})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want a missed deadline", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("took %v", took)
	}
}

func TestScoreRejectsMultimodalImageOnTextOnlyDecisions(t *testing.T) {
	srv := newDecisionServer(t)
	_, err := srv.judge().Score(context.Background(), ScoreRequest{
		Query: "pick best boot",
		Candidates: []Candidate{
			{Key: "img-1", Text: "matte boot", ImageDataURI: "data:image/png;base64,AAAA"},
		},
	})
	if err == nil || !strings.Contains(err.Error(), "multimodal image scoring is not supported") {
		t.Fatalf("expected explicit unsupported multimodal error instead of fake marker, got %v", err)
	}
	if n, _ := srv.scored(); n != 0 {
		t.Fatalf("expected 0 HTTP requests for unsupported image payload, got %d", n)
	}
}
