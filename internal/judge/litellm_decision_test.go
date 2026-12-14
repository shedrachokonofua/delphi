package judge

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLiteLLMDecisionJudge_Route(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/decisions" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		var req struct {
			Model     string           `json:"model"`
			Input     string           `json:"input"`
			Questions []map[string]any `json:"questions"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if len(req.Questions) != 4 {
			t.Errorf("expected 4 routing questions, got %d", len(req.Questions))
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model": "gemini/gemini-decision-1",
			"answers": []map[string]any{
				{
					"type":   "choice",
					"name":   "strategy",
					"choice": "lexical",
					"probabilities": []map[string]any{
						{"value": "lexical", "probability": 0.82},
						{"value": "hybrid", "probability": 0.12},
						{"value": "semantic", "probability": 0.06},
					},
				},
				{"type": "predicate", "name": "needs_recency", "probability": 0.14},
				{"type": "predicate", "name": "needs_graph", "probability": 0.77},
				{"type": "predicate", "name": "needs_judge", "probability": 0.31},
			},
		})
	}))
	defer srv.Close()

	j := NewLiteLLMDecisionJudge("decision", srv.URL, "test-key", "gemini/gemini-decision-1", true)
	dec, err := j.Route(context.Background(), RouteRequest{
		CollectionName:        "pharos",
		CollectionDescription: "Books and highlights",
		Query:                 "ET 911",
	})
	if err != nil {
		t.Fatalf("Route failed: %v", err)
	}
	if dec.Strategy != "lexical" || dec.StrategyConfidence < 0.81 {
		t.Fatalf("unexpected strategy: %+v", dec)
	}
	if dec.NeedsRecencyProb != 0.14 || dec.NeedsGraphProb != 0.77 || dec.NeedsJudgeProb != 0.31 {
		t.Fatalf("unexpected predicate probs: %+v", dec)
	}
}

func TestLiteLLMDecisionJudge_ScoreSanitizesQuestionIDs(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Questions []struct {
				Name string `json:"name"`
			} `json:"questions"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		answers := make([]map[string]any, 0, len(req.Questions))
		for i, q := range req.Questions {
			for _, ch := range q.Name {
				if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-') {
					http.Error(w, "invalid question ID "+q.Name, http.StatusBadRequest)
					return
				}
			}
			answers = append(answers, map[string]any{
				"type":        "predicate",
				"name":        q.Name,
				"probability": 0.9 - float64(i)*0.2,
			})
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model":   "gemini/gemini-decision-1",
			"answers": answers,
		})
	}))
	defer srv.Close()

	j := NewLiteLLMDecisionJudge("decision", srv.URL, "test-key", "gemini/gemini-decision-1", true)
	resp, err := j.Score(context.Background(), ScoreRequest{
		Query: "consensus",
		Candidates: []Candidate{
			{Key: "p:12345", Text: "Raft consensus"},
			{Key: "notes/arch/foo.md", Text: "Sourdough bread"},
		},
	})
	if err != nil {
		t.Fatalf("Score failed: %v", err)
	}
	if resp.CalibrationState != "calibrated" || resp.JudgedCount != 2 {
		t.Fatalf("unexpected resp: %+v", resp)
	}
	if s, ok := resp.Scores["p:12345"]; !ok || s.Prob == nil || *s.Prob < 0.89 {
		t.Fatalf("expected mapped score for p:12345, got %+v", resp.Scores)
	}
	if s, ok := resp.Scores["notes/arch/foo.md"]; !ok || s.Prob == nil || *s.Prob > 0.71 {
		t.Fatalf("expected mapped score for notes/arch/foo.md, got %+v", resp.Scores)
	}
}
