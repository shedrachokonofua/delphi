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
