package worker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLiteLLMEmbedderSubBatchingAndTruncation(t *testing.T) {
	var callSizes []int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model string   `json:"model"`
			Input []string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode: %v", err)
		}
		callSizes = append(callSizes, len(req.Input))
		totalChars := 0
		data := make([]map[string]any, len(req.Input))
		for i, s := range req.Input {
			if len(s) > embedSingleMaxChars {
				t.Errorf("input %d exceeded single char cap: %d > %d", i, len(s), embedSingleMaxChars)
			}
			totalChars += len(s)
			data[i] = map[string]any{"index": i, "embedding": []float32{float32(len(s)), 1.0}}
		}
		if len(req.Input) > 1 && totalChars > embedSubBatchMaxChars {
			t.Errorf("sub-batch exceeded char budget: %d > %d", totalChars, embedSubBatchMaxChars)
		}
		if len(req.Input) > embedSubBatchMaxItems {
			t.Errorf("sub-batch exceeded item cap: %d > %d", len(req.Input), embedSubBatchMaxItems)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer srv.Close()

	emb := NewLiteLLMEmbedder(srv.URL, "test-key")
	inputs := make([]string, 25)
	for i := range inputs {
		if i == 0 {
			inputs[i] = strings.Repeat("x", 30000) // triggers truncation to 24000
		} else {
			inputs[i] = strings.Repeat("a", 5000)
		}
	}

	vecs, err := emb.Embed(context.Background(), "aether/qwen3-embedding:0.6b", inputs)
	if err != nil {
		t.Fatalf("Embed failed: %v", err)
	}
	if len(vecs) != len(inputs) {
		t.Fatalf("expected %d vectors, got %d", len(inputs), len(vecs))
	}
	if vecs[0][0] != float32(embedSingleMaxChars) {
		t.Fatalf("expected first input truncated to %d, got %v", embedSingleMaxChars, vecs[0][0])
	}
	if len(callSizes) < 4 {
		t.Fatalf("expected sub-batching into >=4 calls, got %v", callSizes)
	}
}

func TestLiteLLMEmbedderContextWindowSplitAndTruncateFallback(t *testing.T) {
	// Simulate llama-server rejecting any batch whose total token proxy (chars) > 6000.
	const mockCtxChars = 6000
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var req struct {
			Model string   `json:"model"`
			Input []string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode: %v", err)
		}
		total := 0
		for _, s := range req.Input {
			total += len(s)
		}
		if total > mockCtxChars {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":400,"message":"request exceeds the available context size (8192 tokens)","type":"exceed_context_size_error"}}`))
			return
		}
		data := make([]map[string]any, len(req.Input))
		for i, s := range req.Input {
			data[i] = map[string]any{"index": i, "embedding": []float32{float32(len(s)), 1.0}}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer srv.Close()

	emb := NewLiteLLMEmbedder(srv.URL, "test-key")
	// 3 normal items (3000 chars each: sum > 6000 -> forces split) + 1 giant item (14000 chars -> forces halving to 3500)
	inputs := []string{
		strings.Repeat("a", 3000),
		strings.Repeat("b", 3000),
		strings.Repeat("c", 3000),
		strings.Repeat("z", 14000),
	}
	vecs, err := emb.Embed(context.Background(), "aether/wemm-embedding-omni-9b", inputs)
	if err != nil {
		t.Fatalf("expected fallback to succeed, got: %v", err)
	}
	if len(vecs) != len(inputs) {
		t.Fatalf("expected %d vectors, got %d", len(inputs), len(vecs))
	}
	for i := 0; i < 3; i++ {
		if vecs[i][0] != 3000 {
			t.Fatalf("expected normal item %d length 3000 preserved, got %v", i, vecs[i][0])
		}
	}
	if vecs[3][0] > mockCtxChars || vecs[3][0] < embedMinTruncateChars {
		t.Fatalf("expected giant item truncated into [%d, %d], got %v", embedMinTruncateChars, mockCtxChars, vecs[3][0])
	}
	if calls < 5 {
		t.Fatalf("expected recursive split+truncate retries, got only %d calls", calls)
	}
}
