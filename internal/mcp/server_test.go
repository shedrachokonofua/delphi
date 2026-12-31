package delphimcp

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func postMCP(t *testing.T, h http.Handler, payload map[string]any) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// TestStatelessMCPAcrossIndependentPods simulates round-robin traffic across independent
// Delphi replicas with zero shared in-memory session state.
func TestStatelessMCPAcrossIndependentPods(t *testing.T) {
	podA := NewHandler(nil, nil, nil, nil, nil)
	podB := NewHandler(nil, nil, nil, nil, nil)
	podC := NewHandler(nil, nil, nil, nil, nil)

	// 1. Initialize hits podA — stateless mode must succeed and NOT require Mcp-Session-Id.
	initRec := postMCP(t, podA, map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params": map[string]any{
			"protocolVersion": "2025-03-26",
			"capabilities":    map[string]any{},
			"clientInfo":      map[string]any{"name": "ha-test", "version": "1.0.0"},
		},
	})
	if initRec.Code != http.StatusOK {
		t.Fatalf("podA initialize failed: status=%d body=%s", initRec.Code, initRec.Body.String())
	}
	if sid := initRec.Header().Get("Mcp-Session-Id"); sid != "" {
		t.Fatalf("expected stateless MCP to omit Mcp-Session-Id header, got %q", sid)
	}

	// 2. tools/list hits a completely separate podB instance with zero prior initialize!
	listRec := postMCP(t, podB, map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/list",
	})
	if listRec.Code != http.StatusOK {
		t.Fatalf("podB tools/list failed: status=%d body=%s", listRec.Code, listRec.Body.String())
	}
	body := listRec.Body.String()
	for _, tool := range []string{
		"list_collections", "search", "get_record", "get_context", "pack_context",
		"sql_schema", "sql_query", "match_field", "rank_candidates",
		"recommend", "collection_coverage", "record_feedback", "retract_feedback",
		"list_changes", "graph_neighbors", "graph_path", "graph_subgraph",
	} {
		if !strings.Contains(body, tool) {
			t.Fatalf("expected tool %q in stateless tools/list response: %s", tool, body)
		}
	}

	// 3. tools/call hits a brand-new podC instance with zero prior handshake on podC!
	// Calling sql_query with invalid SQL exercises tool dispatch cleanly without needing a DB.
	callRec := postMCP(t, podC, map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "sql_query",
			"arguments": map[string]any{
				"sql": "DROP TABLE records",
			},
		},
	})
	if callRec.Code != http.StatusOK {
		t.Fatalf("podC stateless tools/call returned HTTP %d (want 200 JSON-RPC response): %s", callRec.Code, callRec.Body.String())
	}
	// Stateless mode must NOT return a session-not-found error; the tool handler itself must run.
	callBody, _ := io.ReadAll(callRec.Body)
	if strings.Contains(strings.ToLower(string(callBody)), "session") {
		t.Fatalf("stateless tools/call unexpectedly failed on session check: %s", string(callBody))
	}
}
