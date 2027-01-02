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
	jsonLine := body
	if strings.Contains(body, "data:") {
		for _, line := range strings.Split(body, "\n") {
			if strings.HasPrefix(line, "data:") {
				jsonLine = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
				break
			}
		}
	}
	var listed struct {
		Result struct {
			Tools []struct {
				Name        string         `json:"name"`
				InputSchema map[string]any `json:"inputSchema"`
				Annotations *struct {
					ReadOnlyHint    bool  `json:"readOnlyHint"`
					DestructiveHint *bool `json:"destructiveHint"`
					IdempotentHint  bool  `json:"idempotentHint"`
					OpenWorldHint   *bool `json:"openWorldHint"`
				} `json:"annotations"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(jsonLine), &listed); err != nil {
		t.Fatalf("decode tools/list response: %v body=%s", err, body)
	}
	byName := map[string]struct {
		ReadOnlyHint    bool
		DestructiveHint bool
		IdempotentHint  bool
		OpenWorldHint   bool
	}{}
	schemas := map[string]map[string]any{}
	for _, tool := range listed.Result.Tools {
		schemas[tool.Name] = tool.InputSchema
		if tool.Annotations == nil {
			t.Fatalf("tool %q missing MCP annotations", tool.Name)
		}
		if tool.Annotations.DestructiveHint == nil || tool.Annotations.OpenWorldHint == nil {
			t.Fatalf("tool %q missing explicit destructiveHint/openWorldHint", tool.Name)
		}
		byName[tool.Name] = struct {
			ReadOnlyHint    bool
			DestructiveHint bool
			IdempotentHint  bool
			OpenWorldHint   bool
		}{
			ReadOnlyHint:    tool.Annotations.ReadOnlyHint,
			DestructiveHint: *tool.Annotations.DestructiveHint,
			IdempotentHint:  tool.Annotations.IdempotentHint,
			OpenWorldHint:   *tool.Annotations.OpenWorldHint,
		}
	}
	wantRead := []string{
		"list_collections", "search", "get_record", "get_context", "pack_context",
		"sql_schema", "sql_query", "match_field", "rank_candidates",
		"recommend", "collection_coverage",
		"list_changes", "graph_neighbors", "graph_path", "graph_subgraph",
	}
	for _, name := range wantRead {
		got, ok := byName[name]
		if !ok {
			t.Fatalf("expected tool %q in stateless tools/list response: %s", name, body)
		}
		if !got.ReadOnlyHint || got.DestructiveHint || !got.IdempotentHint || got.OpenWorldHint {
			t.Fatalf("tool %q annotations mismatch: got=%+v", name, got)
		}
	}
	if got, ok := byName["record_feedback"]; !ok || got.ReadOnlyHint || got.DestructiveHint || !got.IdempotentHint || got.OpenWorldHint {
		t.Fatalf("record_feedback annotations mismatch: ok=%v got=%+v", ok, got)
	}
	if got, ok := byName["retract_feedback"]; !ok || got.ReadOnlyHint || !got.DestructiveHint || !got.IdempotentHint || got.OpenWorldHint {
		t.Fatalf("retract_feedback annotations mismatch: ok=%v got=%+v", ok, got)
	}
	if len(byName) != 17 {
		t.Fatalf("expected 17 tools, got %d", len(byName))
	}

	// Verify rank_candidates schema exposes profile and typed examples without image_uri.
	rcSchema := schemas["rank_candidates"]
	rcProps, _ := rcSchema["properties"].(map[string]any)
	profSchema, ok := rcProps["profile"].(map[string]any)
	if !ok {
		t.Fatalf("rank_candidates inputSchema missing profile property: %v", rcProps)
	}
	profProps, _ := profSchema["properties"].(map[string]any)
	for _, field := range []string{"collection", "dimensions", "context_key", "context_tags"} {
		if _, has := profProps[field]; !has {
			t.Fatalf("rank_candidates profile schema missing %q: %v", field, profProps)
		}
	}
	prefsSchema, _ := rcProps["preferences"].(map[string]any)
	prefsProps, _ := prefsSchema["properties"].(map[string]any)
	for _, listField := range []string{"positive_examples", "negative_examples"} {
		listSchema, _ := prefsProps[listField].(map[string]any)
		itemSchema, _ := listSchema["items"].(map[string]any)
		itemProps, _ := itemSchema["properties"].(map[string]any)
		for _, field := range []string{"text", "attributes", "image_base64", "image_mime", "record_ref"} {
			if _, has := itemProps[field]; !has {
				t.Fatalf("rank_candidates %s item schema missing %q: %v", listField, field, itemProps)
			}
		}
		if _, has := itemProps["image_uri"]; has {
			t.Fatalf("rank_candidates %s item schema must not expose image_uri: %v", listField, itemProps)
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
