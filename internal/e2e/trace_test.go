package e2e_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shedrachokonofua/delphi/internal/api"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/judge"
	delphimcp "github.com/shedrachokonofua/delphi/internal/mcp"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/telemetry"
	"github.com/shedrachokonofua/delphi/internal/worker"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

const (
	embedDelay = 40 * time.Millisecond
	judgeDelay = 80 * time.Millisecond
	traceQuery = "configure the secret-word rules"
)

// modelServer stands in for LiteLLM: it takes a known time to answer and notes the trace each request belongs to.
type modelServer struct {
	*httptest.Server
	mu      sync.Mutex
	parents map[string][]string // path -> traceparent headers
	fail    bool
}

func newModelServer(t *testing.T) *modelServer {
	m := &modelServer{parents: map[string][]string{}}
	m.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		m.parents[r.URL.Path] = append(m.parents[r.URL.Path], r.Header.Get("traceparent"))
		fail := m.fail
		m.mu.Unlock()
		var body struct {
			Input     []string `json:"input"`
			Questions []struct {
				Name string `json:"name"`
			} `json:"questions"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		switch {
		case fail:
			http.Error(w, "model is down", http.StatusBadRequest)
		case r.URL.Path == "/v1/embeddings":
			time.Sleep(embedDelay)
			vecs, _ := (&deterministicEmbedder{}).Embed(r.Context(), "", body.Input)
			data := make([]map[string]any, len(vecs))
			for i, v := range vecs {
				data[i] = map[string]any{"index": i, "embedding": v}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
		default:
			time.Sleep(judgeDelay)
			answers := make([]map[string]any, len(body.Questions))
			for i, q := range body.Questions {
				answers[i] = map[string]any{"type": "predicate", "name": q.Name, "probability": 0.8}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"answers": answers})
		}
	}))
	t.Cleanup(m.Close)
	return m
}

type traceFixture struct {
	*vectorFixture
	spans  *tracetest.InMemoryExporter
	models *modelServer
	server *httptest.Server
}

// newTraceFixture serves the whole API the way cmd/delphi does and collects the spans it sends.
func newTraceFixture(t *testing.T, name string) *traceFixture {
	t.Helper()
	f := &traceFixture{vectorFixture: newVectorFixture(t, name), spans: tracetest.NewInMemoryExporter(), models: newModelServer(t)}
	if _, err := f.store.UpsertCollection(f.ctx, db.UpsertCollectionParams{
		Name: name, FieldSchema: f.col().FieldSchema,
		Profiles: map[string]db.QueryProfile{"default": {Mode: "hybrid", Target: "passages", JudgeProvider: "decision"}},
	}); err != nil {
		t.Fatal(err)
	}
	f.seed()
	f.embed()
	f.index()

	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(f.spans))
	prevProvider, prevPropagator := otel.GetTracerProvider(), otel.GetTextMapPropagator()
	otel.SetTracerProvider(provider)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(prevProvider)
		otel.SetTextMapPropagator(prevPropagator)
	})

	f.engine = search.NewEngine(f.store, worker.NewScheduler(worker.NewLiteLLMEmbedder(f.models.URL, "key")),
		judge.NewLiteLLMDecisionJudge("decision", f.models.URL, "key", "gemini/gemini-decision-2", false))
	verifier, err := auth.NewMultiIssuerVerifier(f.ctx, nil, map[string]bool{"https://auth.example.com|admin": true}, true)
	if err != nil {
		t.Fatal(err)
	}
	authz := &auth.Authorizer{Store: f.store, Verifier: verifier}
	ctxAsm := contextasm.New(f.store)
	srv := &api.Server{Store: f.store, Auth: authz, Ingest: f.ingest, Search: f.engine, Context: ctxAsm,
		Metrics: metrics.NewRegistry(nil), CORSOrigins: []string{"https://app.example.com"},
		MCPHandler: delphimcp.NewHandler(f.store, authz, f.ingest, f.engine, ctxAsm)}
	h, _ := srv.Handler()
	f.server = httptest.NewServer(telemetry.WrapHTTPHandler(h))
	t.Cleanup(f.server.Close)
	return f
}

func (f *traceFixture) post(path, body, traceparent string) string {
	f.t.Helper()
	req, err := http.NewRequest(http.MethodPost, f.server.URL+path, strings.NewReader(body))
	if err != nil {
		f.t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer dev:https://auth.example.com|admin|admin")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if traceparent != "" {
		req.Header.Set("traceparent", traceparent)
	}
	resp, err := f.server.Client().Do(req)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		f.t.Fatal(err)
	}
	return string(out)
}

// take returns the spans sent since the last call, once the span named last has ended.
func (f *traceFixture) take(last string) tracetest.SpanStubs {
	f.t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if spans := f.spans.GetSpans(); slices.ContainsFunc(spans, func(s tracetest.SpanStub) bool { return s.Name == last }) {
			f.spans.Reset()
			return spans
		}
	}
	f.t.Fatalf("no span %q; got %v", last, names(f.spans.GetSpans()))
	return nil
}

func names(spans tracetest.SpanStubs) []string {
	out := make([]string, len(spans))
	for i, s := range spans {
		out[i] = s.Name
	}
	return out
}

func (f *traceFixture) one(spans tracetest.SpanStubs, name string) tracetest.SpanStub {
	f.t.Helper()
	i := slices.IndexFunc(spans, func(s tracetest.SpanStub) bool { return s.Name == name })
	if i < 0 {
		f.t.Fatalf("no span %q; got %v", name, names(spans))
	}
	return spans[i]
}

func duration(s tracetest.SpanStub) time.Duration { return s.EndTime.Sub(s.StartTime) }

func attr(s tracetest.SpanStub, key string) string {
	for _, a := range s.Attributes {
		if string(a.Key) == key {
			return a.Value.Emit()
		}
	}
	return ""
}

func searchBody(query string) string {
	return fmt.Sprintf(`{"query":%q,"filter":"code = true","limit":5}`, query)
}

func TestSearchTraceShowsWhereTheTimeWent(t *testing.T) {
	f := newTraceFixture(t, "trace_search")
	const caller = "4bf92f3577b34da6a3ce929d0e0e4736"
	path := "/v1/collections/trace_search/search"
	start := time.Now()
	out := f.post(path, searchBody(traceQuery), "00-"+caller+"-00f067aa0ba902b7-01")
	took := time.Since(start)
	if !strings.Contains(out, `"hits"`) {
		t.Fatalf("search failed: %s", out)
	}
	serverSpan := "POST /v1/collections/{col}/search"
	spans := f.take(serverSpan)

	for _, s := range spans {
		if s.SpanContext.TraceID().String() != caller {
			t.Errorf("%s is not part of the caller's trace", s.Name)
		}
		for _, a := range s.Attributes {
			if strings.Contains(a.Value.Emit(), "secret-word") {
				t.Errorf("%s exposes the query in %s", s.Name, a.Key)
			}
		}
	}
	server, root := f.one(spans, serverSpan), f.one(spans, "search")
	if server.SpanKind != trace.SpanKindServer || attr(server, "http.route") != "/v1/collections/{col}/search" || attr(server, "delphi.collection") != "trace_search" {
		t.Errorf("server span: kind %v, attributes %v", server.SpanKind, server.Attributes)
	}
	if attr(root, "delphi.search_id") == "" || attr(root, "delphi.mode") != "hybrid" || attr(root, "delphi.filtered") != "true" || attr(root, "delphi.judged") == "0" {
		t.Errorf("search span attributes: %v", root.Attributes)
	}
	parents := map[string]string{"search": serverSpan, "search.lexical": "search", "search.embed": "search", "search.vector": "search",
		"search.load": "search", "search.judge": "search", "POST /v1/embeddings": "search.embed", "POST /v1/decisions": "search.judge"}
	for child, parent := range parents {
		c, p := f.one(spans, child), f.one(spans, parent)
		if c.Parent.SpanID() != p.SpanContext.SpanID() {
			t.Errorf("%s is not inside %s", child, parent)
		}
		if c.StartTime.Before(p.StartTime) || c.EndTime.After(p.EndTime) {
			t.Errorf("%s runs outside %s", child, parent)
		}
	}
	if d := duration(server); d < judgeDelay || d > took {
		t.Errorf("server span took %v, the request %v", d, took)
	}
	if d := duration(f.one(spans, "search.embed")); d < embedDelay || d > embedDelay+judgeDelay {
		t.Errorf("embedding took %v, the model needs %v", d, embedDelay)
	}
	if d := duration(f.one(spans, "search.judge")); d < judgeDelay {
		t.Errorf("judging took %v, the model needs %v", d, judgeDelay)
	}
	for _, path := range []string{"/v1/embeddings", "/v1/decisions"} {
		for _, tp := range f.models.parents[path] {
			if !strings.Contains(tp, caller) {
				t.Errorf("%s was called with traceparent %q", path, tp)
			}
		}
	}

	// The next request on the same idle connection must not be charged to the previous one.
	time.Sleep(300 * time.Millisecond)
	start = time.Now()
	f.post(path, searchBody(traceQuery), "")
	took = time.Since(start)
	spans = f.take(serverSpan)
	if d := duration(f.one(spans, serverSpan)); d > took {
		t.Errorf("server span took %v, the request %v", d, took)
	}
	if e := f.one(spans, "search.embed"); attr(e, "delphi.embed.cached") != "1" {
		t.Errorf("a repeated query should show a cached embedding: %v", e.Attributes)
	}
}

func TestMCPToolCallTrace(t *testing.T) {
	f := newTraceFixture(t, "trace_mcp")
	call := func(args string) tracetest.SpanStubs {
		f.post("/mcp", `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"search","arguments":`+args+`}}`, "")
		return f.take("POST /mcp")
	}
	spans := call(`{"collection":"trace_mcp","query":"ignore rules"}`)
	server, tool, root := f.one(spans, "POST /mcp"), f.one(spans, "tools/call search"), f.one(spans, "search")
	if tool.Parent.SpanID() != server.SpanContext.SpanID() || root.Parent.SpanID() != tool.SpanContext.SpanID() {
		t.Errorf("want request > tool > search, got %v", names(spans))
	}
	if tool.Status.Code == codes.Error || attr(tool, "gen_ai.tool.name") != "search" {
		t.Errorf("tool span: %v %v", tool.Status, tool.Attributes)
	}
	if tool = f.one(call(`{"collection":"no_such_collection","query":"x"}`), "tools/call search"); tool.Status.Code != codes.Error {
		t.Errorf("a failed tool call is not marked as failed: %v", tool.Status)
	}
}

func TestFailedStepsAreMarkedInTheTrace(t *testing.T) {
	f := newTraceFixture(t, "trace_fail")
	f.models.mu.Lock()
	f.models.fail = true
	f.models.mu.Unlock()
	path, serverSpan := "/v1/collections/trace_fail/search", "POST /v1/collections/{col}/search"
	f.post(path, searchBody("deploy a server"), "")
	spans := f.take(serverSpan)
	for _, name := range []string{"search.embed", "search.judge"} {
		if s := f.one(spans, name); s.Status.Code != codes.Error {
			t.Errorf("%s failed but its span says %v", name, s.Status)
		}
	}
	if s := f.one(spans, "search"); s.Status.Code == codes.Error || attr(s, "delphi.degraded") != "true" {
		t.Errorf("a search that still answered should be degraded, not failed: %v %v", s.Status, s.Attributes)
	}

	f.post(path, `{"query":"x","profile":"no_such_profile"}`, "")
	spans = f.take(serverSpan)
	if s := f.one(spans, "search"); s.Status.Code == codes.Error || attr(s, "delphi.outcome") != "bad_request" {
		t.Errorf("a caller's mistake should not count as a failed search: %v %v", s.Status, s.Attributes)
	}
}
