package metrics

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type fakeDBStats struct {
	calls       atomic.Int32
	collections int64
	jobs        map[string]map[string]int64
	rw          *PoolStat
	ro          *PoolStat
}

func (f *fakeDBStats) QueryDBCounts(_ context.Context) (int64, map[string]map[string]int64, error) {
	f.calls.Add(1)
	return f.collections, f.jobs, nil
}

func (f *fakeDBStats) PoolStats() (*PoolStat, *PoolStat) {
	return f.rw, f.ro
}

func TestPrometheusExpositionFormatAndHistogramMonotonicity(t *testing.T) {
	dbSrc := &fakeDBStats{
		collections: 7,
		jobs: map[string]map[string]int64{
			"embed": {"pending": 3, "processing": 1, "failed": 0},
			"tag":   {"pending": 0, "processing": 0, "failed": 2},
			"eval":  {"pending": 0, "processing": 0, "failed": 0},
		},
		rw: &PoolStat{Acquired: 2, Idle: 4, Total: 6, Max: 16},
		ro: &PoolStat{Acquired: 1, Idle: 3, Total: 4, Max: 8},
	}

	reg := NewRegistry(dbSrc)
	reg.ObserveHTTP("POST", "/v1/collections/daimyo.personal.memory/search", 200, 12*time.Millisecond)
	reg.ObserveHTTP("POST", "/v1/collections/orion.notes/search", 200, 180*time.Millisecond)
	reg.ObserveHTTP("POST", "/v1/collections/orion.notes/search", 500, 2*time.Second)
	reg.ObserveSearch("rag", true, "ok", 45*time.Millisecond)
	reg.ObserveSearch("fast", false, "degraded", 8*time.Millisecond)
	reg.IncSearchCache("embed", true)
	reg.IncSearchCache("embed", false)
	reg.IncSearchCache("route", true)
	reg.ObserveJudge("local_rerank", "ok", 120*time.Millisecond)
	reg.ObserveSQL("single", "ok", 15*time.Millisecond)
	reg.ObserveSQL("cross", "rejected", 1*time.Millisecond)
	reg.IncSQLROFallback()
	reg.IncWorkerJob("embed", "ok")
	reg.IncWorkerJob("tag", "error")

	body := string(reg.Render(context.Background()))

	// Verify required metric families and headers exist.
	required := []string{
		"# HELP delphi_up ",
		"# TYPE delphi_up gauge",
		"delphi_up 1",
		"# TYPE delphi_http_requests_total counter",
		`delphi_http_requests_total{method="POST",route="/v1/collections/{col}/search",status_class="2xx"} 2`,
		`delphi_http_requests_total{method="POST",route="/v1/collections/{col}/search",status_class="5xx"} 1`,
		"# TYPE delphi_http_request_duration_seconds histogram",
		"# TYPE delphi_search_requests_total counter",
		`delphi_search_requests_total{profile="rag",reranked="true",status="ok"} 1`,
		`delphi_search_requests_total{profile="fast",reranked="false",status="degraded"} 1`,
		"# TYPE delphi_search_duration_seconds histogram",
		"# TYPE delphi_search_cache_total counter",
		`delphi_search_cache_total{cache="embed",result="hit"} 1`,
		`delphi_search_cache_total{cache="embed",result="miss"} 1`,
		`delphi_search_cache_total{cache="route",result="hit"} 1`,
		"# TYPE delphi_judge_calls_total counter",
		`delphi_judge_calls_total{judge="local_rerank",status="ok"} 1`,
		"# TYPE delphi_judge_duration_seconds histogram",
		"# TYPE delphi_sql_queries_total counter",
		`delphi_sql_queries_total{mode="single",status="ok"} 1`,
		`delphi_sql_queries_total{mode="cross",status="rejected"} 1`,
		"# TYPE delphi_sql_duration_seconds histogram",
		"# TYPE delphi_sql_ro_fallback_total counter",
		"delphi_sql_ro_fallback_total 1",
		"# TYPE delphi_worker_jobs_total counter",
		`delphi_worker_jobs_total{kind="embed",status="ok"} 1`,
		`delphi_worker_jobs_total{kind="tag",status="error"} 1`,
		"# TYPE delphi_jobs_queue gauge",
		`delphi_jobs_queue{kind="embed",status="pending"} 3`,
		`delphi_jobs_queue{kind="tag",status="failed"} 2`,
		"# TYPE delphi_collections_total gauge",
		"delphi_collections_total 7",
		"# TYPE delphi_db_pool_conns gauge",
		`delphi_db_pool_conns{pool="rw",state="acquired"} 2`,
		`delphi_db_pool_conns{pool="rw",state="max"} 16`,
		`delphi_db_pool_conns{pool="ro",state="idle"} 3`,
		`delphi_db_pool_conns{pool="ro",state="total"} 4`,
	}
	for _, want := range required {
		if !strings.Contains(body, want) {
			t.Errorf("missing expected metric line %q\nfull output:\n%s", want, body)
		}
	}

	// Ensure no raw collection names leaked into HTTP route metrics!
	if strings.Contains(body, "daimyo.personal.memory") || strings.Contains(body, "orion.notes") {
		t.Fatalf("high-cardinality collection name leaked into metrics output:\n%s", body)
	}

	// Verify histogram bucket monotonicity for delphi_http_request_duration_seconds_bucket{method="POST",route="/v1/collections/{col}/search",...}
	prefix := `delphi_http_request_duration_seconds_bucket{method="POST",route="/v1/collections/{col}/search",le="`
	var prev uint64
	var sawInf bool
	for _, line := range strings.Split(body, "\n") {
		if !strings.HasPrefix(line, prefix) {
			continue
		}
		parts := strings.Split(line, " ")
		if len(parts) != 2 {
			t.Fatalf("malformed bucket line: %q", line)
		}
		val, err := strconv.ParseUint(parts[1], 10, 64)
		if err != nil {
			t.Fatalf("parse bucket count %q: %v", line, err)
		}
		if val < prev {
			t.Fatalf("histogram buckets not monotonic: %d < %d on line %q", val, prev, line)
		}
		prev = val
		if strings.Contains(line, `le="+Inf"`) {
			sawInf = true
			if val != 3 {
				t.Fatalf("expected +Inf bucket == 3, got %d", val)
			}
		}
	}
	if !sawInf {
		t.Fatalf("missing +Inf bucket in histogram output")
	}
	if !strings.Contains(body, `delphi_http_request_duration_seconds_count{method="POST",route="/v1/collections/{col}/search"} 3`) {
		t.Fatalf("expected histogram _count == 3")
	}

	// Verify 15s DB stats caching prevents redundant queries on immediate second scrape.
	_ = reg.Render(context.Background())
	if got := dbSrc.calls.Load(); got != 1 {
		t.Fatalf("expected DB counts query to be cached (1 call), got %d", got)
	}
}

func TestLabelEscaping(t *testing.T) {
	reg := NewRegistry(nil)
	reg.ObserveJudge("weird\"judge\\name\nline2", "ok", 5*time.Millisecond)
	body := string(reg.Render(context.Background()))
	want := `delphi_judge_calls_total{judge="weird\"judge\\name\nline2",status="ok"} 1`
	if !strings.Contains(body, want) {
		t.Fatalf("expected properly escaped label line %q, got:\n%s", want, body)
	}
}

func TestNormalizeRouteAndHTTPMiddleware(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"/", "/"},
		{"/healthz", "/healthz"},
		{"/readyz", "/readyz"},
		{"/mcp", "/mcp"},
		{"/v1/sql", "/v1/sql"},
		{"/v1/collections", "/v1/collections"},
		{"/v1/collections/daimyo.org1.memory", "/v1/collections/{col}"},
		{"/v1/collections/daimyo.org1.memory/search", "/v1/collections/{col}/search"},
		{"/v1/collections/daimyo.org1.memory/sql", "/v1/collections/{col}/sql"},
		{"/v1/collections/daimyo.org1.memory/sql/schema", "/v1/collections/{col}/sql/schema"},
		{"/v1/collections/notes/records/upsert", "/v1/collections/{col}/records"},
		{"/v1/collections/notes/records/rec-12345", "/v1/collections/{col}/records"},
		{"/v1/collections/notes/records/batch", "/v1/collections/{col}/records/batch"},
		{"/v1/collections/notes/context", "/v1/collections/{col}/context"},
		{"/v1/collections/notes/recommend", "/v1/collections/{col}/recommend"},
		{"/v1/collections/notes/grants", "/v1/collections/{col}/grants"},
		{"/v1/collections/notes/reconcile/sessions/abc-123/commit", "/v1/collections/{col}/reconcile"},
		{"/v1/collections/notes/eval/run-999", "/v1/collections/{col}/eval"},
		{"/v1/collections/notes/generations/42/promote", "/v1/collections/{col}/generations"},
		{"/wp-admin/evil.php", "other"},
		{"/v1/collections/notes/unknown-endpoint/foo", "other"},
	}
	for _, tc := range cases {
		if got := NormalizeRoute(tc.in); got != tc.want {
			t.Errorf("NormalizeRoute(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	reg := NewRegistry(nil)
	var sawFlusher bool
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, ok := w.(http.Flusher); ok {
			sawFlusher = true
		}
		if r.URL.Path == "/notfound" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("ok"))
	})
	wrapped := reg.HTTPMiddleware(inner)

	req1 := httptest.NewRequest(http.MethodPost, "/v1/collections/secret-tenant/records/id-9999", nil)
	wrapped.ServeHTTP(httptest.NewRecorder(), req1)
	if !sawFlusher {
		t.Fatalf("HTTPMiddleware must preserve http.Flusher for MCP streaming")
	}

	req2 := httptest.NewRequest("WEIRDMETHOD", "/notfound", nil)
	wrapped.ServeHTTP(httptest.NewRecorder(), req2)

	// Test dedicated /metrics handler: GET /metrics succeeds, other routes 404.
	mh := reg.Handler()
	mrec := httptest.NewRecorder()
	mh.ServeHTTP(mrec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if mrec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d", mrec.Code)
	}
	if ct := mrec.Header().Get("Content-Type"); ct != ExpositionContentType {
		t.Fatalf("Content-Type = %q, want %q", ct, ExpositionContentType)
	}
	out := mrec.Body.String()
	if !strings.Contains(out, `delphi_http_requests_total{method="POST",route="/v1/collections/{col}/records",status_class="2xx"} 1`) {
		t.Fatalf("missing normalized records metric:\n%s", out)
	}
	if !strings.Contains(out, `delphi_http_requests_total{method="OTHER",route="other",status_class="4xx"} 1`) {
		t.Fatalf("missing normalized unknown method/route metric:\n%s", out)
	}
	if strings.Contains(out, "secret-tenant") || strings.Contains(out, "id-9999") || strings.Contains(out, "WEIRDMETHOD") {
		t.Fatalf("unbounded label leaked:\n%s", out)
	}

	otherRec := httptest.NewRecorder()
	mh.ServeHTTP(otherRec, httptest.NewRequest(http.MethodGet, "/v1/collections", nil))
	if otherRec.Code != http.StatusNotFound {
		t.Fatalf("metrics server should return 404 for non-/metrics paths, got %d", otherRec.Code)
	}
}

func TestNilRegistrySafe(t *testing.T) {
	var reg *Registry
	reg.ObserveHTTP("GET", "/healthz", 200, time.Millisecond)
	reg.ObserveSearch("default", false, "ok", time.Millisecond)
	reg.IncSearchCache("embed", true)
	reg.ObserveJudge("local_rerank", "ok", time.Millisecond)
	reg.ObserveSQL("single", "ok", time.Millisecond)
	reg.IncSQLROFallback()
	reg.IncWorkerJob("embed", "ok")
	if reg.SQLROFallbackCount() != 0 {
		t.Fatalf("nil registry fallback count must be 0")
	}
}
