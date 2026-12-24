package e2e_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shedrachokonofua/delphi/internal/api"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/judge"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/worker"
)

// slowEmbedder is a model server that takes as long as a test wants: delay per call, or, when held, until the
// test ends. Like an HTTP client it gives up when the call's context ends.
type slowEmbedder struct {
	deterministicEmbedder
	delay   time.Duration
	held    chan struct{} // nil unless calls are held
	entered chan struct{} // receives once per call
	err     error
	started atomic.Int32
}

func newSlowEmbedder() *slowEmbedder { return &slowEmbedder{entered: make(chan struct{}, 16)} }

func (e *slowEmbedder) hold(t *testing.T) (release func()) {
	held := make(chan struct{})
	e.held = held
	var released atomic.Bool
	release = func() {
		if released.CompareAndSwap(false, true) {
			close(held)
		}
	}
	t.Cleanup(release)
	return release
}

func (e *slowEmbedder) wait(ctx context.Context) error {
	e.started.Add(1)
	select {
	case e.entered <- struct{}{}:
	default:
	}
	var timer <-chan time.Time
	if e.held == nil {
		timer = time.After(e.delay)
	}
	select {
	case <-timer:
		return e.err
	case <-e.held:
		return e.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *slowEmbedder) Embed(ctx context.Context, model string, inputs []string) ([][]float32, error) {
	if err := e.wait(ctx); err != nil {
		return nil, err
	}
	return e.deterministicEmbedder.Embed(ctx, model, inputs)
}

func (e *slowEmbedder) EmbedMultimodal(ctx context.Context, model string, inputs []worker.EmbedInput) ([][]float32, error) {
	texts := make([]string, len(inputs))
	for i, in := range inputs {
		texts[i] = in.Text
	}
	return e.Embed(ctx, model, texts)
}

// fixedRouter decides every query the same way, after delay.
type fixedRouter struct {
	mockJudge
	strategy string
	delay    time.Duration
}

func (r *fixedRouter) Name() string { return "fixed_router" }

func (r *fixedRouter) Route(context.Context, judge.RouteRequest) (*judge.RouteDecision, error) {
	time.Sleep(r.delay)
	return &judge.RouteDecision{Provider: r.Name(), Strategy: r.strategy, StrategyConfidence: 0.95}, nil
}

type limitsFixture struct {
	*vectorFixture
	model  *slowEmbedder
	router *fixedRouter
}

// newLimitsFixture serves searches over a small, fully embedded collection with a model the test controls.
func newLimitsFixture(t *testing.T, name string) *limitsFixture {
	t.Helper()
	f := &limitsFixture{vectorFixture: newVectorFixture(t, name), model: newSlowEmbedder(), router: &fixedRouter{strategy: "semantic"}}
	if _, err := f.store.UpsertCollection(f.ctx, db.UpsertCollectionParams{
		Name: name, FieldSchema: f.col().FieldSchema,
		Profiles: map[string]db.QueryProfile{
			"default": {Mode: "hybrid", Target: "passages"},
			"routed":  {Mode: "hybrid", Target: "passages", RouterProvider: "fixed_router"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	f.put("a", 1, "configure the ignore rules", nil)
	f.put("b", 1, "hidden files are ignored by default", nil)
	f.put("c", 1, "deploy a server", nil)
	f.embed()
	f.engine = search.NewEngine(f.store, worker.NewScheduler(f.model), f.router)
	return f
}

// find searches under a bound well inside the scheduler's 15 s, so a search that waits for a held model fails.
func (f *limitsFixture) find(req search.Request) (*search.Response, error) {
	ctx, cancel := context.WithTimeout(f.ctx, 8*time.Second)
	defer cancel()
	return f.engine.Search(ctx, f.col(), req)
}

func wantKeywordOnly(t *testing.T, resp *search.Response, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	x := resp.Execution
	if !x.Degraded || x.DegradedReason == nil || *x.DegradedReason != "embed_unavailable" || x.Outcome != "degraded" {
		t.Fatalf("not degraded as embed_unavailable: %+v", x)
	}
	if x.Mode != "hybrid" || x.VectorPath != "none" || len(resp.Hits) == 0 || resp.Hits[0].Text == nil {
		t.Fatalf("want loaded keyword hits only, got mode %s, vector path %s, %d hits", x.Mode, x.VectorPath, len(resp.Hits))
	}
}

func wantVectors(t *testing.T, resp *search.Response, err error, mode string) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	x := resp.Execution
	if x.Degraded || x.Mode != mode || x.VectorPath == "none" || len(resp.Hits) == 0 {
		t.Fatalf("want an undegraded %s search over vectors, got %+v with %d hits", mode, x, len(resp.Hits))
	}
}

func onePixel(t *testing.T) []search.QueryMediaInput {
	t.Helper()
	var buf bytes.Buffer
	if err := png.Encode(&buf, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	return []search.QueryMediaInput{{MimeType: "image/png", DataBase64: base64.StdEncoding.EncodeToString(buf.Bytes())}}
}

func TestHybridEmbedWaitDefault(t *testing.T) {
	if got := search.NewEngine(nil, nil).HybridEmbedWait; got != 5*time.Second {
		t.Fatalf("default hybrid embed wait is %s, want 5s", got)
	}
}

func TestHybridSearchStopsWaitingForEmbeddings(t *testing.T) {
	f := newLimitsFixture(t, "limit_held")
	f.model.hold(t)
	f.engine.HybridEmbedWait = 200 * time.Millisecond
	query := "ignore rules"
	for name, req := range map[string]search.Request{
		"text":       {Query: &query, Mode: "hybrid"},
		"multimodal": {Query: &query, Mode: "hybrid", QueryMedia: onePixel(t)},
	} {
		t.Run(name, func(t *testing.T) {
			start := time.Now()
			resp, err := f.find(req)
			wantKeywordOnly(t, resp, err)
			if took := time.Since(start); took > 5*time.Second {
				t.Fatalf("search took %s", took)
			}
		})
	}
}

// Each query is embedded inside the wait, but not both.
func TestHybridEmbedWaitCoversAllQueries(t *testing.T) {
	f := newLimitsFixture(t, "limit_total")
	f.model.delay = 600 * time.Millisecond
	f.engine.HybridEmbedWait = time.Second
	resp, err := f.find(search.Request{Queries: []string{"ignore rules", "hidden files"}, Mode: "hybrid"})
	wantKeywordOnly(t, resp, err)
	if got := f.model.started.Load(); got != 2 {
		t.Fatalf("model was called %d times, want 2", got)
	}
}

func TestSemanticSearchOutlastsHybridEmbedWait(t *testing.T) {
	f := newLimitsFixture(t, "limit_semantic")
	f.model.delay = 600 * time.Millisecond
	f.engine.HybridEmbedWait = 100 * time.Millisecond
	explicit, routed, media := "ignore rules", "hidden files", "deploy server"

	t.Run("requested", func(t *testing.T) {
		resp, err := f.find(search.Request{Query: &explicit, Mode: "semantic"})
		wantVectors(t, resp, err, "semantic")
	})
	t.Run("requested multimodal", func(t *testing.T) {
		resp, err := f.find(search.Request{Query: &media, Mode: "semantic", QueryMedia: onePixel(t)})
		wantVectors(t, resp, err, "semantic")
	})
	t.Run("chosen by the router", func(t *testing.T) {
		resp, err := f.find(search.Request{Query: &routed, Profile: "routed"})
		wantVectors(t, resp, err, "semantic")
		if r := resp.Execution.Routing; r == nil || r.AppliedMode != "semantic" {
			t.Fatalf("router decision was not applied: %+v", r)
		}
	})
}

// The wait counts from the start of embedding, however long the router takes to say the search is hybrid.
func TestHybridEmbeddingLateWhileRouting(t *testing.T) {
	f := newLimitsFixture(t, "limit_late")
	f.router.strategy, f.router.delay = "hybrid", 600*time.Millisecond
	f.model.delay = 200 * time.Millisecond
	f.engine.HybridEmbedWait = 50 * time.Millisecond
	query := "ignore rules"
	resp, err := f.find(search.Request{Query: &query, Profile: "routed"})
	wantKeywordOnly(t, resp, err)
}

func TestHybridSearchWithTimelyEmbedding(t *testing.T) {
	f := newLimitsFixture(t, "limit_timely")
	f.model.delay = 50 * time.Millisecond
	f.engine.HybridEmbedWait = time.Second
	query := "ignore rules"

	// The vector query itself outlasts the wait, which covers the embedding only.
	tx, err := f.store.Pool.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	unlock := sync.OnceFunc(func() { _ = tx.Rollback(context.Background()) })
	defer unlock()
	if _, err := tx.Exec(f.ctx, "LOCK TABLE "+f.col().BitsTable()+" IN ACCESS EXCLUSIVE MODE"); err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(2*time.Second, unlock)

	resp, err := f.find(search.Request{Query: &query, Mode: "hybrid"})
	wantVectors(t, resp, err, "hybrid")
	if ms := resp.Execution.TimingVectorMs; ms < 1000 {
		t.Fatalf("vector query took %d ms, so it did not outlast the wait", ms)
	}
}

// A hybrid search that gives up must not fail a semantic search waiting on the same model call.
func TestHybridEmbedWaitSparesSharedCall(t *testing.T) {
	f := newLimitsFixture(t, "limit_shared")
	release := f.model.hold(t)
	f.engine.HybridEmbedWait = 200 * time.Millisecond
	query := "ignore rules"

	type result struct {
		resp *search.Response
		err  error
	}
	semantic := make(chan result, 1)
	col := f.col()
	go func() {
		resp, err := f.engine.Search(f.ctx, col, search.Request{Query: &query, Mode: "semantic"})
		semantic <- result{resp, err}
	}()
	<-f.model.entered

	resp, err := f.find(search.Request{Query: &query, Mode: "hybrid"})
	wantKeywordOnly(t, resp, err)
	release()
	got := <-semantic
	wantVectors(t, got.resp, got.err, "semantic")
	if calls := f.model.started.Load(); calls != 1 {
		t.Fatalf("model was called %d times, want one shared call", calls)
	}
}

func TestSearchCancellationStatus(t *testing.T) {
	const (
		admin  = "dev:https://auth.example.com|admin|admin"
		nobody = "dev:https://auth.example.com|nobody"
		col    = "limit_status"
		single = "/v1/collections/" + col + "/search"
		fed    = "/v1/search/federated"
	)
	f := newLimitsFixture(t, col)
	verifier, err := auth.NewMultiIssuerVerifier(f.ctx, nil, map[string]bool{"https://auth.example.com|admin": true}, true)
	if err != nil {
		t.Fatal(err)
	}
	reg := metrics.NewRegistry(nil)
	srv := &api.Server{Store: f.store, Auth: &auth.Authorizer{Store: f.store, Verifier: verifier},
		Ingest: f.ingest, Search: f.engine, Context: contextasm.New(f.store), Metrics: reg}
	handler, _ := srv.Handler()

	post := func(ctx context.Context, token, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	want := func(t *testing.T, rec *httptest.ResponseRecorder, status int) {
		t.Helper()
		if rec.Code != status {
			t.Fatalf("status %d, want %d: %s", rec.Code, status, rec.Body)
		}
	}
	// Distinct queries keep one case's embedding from answering another from the cache.
	bodies := func(query, mode string) map[string][2]string {
		federated := `{"query":"` + query + mode + `","collections":[{"name":"` + col + `"}],"partial_failure":`
		out := map[string][2]string{
			"federated allow": {fed, federated + `"allow"}`},
			"federated error": {fed, federated + `"error"}`},
		}
		if mode != "" {
			out = map[string][2]string{mode: {single, `{"query":"` + query + mode + `","mode":"` + mode + `"}`}}
		}
		return out
	}

	// serve gives the engine a new model and scheduler: calls held for an earlier case keep theirs.
	serve := func() *slowEmbedder {
		model := newSlowEmbedder()
		f.engine.Scheduler = worker.NewScheduler(model)
		return model
	}
	// duringSearch ends the request's context while the search waits for the model.
	duringSearch := func(t *testing.T, path, body string, end func(context.Context) (context.Context, context.CancelFunc), cancelIt bool) *httptest.ResponseRecorder {
		model := serve()
		model.hold(t)
		ctx, cancel := end(f.ctx)
		defer cancel()
		if cancelIt {
			go func() {
				<-model.entered
				cancel()
			}()
		}
		return post(ctx, admin, path, body)
	}
	deadline := func(ctx context.Context) (context.Context, context.CancelFunc) {
		return context.WithTimeout(ctx, time.Second)
	}

	t.Run("cancelled during search", func(t *testing.T) {
		for _, mode := range []string{"hybrid", "semantic", ""} {
			for name, r := range bodies("cancel ignore", mode) {
				t.Run(name, func(t *testing.T) {
					want(t, duringSearch(t, r[0], r[1], context.WithCancel, true), 499)
				})
			}
		}
	})
	t.Run("deadline during search", func(t *testing.T) {
		for _, mode := range []string{"hybrid", "semantic"} {
			for name, r := range bodies("deadline ignore", mode) {
				t.Run(name, func(t *testing.T) {
					want(t, duringSearch(t, r[0], r[1], deadline, false), http.StatusInternalServerError)
				})
			}
		}
	})

	// The grants of a caller who is not an admin are read from a table the test holds locked.
	t.Run("ended during access lookup", func(t *testing.T) {
		tx, err := f.store.Pool.Begin(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
		if _, err := tx.Exec(f.ctx, "LOCK TABLE collection_grants IN ACCESS EXCLUSIVE MODE"); err != nil {
			t.Fatal(err)
		}
		waiting := func() bool {
			var n int
			if err := tx.QueryRow(f.ctx, `SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = 'collection_grants'::regclass`).Scan(&n); err != nil {
				t.Error(err)
				return true
			}
			return n > 0
		}
		for path, body := range map[string]string{single: `{"query":"x"}`, fed: `{"query":"x","collections":[{"name":"` + col + `"}]}`} {
			ctx, cancel := context.WithCancel(f.ctx)
			go func() {
				for stop := time.Now().Add(5 * time.Second); !waiting() && time.Now().Before(stop); time.Sleep(5 * time.Millisecond) {
				}
				cancel()
			}()
			want(t, post(ctx, nobody, path, body), 499)

			late, stop := deadline(f.ctx)
			want(t, post(late, nobody, path, body), http.StatusInternalServerError)
			stop()
		}
	})
	t.Run("cancelled before access lookup", func(t *testing.T) {
		ctx, cancel := context.WithCancel(f.ctx)
		cancel()
		want(t, post(ctx, admin, single, `{"query":"x"}`), 499)
	})

	t.Run("server errors and bad input", func(t *testing.T) {
		model := serve()
		for name, failure := range map[string]error{"model failure": errors.New("model is down"), "internal cancellation": context.Canceled} {
			model.err = failure
			want(t, post(f.ctx, admin, single, `{"query":"`+name+`","mode":"semantic"}`), http.StatusInternalServerError)
		}
		model.err = nil
		want(t, post(f.ctx, admin, single, `{"query":"x","profile":"absent"}`), http.StatusUnprocessableEntity)
		want(t, post(f.ctx, admin, single, `{"query":"x"}`), http.StatusOK)
	})

	exposition := httptest.NewRecorder()
	reg.Handler().ServeHTTP(exposition, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if !strings.Contains(exposition.Body.String(), `status_class="4xx"`) {
		t.Fatalf("no 4xx request recorded:\n%s", exposition.Body)
	}
}
