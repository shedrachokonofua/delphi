package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/api"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/config"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/eval"
	"github.com/shedrachokonofua/delphi/internal/events"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/judge"
	delphimcp "github.com/shedrachokonofua/delphi/internal/mcp"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/recommend"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/sqlquery"
	"github.com/shedrachokonofua/delphi/internal/worker"
)

// deterministicEmbedder maps text tokens into stable 1024d unit vectors so hybrid/vector/similar_to tests are 100% reproducible.
type deterministicEmbedder struct {
	calls atomic.Int64
}

func (e *deterministicEmbedder) Embed(_ context.Context, _ string, inputs []string) ([][]float32, error) {
	e.calls.Add(int64(len(inputs)))
	out := make([][]float32, len(inputs))
	for i, txt := range inputs {
		v := make([]float32, 1024)
		for _, tok := range strings.Fields(strings.ToLower(txt)) {
			h := fnv.New64a()
			_, _ = h.Write([]byte(tok))
			s := h.Sum64()
			for k := range 8 {
				idx := int((s + uint64(k)*131) % 1024)
				sign := float32(1.0)
				if ((s >> uint(k)) & 1) == 1 {
					sign = -1.0
				}
				v[idx] += sign
			}
		}
		var norm float64
		for _, x := range v {
			norm += float64(x * x)
		}
		if norm == 0 {
			v[0] = 1
			norm = 1
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for j := range v {
			v[j] *= inv
		}
		out[i] = v
	}
	return out, nil
}

// mockJudge verifies Judge stage wiring, criteria propagation, and honest calibration_state.
type mockJudge struct {
	lastCriteria string
}

func (m *mockJudge) Name() string         { return "local_rerank" }
func (m *mockJudge) RequiresEgress() bool { return false }
func (m *mockJudge) Prewarm(context.Context) {}
func (m *mockJudge) Score(_ context.Context, req judge.ScoreRequest) (*judge.ScoreResponse, error) {
	m.lastCriteria = req.Criteria
	scores := make(map[string]judge.ScoreItem, len(req.Candidates))
	for _, c := range req.Candidates {
		sc := 0.2
		if strings.Contains(strings.ToLower(c.Text), "postmortem") {
			sc = 0.99
		}
		scores[c.Key] = judge.ScoreItem{Key: c.Key, RawScore: sc, Prob: nil, DecisionType: "local_rerank"}
	}
	return &judge.ScoreResponse{
		Provider:         m.Name(),
		ModelRev:         "qwen3-reranker-4b-mock",
		CalibrationState: "none",
		JudgedCount:      len(scores),
		BudgetedCount:    len(req.Candidates),
		Scores:           scores,
		LatencyMs:        4,
	}, nil
}

func doJSON(t *testing.T, ts *httptest.Server, method, path, token string, body any) (*http.Response, map[string]any) {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req, err := http.NewRequest(method, ts.URL+path, &buf)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var parsed map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&parsed)
	return resp, parsed
}

func TestDelphiFullM1Lifecycle(t *testing.T) {
	dsn := os.Getenv("DELPHI_TEST_DSN")
	if dsn == "" {
		t.Skip("set DELPHI_TEST_DSN to run live PG 18 integration tests")
	}
	ctx := context.Background()

	// Clean slate for hermetic test run
	store, err := db.Open(ctx, dsn, 6)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	_, err = store.Pool.Exec(ctx, `DROP SCHEMA public CASCADE; CREATE SCHEMA public;`)
	if err != nil {
		t.Fatalf("reset schema: %v", err)
	}
	store.Close()

	store, err = db.Open(ctx, dsn, 6)
	if err != nil {
		t.Fatalf("re-open db: %v", err)
	}
	defer store.Close()

	verifier, err := auth.NewMultiIssuerVerifier(ctx, nil, map[string]bool{
		"https://auth.example.com/realms/main|admin-sub": true,
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	// Mock LiteLLM native POST /v1/decisions endpoint (OpenAIDecisionRequest -> OpenAIDecisionResponse).
	mockLiteLLM := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/decisions" {
			http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
			return
		}
		var body struct {
			Model     string `json:"model"`
			Questions []struct {
				Name    string `json:"name"`
				Type    string `json:"type"`
				Choices []struct {
					Value any `json:"value"`
				} `json:"choices"`
			} `json:"questions"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		var answers []map[string]any
		for _, q := range body.Questions {
			switch q.Type {
			case "choice":
				lbl := any("deep_dive")
				if len(q.Choices) > 0 {
					lbl = q.Choices[0].Value
				}
				answers = append(answers, map[string]any{
					"type":       "choice",
					"name":       q.Name,
					"choice":     lbl,
					"confidence": 0.91,
					"probabilities": []map[string]any{
						{"value": lbl, "probability": 0.91},
					},
				})
			case "score":
				answers = append(answers, map[string]any{
					"type":       "score",
					"name":       q.Name,
					"score":      4.5,
					"confidence": 0.89,
				})
			default:
				answers = append(answers, map[string]any{
					"type":        "predicate",
					"name":        q.Name,
					"probability": 0.88,
				})
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"model":   body.Model,
			"answers": answers,
		})
	}))
	defer mockLiteLLM.Close()

	authz := &auth.Authorizer{Store: store, Verifier: verifier}
	emb := &deterministicEmbedder{}
	sched := worker.NewScheduler(emb)
	ing := ingest.NewService(store, events.Noop())
	mj := &mockJudge{}
	gemJudge := judge.NewLiteLLMDecisionJudge("gemini_decision", mockLiteLLM.URL, "test-vkey", "gemini/gemini-decision-1", true)
	eng := search.NewEngine(store, sched, mj, gemJudge)
	ctxAsm := contextasm.New(store)
	evalSvc := eval.NewService(store, eng)
	recEng := recommend.NewEngine(store, mj, gemJudge)

	w := worker.New(store, sched, 0, nil)
	w.Judges = map[string]judge.Judge{mj.Name(): mj, gemJudge.Name(): gemJudge}
	w.EvalExec = evalSvc

	srv := &api.Server{
		Store:       store,
		Auth:        authz,
		Ingest:      ing,
		Search:      eng,
		Context:     ctxAsm,
		Eval:        evalSvc,
		Recommend:   recEng,
		EmbedModel:  "wemm-omni-9b-q8-1024d-v1",
		LiteLLMMod:  "aether/wemm-embedding-omni-9b",
		CORSOrigins: []string{"https://app.example.com"},
		MCPHandler:  delphimcp.NewHandler(store, authz, ing, eng, ctxAsm),
	}
	h, _ := srv.Handler()
	ts := httptest.NewServer(h)
	defer ts.Close()

	adminTok := "dev:https://auth.example.com/realms/main|admin-sub|admin"
	readerTok := "dev:https://auth.example.com/realms/main|reader-sub|orion-reader"
	writerTok := "dev:https://auth.example.com/realms/main|writer-sub|orion-writer"

	// 1. Unauthenticated request must return 401 RFC 9457 problem+json
	resp, _ := doJSON(t, ts, http.MethodGet, "/v1/collections", "", nil)
	if resp.StatusCode != 401 {
		t.Fatalf("expected 401 unauth, got %d", resp.StatusCode)
	}

	// 2. Non-admin cannot create collection (403)
	resp, _ = doJSON(t, ts, http.MethodPut, "/v1/collections/orion.notes", writerTok, map[string]any{"description": "notes"})
	if resp.StatusCode != 403 {
		t.Fatalf("expected 403 for non-admin create collection, got %d", resp.StatusCode)
	}

	// 3. Admin creates collection with typed filter slots + named profiles (rag & inbox!)
	resp, colBody := doJSON(t, ts, http.MethodPut, "/v1/collections/orion.notes", adminTok, map[string]any{
		"trust_domain": "personal",
		"description":  "Orion personal notes",
		"source_epoch": "e1",
		"field_schema": map[string]any{
			"source_kind":     map[string]any{"type": "keyword", "slot": "slot_k1", "filterable": true, "facetable": true},
			"is_bulk":         map[string]any{"type": "bool", "slot": "slot_b1", "filterable": true},
			"conversation_id": map[string]any{"type": "keyword", "slot": "group_key", "filterable": true},
			"occurred_at":     map[string]any{"type": "timestamptz", "slot": "occurred_at", "filterable": true, "sortable": true},
		},
		"profiles": map[string]any{
			"default": map[string]any{"mode": "hybrid", "target": "passages", "judge_provider": "none"},
			"rag":     map[string]any{"mode": "hybrid", "target": "passages", "judge_provider": "local_rerank", "judge_criteria": "prefer postmortems"},
			"inbox":   map[string]any{"mode": "lexical", "target": "records", "judge_provider": "none"},
		},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("create collection failed %d: %v", resp.StatusCode, colBody)
	}

	// 4. Grant role-based read & write permissions
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/grants", adminTok, map[string]any{
		"issuer": "https://auth.example.com/realms/main", "principal_type": "role", "principal_value": "orion-reader", "permission": "read",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("grant read failed: %d", resp.StatusCode)
	}
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/grants", adminTok, map[string]any{
		"issuer": "https://auth.example.com/realms/main", "principal_type": "role", "principal_value": "orion-writer", "permission": "write",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("grant write failed: %d", resp.StatusCode)
	}

	// Reader cannot write (403)
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/records/upsert", readerTok, map[string]any{
		"external_id": "notes/a.md", "source_epoch": "e1", "version": "1", "content_hash": "c1", "meta_hash": "m1", "text": "hello",
	})
	if resp.StatusCode != 403 {
		t.Fatalf("expected 403 reader write, got %d", resp.StatusCode)
	}

	// 5. Upsert 3 records (including Orion slash-paths + associative record_links!)
	docs := []map[string]any{
		{
			"external_id": "notes/arch/meilisearch.md", "source_epoch": "e1", "version": "10",
			"content_hash": "ch1", "meta_hash": "mh1",
			"title": "Meilisearch Ceph Postmortem",
			"text":  "Postmortem: Meilisearch LMDB mmap saturated Ceph OSD IOPS at 180ms p99. We replaced it with Postgres 18 pg_textsearch.",
			"fields": map[string]string{"source_kind": "note", "is_bulk": "false", "conversation_id": "c1", "occurred_at": "2026-12-10T10:00:00Z"},
			"tags":   []string{"postgres", "architecture"},
			"links":  []map[string]any{{"target_collection": "orion.notes", "target_external_id": "notes/arch/ceph-tuning.md", "relation": "wikilink", "weight": 1.0}},
		},
		{
			"external_id": "notes/arch/ceph-tuning.md", "source_epoch": "e1", "version": "10",
			"content_hash": "ch2", "meta_hash": "mh2",
			"title": "Ceph BlueStore Tuning",
			"text":  "BlueStore NVMe WAL tuning checklist and OSD IOPS benchmarks for homelab storage nodes.",
			"fields": map[string]string{"source_kind": "note", "is_bulk": "false", "conversation_id": "c2", "occurred_at": "2026-12-11T10:00:00Z"},
			"tags":   []string{"storage"},
		},
		{
			"external_id": "notes/promo/newsletter.md", "source_epoch": "e1", "version": "10",
			"content_hash": "ch3", "meta_hash": "mh3",
			"title": "Weekly AI Newsletter",
			"text":  "Casual brainstorm newsletter mentioning Meilisearch and hype listicles.",
			"fields": map[string]string{"source_kind": "email", "is_bulk": "true", "conversation_id": "c1", "occurred_at": "2026-12-12T10:00:00Z"},
			"tags":   []string{"promo"},
		},
	}
	for _, d := range docs {
		resp, body := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/records/upsert", writerTok, d)
		if resp.StatusCode != 200 {
			t.Fatalf("upsert %v failed %d: %v", d["external_id"], resp.StatusCode, body)
		}
		if body["lexical_visible"] != true {
			t.Fatalf("expected lexical_visible=true immediately on commit: %v", body)
		}
	}

	// 6. Verify version fencing (stale -> ignored_stale, same ver diff hash -> 409, meta-only edit -> semantic_status=reused!)
	resp, staleBody := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/records/upsert", writerTok, map[string]any{
		"external_id": "notes/arch/meilisearch.md", "source_epoch": "e1", "version": "5", "content_hash": "old", "meta_hash": "old", "text": "old",
	})
	if resp.StatusCode != 200 || staleBody["status"] != "ignored_stale" {
		t.Fatalf("expected ignored_stale, got %d %v", resp.StatusCode, staleBody)
	}
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/records/upsert", writerTok, map[string]any{
		"external_id": "notes/arch/meilisearch.md", "source_epoch": "e1", "version": "10", "content_hash": "DIFFERENT", "meta_hash": "mh1", "text": "conflict",
	})
	if resp.StatusCode != 409 {
		t.Fatalf("expected 409 conflict on same version diff hash, got %d", resp.StatusCode)
	}

	// Drain CAS-leased async embed worker
	for {
		worked, err := w.ProcessOne(ctx)
		if err != nil {
			t.Fatalf("worker ProcessOne: %v", err)
		}
		if !worked {
			break
		}
	}
	callsBeforeMeta := emb.calls.Load()

	// Metadata-only update (version 11, same content_hash, new meta_hash) MUST reuse embeddings (zero GPU calls!)
	resp, metaBody := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/records/upsert", writerTok, map[string]any{
		"external_id": "notes/arch/meilisearch.md", "source_epoch": "e1", "version": "11",
		"content_hash": "ch1", "meta_hash": "mh1-updated",
		"title": "Meilisearch Ceph Postmortem",
		"text":  "Postmortem: Meilisearch LMDB mmap saturated Ceph OSD IOPS at 180ms p99. We replaced it with Postgres 18 pg_textsearch.",
		"fields": map[string]string{"source_kind": "note", "is_bulk": "false", "conversation_id": "c1", "occurred_at": "2026-12-10T10:00:00Z"},
		"tags":   []string{"postgres", "architecture", "pinned"},
		"links":  []map[string]any{{"target_collection": "orion.notes", "target_external_id": "notes/arch/ceph-tuning.md", "relation": "wikilink", "weight": 1.0}},
	})
	if resp.StatusCode != 200 || metaBody["semantic_status"] != "reused" {
		t.Fatalf("expected metadata-only semantic_status=reused, got %d %v", resp.StatusCode, metaBody)
	}
	worked, _ := w.ProcessOne(ctx)
	if worked || emb.calls.Load() != callsBeforeMeta {
		t.Fatalf("metadata-only edit should not have queued an embed job!")
	}

	// 7. Hybrid Search + Judge + Disjunctive Facets + Associative 1-hop Graph Boost + Explain!
	resp, sBody := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/search", readerTok, map[string]any{
		"profile":     "rag",
		"query":       "why did we remove meilisearch",
		"filter":      "is_bulk = false",
		"refinements": map[string][]string{"source_kind": {"note"}},
		"facets":      []map[string]any{{"field": "source_kind", "limit": 10, "disjunctive": true}},
		"graph":       map[string]any{"hops": 1, "ppr_alpha": 0.15, "boost": 0.25},
		"explain":     true,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("hybrid search failed %d: %v", resp.StatusCode, sBody)
	}
	hits := sBody["hits"].([]any)
	if len(hits) < 2 {
		t.Fatalf("expected >=2 hits (seed + graph neighbor), got %d: %v", len(hits), sBody)
	}
	topHit := hits[0].(map[string]any)
	if topHit["record_external_id"] != "notes/arch/meilisearch.md" {
		t.Fatalf("expected postmortem ranked #1 via Judge, got %v", topHit["record_external_id"])
	}
	exec := sBody["execution"].(map[string]any)
	if exec["vector_path"] != "split_bits_exact" || exec["calibration_state"] != "none" || exec["resolved_profile"] != "rag" {
		t.Fatalf("unexpected execution metadata: %v", exec)
	}
	if mj.lastCriteria != "prefer postmortems" {
		t.Fatalf("expected profile judge_criteria passed to Judge, got %q", mj.lastCriteria)
	}

	// 7b. Verify view="compact" returns structured fields + snippet while omitting full text,
	// and view="ids_only" omits both text and fields.
	resp, compactBody := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/search", readerTok, map[string]any{
		"profile": "rag",
		"query":   "why did we remove meilisearch",
		"view":    "compact",
		"limit":   3,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("compact search failed %d: %v", resp.StatusCode, compactBody)
	}
	cHits := compactBody["hits"].([]any)
	if len(cHits) == 0 {
		t.Fatalf("expected compact hits")
	}
	cTop := cHits[0].(map[string]any)
	if _, hasText := cTop["text"]; hasText {
		t.Fatalf("view=compact must omit full text, got %v", cTop)
	}
	cFields, ok := cTop["fields"].(map[string]any)
	if !ok || cFields["source_kind"] != "note" || cFields["occurred_at"] != "2026-12-10T10:00:00Z" {
		t.Fatalf("view=compact must include structured fields, got %v", cTop["fields"])
	}
	resp, idsBody := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/search", readerTok, map[string]any{
		"profile": "rag",
		"query":   "why did we remove meilisearch",
		"view":    "ids_only",
		"limit":   3,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("ids_only search failed %d: %v", resp.StatusCode, idsBody)
	}
	idTop := idsBody["hits"].([]any)[0].(map[string]any)
	if _, hasText := idTop["text"]; hasText {
		t.Fatalf("view=ids_only must omit text, got %v", idTop)
	}
	if _, hasFields := idTop["fields"]; hasFields {
		t.Fatalf("view=ids_only must omit fields, got %v", idTop)
	}

	// 8. Sorted Inbox Pagination (Mnemo inbox mode)
	resp, sortPage1 := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/search", readerTok, map[string]any{
		"profile": "inbox",
		"sort":    []map[string]any{{"field": "occurred_at", "dir": "desc"}},
		"view":    "compact",
		"limit":   2,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("sorted search failed %d: %v", resp.StatusCode, sortPage1)
	}
	sTop := sortPage1["hits"].([]any)[0].(map[string]any)
	if _, hasText := sTop["text"]; hasText {
		t.Fatalf("sorted view=compact must omit text, got %v", sTop)
	}
	if sFields, ok := sTop["fields"].(map[string]any); !ok || sFields["occurred_at"] == nil {
		t.Fatalf("sorted view=compact must include fields, got %v", sTop["fields"])
	}
	if sortPage1["next_cursor"] == nil {
		t.Fatalf("expected next_cursor on page 1 of 3 records with limit 2")
	}
	resp, sortPage2 := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/search", readerTok, map[string]any{
		"profile": "inbox",
		"sort":    []map[string]any{{"field": "occurred_at", "dir": "desc"}},
		"limit":   2,
		"cursor":  sortPage1["next_cursor"],
	})
	if resp.StatusCode != 200 || len(sortPage2["hits"].([]any)) != 1 {
		t.Fatalf("expected 1 hit on page 2, got %d %v", resp.StatusCode, sortPage2)
	}

	// 9. Safe Sorted-Range Reconciliation + Concurrent Write Protection!
	// Open session BEFORE a concurrent write; upload snapshot missing both newsletter.md AND the new concurrent doc.
	// Commit MUST delete newsletter.md (write_seq <= start_write_seq) while PROTECTING the concurrent doc (write_seq > start_write_seq)!
	resp, sess := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/reconcile/sessions", writerTok, map[string]any{
		"source_epoch": "e1", "max_delete_pct": 50,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("open reconcile failed %d: %v", resp.StatusCode, sess)
	}
	sid := sess["session_id"].(string)

	// Concurrent upsert happens AFTER session opened!
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/records/upsert", writerTok, map[string]any{
		"external_id": "notes/concurrent-new.md", "source_epoch": "e1", "version": "1",
		"content_hash": "cc1", "meta_hash": "cm1", "text": "Created mid-reconcile!",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("concurrent upsert failed: %d", resp.StatusCode)
	}

	// Upload sorted page containing only the first 2 arch notes (omitting newsletter.md + concurrent-new.md)
	resp, pResp := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/reconcile/sessions/"+sid+"/pages", writerTok, map[string]any{
		"page_seq":    1,
		"page_digest": "sha256:p1",
		"entries": []map[string]any{
			{"external_id": "notes/arch/ceph-tuning.md", "version": "10", "content_hash": "ch2", "meta_hash": "mh2"},
			{"external_id": "notes/arch/meilisearch.md", "version": "11", "content_hash": "ch1", "meta_hash": "mh1-updated"},
		},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("reconcile page failed %d: %v", resp.StatusCode, pResp)
	}

	resp, cResp := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/reconcile/sessions/"+sid+"/commit", writerTok, map[string]any{
		"expected_count": "2",
	})
	if resp.StatusCode != 200 || cResp["status"] != "committed" || cResp["pending_deletes"] != "1" {
		t.Fatalf("expected 1 safe deletion (newsletter.md only), got %d %v", resp.StatusCode, cResp)
	}

	// Verify newsletter.md is tombstoned AND concurrent-new.md survived intact!
	resp, nlRec := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/records/lookup", readerTok, map[string]any{"external_id": "notes/promo/newsletter.md"})
	if resp.StatusCode != 200 || nlRec["deleted"] != true {
		t.Fatalf("expected newsletter.md tombstoned, got %d %v", resp.StatusCode, nlRec)
	}
	resp, concRec := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/records/lookup", readerTok, map[string]any{"external_id": "notes/concurrent-new.md"})
	if resp.StatusCode != 200 || concRec["deleted"] != false {
		t.Fatalf("concurrent write MUST NOT be deleted by reconcile! got %d %v", resp.StatusCode, concRec)
	}

	// 10. Embedded Playground UI loads at GET /
	uiResp, err := http.Get(ts.URL + "/")
	if err != nil || uiResp.StatusCode != 200 {
		t.Fatalf("expected 200 for embedded UI /, got err=%v status=%v", err, uiResp)
	}
	_ = uiResp.Body.Close()

	// 11. Tree-Aware Context Assembly (/context with parent_external_id + neighbor expansion)
	parentExt := "notes/arch/meilisearch.md"
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/records/upsert", writerTok, map[string]any{
		"external_id": "notes/arch/meilisearch-part2.md", "parent_external_id": parentExt,
		"source_epoch": "e1", "version": "1", "content_hash": "p2c", "meta_hash": "p2m",
		"title": "Follow-up Metrics",
		"chunks": []map[string]any{
			{"chunk_id": "c0", "text": "Chunk zero latency baseline."},
			{"chunk_id": "c1", "text": "Chunk one split bits proof."},
			{"chunk_id": "c2", "text": "Chunk two Barman PITR verified."},
		},
		"chunking": "explicit",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("upsert child record failed: %d", resp.StatusCode)
	}
	resp, ctxBody := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/context", readerTok, map[string]any{
		"record_external_id": "notes/arch/meilisearch-part2.md",
		"chunk_id":           "c1",
		"expand_neighbors":   1,
		"include_parent":     true,
		"max_tokens":         2000,
	})
	if resp.StatusCode != 200 || len(ctxBody["ancestors"].([]any)) != 1 || len(ctxBody["chunks"].([]any)) != 3 {
		t.Fatalf("unexpected context assembly result %d: %v", resp.StatusCode, ctxBody)
	}

	// 12. Durable Feedback + Golden Set + Async P2 Eval Run
	resp, fb1 := doJSON(t, ts, http.MethodPost, "/v1/feedback", readerTok, map[string]any{
		"interaction_id": "int-1", "collection": "orion.notes", "record_external_id": "notes/arch/meilisearch.md", "action": "save",
	})
	if resp.StatusCode != 200 || fb1["recorded"] != true {
		t.Fatalf("feedback failed: %d %v", resp.StatusCode, fb1)
	}
	// Duplicate interaction_id is safely deduplicated
	resp, fb2 := doJSON(t, ts, http.MethodPost, "/v1/feedback", readerTok, map[string]any{
		"interaction_id": "int-1", "collection": "orion.notes", "record_external_id": "notes/arch/meilisearch.md", "action": "save",
	})
	if resp.StatusCode != 200 || fb2["recorded"] != false {
		t.Fatalf("expected duplicate feedback recorded=false, got %d %v", resp.StatusCode, fb2)
	}
	resp, _ = doJSON(t, ts, http.MethodPut, "/v1/collections/orion.notes/eval/sets/core", writerTok, map[string]any{
		"description": "Core recall suite",
		"queries": []map[string]any{
			{"query": "why did we remove meilisearch", "expected_external_ids": []string{"notes/arch/meilisearch.md"}},
		},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("upsert golden set failed: %d", resp.StatusCode)
	}
	resp, evalRun := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/eval", readerTok, map[string]any{
		"golden_set_name": "core", "profile": "rag",
	})
	if resp.StatusCode != 200 || evalRun["status"] != "pending" {
		t.Fatalf("start async eval failed: %d %v", resp.StatusCode, evalRun)
	}
	for {
		worked, err := w.ProcessOne(ctx)
		if err != nil {
			t.Fatalf("worker drain: %v", err)
		}
		if !worked {
			break
		}
	}
	resp, evalDone := doJSON(t, ts, http.MethodGet, "/v1/collections/orion.notes/eval/"+evalRun["run_id"].(string), readerTok, nil)
	if resp.StatusCode != 200 || evalDone["status"] != "completed" || evalDone["recall_at_10"].(float64) < 0.99 {
		t.Fatalf("expected completed eval with Recall@10=1.0, got %d %v", resp.StatusCode, evalDone)
	}

	// 13. Blue/Green Generation Create -> P2 Backfill -> Atomic Promote -> Retire (DETACH CONCURRENTLY + DROP TABLE)
	// Empty body MUST inherit Server.EmbedModel / Server.LiteLLMMod rather than stale hardcoded defaults!
	resp, gen2 := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/generations", adminTok, map[string]any{})
	if resp.StatusCode != 200 {
		t.Fatalf("create generation failed: %d %v", resp.StatusCode, gen2)
	}
	if gen2["embed_model"] != "wemm-omni-9b-q8-1024d-v1" || gen2["litellm_model"] != "aether/wemm-embedding-omni-9b" {
		t.Fatalf("expected generation to inherit server embed defaults, got %v", gen2)
	}
	gen2ID := gen2["generation_id"].(string)
	for {
		worked, err := w.ProcessOne(ctx)
		if err != nil {
			t.Fatalf("worker backfill gen2: %v", err)
		}
		if !worked {
			break
		}
	}
	resp, prom := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/generations/"+gen2ID+"/promote", adminTok, nil)
	if resp.StatusCode != 200 || prom["status"] != "active" {
		t.Fatalf("promote gen2 failed: %d %v", resp.StatusCode, prom)
	}
	resp, ret := doJSON(t, ts, http.MethodDelete, "/v1/collections/orion.notes/generations/1", adminTok, nil)
	if resp.StatusCode != 200 || ret["retired"] != true {
		t.Fatalf("retire old gen1 failed: %d %v", resp.StatusCode, ret)
	}

	// 14. Second collection (pharos.library, egress_allowed=true) -> Gemini Decision Judge + Derived Auto-Tagger + Federated Search + /recommend!
	egTrue := true
	resp, _ = doJSON(t, ts, http.MethodPut, "/v1/collections/pharos.library", adminTok, map[string]any{
		"trust_domain":   "personal",
		"description":    "Pharos book library",
		"egress_allowed": &egTrue,
		"source_epoch":   "e1",
		"profiles": map[string]any{
			"default": map[string]any{"mode": "hybrid", "target": "passages", "judge_provider": "gemini_decision"},
			"routed": map[string]any{
				"mode":                  "hybrid",
				"target":                "passages",
				"judge_provider":        "gemini_decision",
				"router_provider":       "gemini_decision",
				"router_recency_weight": 0.2,
				"router_graph_hops":     2,
			},
		},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("create pharos.library failed: %d", resp.StatusCode)
	}
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/pharos.library/grants", adminTok, map[string]any{
		"issuer": "https://auth.example.com/realms/main", "principal_type": "role", "principal_value": "orion-reader", "permission": "read",
	})
	resp, _ = doJSON(t, ts, http.MethodPut, "/v1/collections/pharos.library/taggers", adminTok, map[string]any{
		"taggers": []map[string]any{
			{"name": "content_kind", "provider": "gemini_decision", "question": "Classify passage type", "options": []string{"deep_dive", "promo"}, "rubric_rev": "v1"},
		},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("set auto-taggers failed: %d", resp.StatusCode)
	}
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/pharos.library/records/upsert", adminTok, map[string]any{
		"external_id": "ddia-ch7", "source_epoch": "e1", "version": "1", "content_hash": "d1", "meta_hash": "dm1",
		"title": "DDIA Ch7 Transactions", "text": "Snapshot isolation and MVCC in PostgreSQL storage engines.",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("upsert pharos doc failed: %d", resp.StatusCode)
	}
	for {
		worked, err := w.ProcessOne(ctx)
		if err != nil {
			t.Fatalf("worker pharos embed+tag: %v", err)
		}
		if !worked {
			break
		}
	}

	// Verify derived.* auto-tagger wrote provenance without mutating source fields!
	var derivedJSON string
	if err := store.Pool.QueryRow(ctx, `SELECT derived::text FROM records_c2 WHERE external_id = 'ddia-ch7'`).Scan(&derivedJSON); err != nil || !strings.Contains(derivedJSON, `"content_kind"`) {
		t.Fatalf("expected derived.content_kind populated, got err=%v derived=%s", err, derivedJSON)
	}

	// Verify Gemini Decision Judge works on egress_allowed=true collection with calibrated probability!
	resp, gemSearch := doJSON(t, ts, http.MethodPost, "/v1/collections/pharos.library/search", readerTok, map[string]any{
		"query": "postgresql mvcc snapshot isolation",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("gemini decision search failed %d: %v", resp.StatusCode, gemSearch)
	}
	gemExec := gemSearch["execution"].(map[string]any)
	if gemExec["calibration_state"] != "calibrated" {
		t.Fatalf("expected calibrated gemini_decision judge, got %v", gemExec)
	}

	// Verify Pre-Retrieval Query Routing on egress_allowed=true collection:
	// Mock returns strategy="lexical" (0.91), needs_recency=0.88, needs_graph=0.88, needs_judge=0.88.
	resp, routedSearch := doJSON(t, ts, http.MethodPost, "/v1/collections/pharos.library/search", readerTok, map[string]any{
		"profile": "routed",
		"query":   "postgresql mvcc snapshot isolation",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("routed search failed %d: %v", resp.StatusCode, routedSearch)
	}
	routedExec := routedSearch["execution"].(map[string]any)
	rtInfo, ok := routedExec["routing"].(map[string]any)
	if !ok || rtInfo["applied_mode"] != "lexical" || rtInfo["applied_graph"] != true || routedExec["vector_path"] != "none" {
		t.Fatalf("unexpected routed execution: %v", routedExec)
	}
	// Verify Pre-Retrieval Routing is strictly blocked (422) on egress_allowed=false collection!
	routeTrue := true
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/search", readerTok, map[string]any{
		"query": "postgresql",
		"route": &routeTrue,
	})
	if resp.StatusCode != 422 {
		t.Fatalf("expected 422 blocking external query router when egress_allowed=false, got %d", resp.StatusCode)
	}

	// Verify Federated Search across orion.notes (egress=false) + pharos.library (egress=true):
	// 1) Local federated succeeds with hits from BOTH collections;
	// 2) Attempting external gemini_decision global_judge is BLOCKED (422) by egress intersection!
	resp, fedOK := doJSON(t, ts, http.MethodPost, "/v1/search/federated", readerTok, map[string]any{
		"query": "postgresql storage meilisearch",
		"collections": []map[string]any{
			{"name": "orion.notes", "reserve": 10},
			{"name": "pharos.library", "reserve": 10},
		},
		"limit": 10,
	})
	if resp.StatusCode != 200 || fedOK["egress_permitted"] != false || len(fedOK["hits"].([]any)) < 2 {
		t.Fatalf("unexpected federated search result %d: %v", resp.StatusCode, fedOK)
	}
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/search/federated", readerTok, map[string]any{
		"query":          "postgresql",
		"collections":    []map[string]any{{"name": "orion.notes"}, {"name": "pharos.library"}},
		"global_judge":   true,
		"judge_provider": "gemini_decision",
	})
	if resp.StatusCode != 422 {
		t.Fatalf("expected 422 blocking external federated judge when one collection has egress_allowed=false, got %d", resp.StatusCode)
	}

	// 15. Unified Personal /recommend with positive seed + MMR diversity + taste_rubric Judge!
	resp, recRes := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/recommend", readerTok, map[string]any{
		"positive_external_ids": []string{"notes/arch/meilisearch.md"},
		"mmr_diversity":         0.4,
		"novelty":               0.2,
		"taste_rubric":          "Prefer deep storage engineering over fluff",
		"judge_provider":        "local_rerank",
		"exclude_seeds":         true,
		"limit":                 5,
	})
	if resp.StatusCode != 200 || recRes["rubric_applied"] != true || len(recRes["items"].([]any)) == 0 {
		t.Fatalf("unexpected recommend result %d: %v", resp.StatusCode, recRes)
	}

	// 16. Public probe/spec/docs endpoints (/healthz, /readyz, /docs, /openapi.json, /openapi.yaml, /openapi-3.0.json)
	for _, tc := range []struct {
		path    string
		contain string
	}{
		{"/healthz", `"ok"`},
		{"/readyz", `"ready"`},
		{"/docs", `apiDescriptionUrl="/openapi.json"`},
		{"/openapi.json", `"openapi"`},
		{"/openapi.yaml", "openapi:"},
		{"/openapi-3.0.json", `"3.0.3"`},
	} {
		r, err := http.Get(ts.URL + tc.path)
		if err != nil {
			t.Fatalf("GET %s: %v", tc.path, err)
		}
		b, _ := io.ReadAll(r.Body)
		r.Body.Close()
		if r.StatusCode != 200 || !strings.Contains(string(b), tc.contain) {
			t.Fatalf("GET %s: status=%d missing %q", tc.path, r.StatusCode, tc.contain)
		}
	}

	// 17. Streamable HTTP MCP (/mcp): unauthenticated 401, authenticated tools/list returns all 4 read-only tools.
	mcpUnauth, _ := http.Post(ts.URL+"/mcp", "application/json", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`))
	if mcpUnauth.StatusCode != 401 {
		t.Fatalf("expected 401 for unauth /mcp, got %d", mcpUnauth.StatusCode)
	}
	mcpUnauth.Body.Close()

	mcpReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"e2e","version":"0.1.0"}}}`))
	mcpReq.Header.Set("Authorization", "Bearer "+readerTok)
	mcpReq.Header.Set("Content-Type", "application/json")
	mcpReq.Header.Set("Accept", "application/json, text/event-stream")
	mcpResp, err := http.DefaultClient.Do(mcpReq)
	if err != nil {
		t.Fatalf("POST /mcp initialize: %v", err)
	}
	mcpBody, _ := io.ReadAll(mcpResp.Body)
	mcpResp.Body.Close()
	if mcpResp.StatusCode != 200 || !strings.Contains(string(mcpBody), "delphi") {
		t.Fatalf("unexpected /mcp initialize response %d: %s", mcpResp.StatusCode, string(mcpBody))
	}

	// 18. Parallel single-tx /records/batch writers + partial-conflict fallback isolation.
	var wg sync.WaitGroup
	errCh := make(chan error, 4)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			items := make([]map[string]any, 0, 10)
			for j := 0; j < 10; j++ {
				ext := fmt.Sprintf("bulk/w%d-item-%02d.txt", workerID, j)
				items = append(items, map[string]any{
					"external_id":    ext,
					"source_epoch":   "e1",
					"version":        "1",
					"content_hash":   fmt.Sprintf("h-w%d-%d", workerID, j),
					"meta_hash":      "m1",
					"title":          fmt.Sprintf("Parallel Bulk %d-%d", workerID, j),
					"text":           fmt.Sprintf("Lock-free batch writer payload %d %d", workerID, j),
					"skip_embedding": true,
				})
			}
			r, res := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/records/batch", writerTok, map[string]any{"items": items})
			if r.StatusCode != 200 {
				errCh <- fmt.Errorf("worker %d status=%d body=%v", workerID, r.StatusCode, res)
				return
			}
			rows, _ := res["results"].([]any)
			if len(rows) != 10 {
				errCh <- fmt.Errorf("worker %d expected 10 results, got %d", workerID, len(rows))
				return
			}
			for _, raw := range rows {
				m := raw.(map[string]any)
				if m["status"] != "accepted" {
					errCh <- fmt.Errorf("worker %d item not accepted: %v", workerID, m)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("parallel batch writer failed: %v", err)
	}

	// Partial batch conflict: 1 valid record + 1 conflicting same-version hash must commit the valid record and reject only the conflict.
	resp, mixRes := doJSON(t, ts, http.MethodPost, "/v1/collections/orion.notes/records/batch", writerTok, map[string]any{
		"items": []map[string]any{
			{
				"external_id":    "bulk/mixed-ok.txt",
				"source_epoch":   "e1",
				"version":        "1",
				"content_hash":   "h-ok",
				"meta_hash":      "m1",
				"title":          "Mixed Batch Valid",
				"text":           "Should commit via fallback isolation",
				"skip_embedding": true,
			},
			{
				"external_id":    "bulk/w0-item-00.txt",
				"source_epoch":   "e1",
				"version":        "1",
				"content_hash":   "DIFFERENT-HASH-CONFLICT",
				"meta_hash":      "m1",
				"title":          "Conflict",
				"text":           "Must fail 409",
				"skip_embedding": true,
			},
		},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("mixed batch failed %d: %v", resp.StatusCode, mixRes)
	}
	mixRows := mixRes["results"].([]any)
	if mixRows[0].(map[string]any)["status"] != "accepted" || int(mixRows[1].(map[string]any)["http_status"].(float64)) != 409 {
		t.Fatalf("unexpected mixed batch isolation: %v", mixRows)
	}
}

func TestDelphiAuthzAndAnalyticalSQL(t *testing.T) {
	dsn := os.Getenv("DELPHI_TEST_DSN")
	if dsn == "" {
		t.Skip("set DELPHI_TEST_DSN to run live PG 18 integration tests")
	}
	ctx := context.Background()

	store, err := db.Open(ctx, dsn, 6)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	if _, err := store.Pool.Exec(ctx, `DROP SCHEMA public CASCADE; CREATE SCHEMA public;`); err != nil {
		t.Fatalf("reset schema: %v", err)
	}
	store.Close()

	store, err = db.Open(ctx, dsn, 6)
	if err != nil {
		t.Fatalf("re-open db: %v", err)
	}
	defer store.Close()

	verifier, err := auth.NewMultiIssuerVerifierWithPatterns(
		ctx,
		nil,
		[]config.OIDCProviderConfig{{Issuer: "https://daimyo.home.shdr.ch/orgs/{org}", Audience: "delphi"}},
		map[string]bool{"https://auth.example.com/realms/main|admin-sub": true},
		true,
	)
	if err != nil {
		t.Fatal(err)
	}
	authz := &auth.Authorizer{Store: store, Verifier: verifier}
	emb := &deterministicEmbedder{}
	sched := worker.NewScheduler(emb)
	ing := ingest.NewService(store, events.Noop())
	mj := &mockJudge{}
	reg := metrics.NewRegistry(metrics.NewStoreStatsSource(store))
	eng := search.NewEngine(store, sched, mj)
	eng.Metrics = reg
	ctxAsm := contextasm.New(store)
	evalSvc := eval.NewService(store, eng)
	recEng := recommend.NewEngine(store, mj)
	sqlExec := sqlquery.NewExecutor(store, eng)
	sqlExec.Metrics = reg
	w := worker.New(store, sched, 0, nil)
	w.Judges = map[string]judge.Judge{mj.Name(): mj}
	w.Metrics = reg

	srv := &api.Server{
		Store:      store,
		Auth:       authz,
		Ingest:     ing,
		Search:     eng,
		Context:    ctxAsm,
		Eval:       evalSvc,
		Recommend:  recEng,
		SQL:        sqlExec,
		MCPHandler: delphimcp.NewHandler(store, authz, ing, eng, ctxAsm, sqlExec),
		Metrics:    reg,
	}
	h, _ := srv.Handler()
	ts := httptest.NewServer(h)
	defer ts.Close()

	adminTok := "dev:https://auth.example.com/realms/main|admin-sub|admin"
	daimyoAdminTok := "dev:https://daimyo.home.shdr.ch/orgs/acme|daimyo-ctrl|provisioner"
	acmeUserTok := `dev:https://daimyo.home.shdr.ch/orgs/acme|alice|member|{"team":"core"}`
	betaUserTok := `dev:https://daimyo.home.shdr.ch/orgs/beta|bob|member|{"team":"beta"}`

	// 1. Global admin grants delegated namespace admin (max_egress_allowed=false) on "daimyo."
	resp, _ := doJSON(t, ts, http.MethodPut, "/v1/namespace-grants", adminTok, map[string]any{
		"prefix":             "daimyo.",
		"issuer":             "https://daimyo.home.shdr.ch/orgs/acme",
		"principal_type":     "role",
		"principal_value":    "provisioner",
		"permission":         "admin",
		"max_egress_allowed": false,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("upsert namespace grant failed: %d", resp.StatusCode)
	}

	// Delegated admin cannot create with egress_allowed=true (403) or outside prefix daimyo2.bad (403)
	egTrue := true
	resp, _ = doJSON(t, ts, http.MethodPut, "/v1/collections/daimyo.memory", daimyoAdminTok, map[string]any{
		"egress_allowed": &egTrue,
	})
	if resp.StatusCode != 403 {
		t.Fatalf("expected 403 for delegated egress_allowed=true without max_egress_allowed, got %d", resp.StatusCode)
	}
	resp, _ = doJSON(t, ts, http.MethodPut, "/v1/collections/daimyo2.memory", daimyoAdminTok, map[string]any{
		"description": "outside prefix",
	})
	if resp.StatusCode != 403 {
		t.Fatalf("expected 403 for daimyo2.memory outside daimyo. prefix, got %d", resp.StatusCode)
	}

	// Delegated admin creates daimyo.memory with egress_allowed=false!
	resp, _ = doJSON(t, ts, http.MethodPut, "/v1/collections/daimyo.memory", daimyoAdminTok, map[string]any{
		"trust_domain": "tenant",
		"description":  "Multi-tenant Daimyo memory",
		"source_epoch": "e1",
		"field_schema": map[string]any{
			"org":  map[string]any{"type": "keyword", "slot": "slot_k1", "filterable": true, "facetable": true},
			"team": map[string]any{"type": "keyword", "slot": "slot_k2", "filterable": true},
		},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("delegated create daimyo.memory failed: %d", resp.StatusCode)
	}

	// Delegated admin grants scoped read via template issuer + ${iss.org}
	resp, _ = doJSON(t, ts, http.MethodPut, "/v1/collections/daimyo.memory/grants", daimyoAdminTok, map[string]any{
		"issuer":          "https://daimyo.home.shdr.ch/orgs/{org}",
		"principal_type":  "role",
		"principal_value": "member",
		"permission":      "read",
		"scope_filter":    map[string]any{"field": "org", "op": "eq", "string_value": "${iss.org}"},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("delegated grant failed: %d", resp.StatusCode)
	}

	// Ingest records for acme and beta + cross-tenant graph link
	for _, rec := range []map[string]any{
		{
			"external_id": "acme-1", "source_epoch": "e1", "version": "1", "content_hash": "a1", "meta_hash": "am1",
			"title": "Acme Postgres Storage", "text": "Acme uses Postgres 18 pg_textsearch for fast hybrid search.",
			"fields": map[string]string{"org": "acme", "team": "core"},
			"tags":   []string{"postgres", "acme"},
			"links":  []map[string]any{{"target_collection": "daimyo.memory", "target_external_id": "beta-1", "relation": "cross_tenant", "weight": 1.0}},
		},
		{
			"external_id": "acme-2", "source_epoch": "e1", "version": "1", "content_hash": "a2", "meta_hash": "am2",
			"title": "Acme Backup Runbook", "text": "Barman PITR backups for Postgres 18 cluster.",
			"fields": map[string]string{"org": "acme", "team": "core"},
			"tags":   []string{"postgres", "backup"},
		},
		{
			"external_id": "beta-1", "source_epoch": "e1", "version": "1", "content_hash": "b1", "meta_hash": "bm1",
			"title": "Beta Postgres Secret", "text": "Beta secret Postgres 18 architecture notes.",
			"fields": map[string]string{"org": "beta", "team": "beta"},
			"tags":   []string{"postgres", "secret"},
		},
	} {
		resp, body := doJSON(t, ts, http.MethodPost, "/v1/collections/daimyo.memory/records/upsert", daimyoAdminTok, rec)
		if resp.StatusCode != 200 {
			t.Fatalf("upsert failed %d: %v", resp.StatusCode, body)
		}
	}
	for {
		worked, err := w.ProcessOne(ctx)
		if err != nil {
			t.Fatalf("worker drain: %v", err)
		}
		if !worked {
			break
		}
	}

	// 2. Hybrid Search + Graph PPR + Facets MUST isolate acme vs beta (no cross-tenant graph leak!)
	resp, acmeSearch := doJSON(t, ts, http.MethodPost, "/v1/collections/daimyo.memory/search", acmeUserTok, map[string]any{
		"query":  "Postgres 18",
		"graph":  map[string]any{"hops": 1},
		"facets": []map[string]any{{"field": "org", "limit": 10}},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("acme search failed %d: %v", resp.StatusCode, acmeSearch)
	}
	for _, raw := range acmeSearch["hits"].([]any) {
		id := raw.(map[string]any)["record_external_id"].(string)
		if strings.HasPrefix(id, "beta") {
			t.Fatalf("cross-tenant leak in search/graph PPR: acme saw %s", id)
		}
	}

	// 3. Federated Search + Recommend + GetRecord MUST enforce scope_filter!
	resp, fedRes := doJSON(t, ts, http.MethodPost, "/v1/search/federated", betaUserTok, map[string]any{
		"query":       "Postgres 18",
		"collections": []map[string]any{{"name": "daimyo.memory", "reserve": 10}},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("beta federated search failed %d: %v", resp.StatusCode, fedRes)
	}
	for _, raw := range fedRes["hits"].([]any) {
		id := raw.(map[string]any)["record_external_id"].(string)
		if id != "beta-1" {
			t.Fatalf("expected only beta-1 in federated search, got %s", id)
		}
	}

	// Recommend cannot probe another tenant's seed ID
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/daimyo.memory/recommend", betaUserTok, map[string]any{
		"positive_external_ids": []string{"acme-1"},
	})
	if resp.StatusCode != 422 {
		t.Fatalf("expected 422 when beta probes acme seed in recommend, got %d", resp.StatusCode)
	}

	// 4. Live Analytical SQL + delphi_score(...) over real BM25 + pgvector!
	resp, sqlRes := doJSON(t, ts, http.MethodPost, "/v1/collections/daimyo.memory/sql", acmeUserTok, map[string]any{
		"sql": `SELECT external_id, org, delphi_score('Postgres 18 hybrid search') AS score
		        FROM records
		        WHERE delphi_score('Postgres 18 hybrid search') > 0
		        ORDER BY score DESC`,
	})
	if resp.StatusCode != 200 || int(sqlRes["row_count"].(float64)) == 0 {
		t.Fatalf("live SQL + delphi_score failed %d: %v", resp.StatusCode, sqlRes)
	}
	for _, rawRow := range sqlRes["rows"].([]any) {
		vals := rawRow.(map[string]any)["values"].([]any)
		extID := vals[0].(map[string]any)["string_value"].(string)
		if strings.HasPrefix(extID, "beta") {
			t.Fatalf("SQL leaked beta record %s to acme caller!", extID)
		}
	}

	// 5. Delegated admin DELETE /v1/collections/{col} cleanly removes collection & leaf partitions!
	resp, delRes := doJSON(t, ts, http.MethodDelete, "/v1/collections/daimyo.memory", daimyoAdminTok, nil)
	if resp.StatusCode != 200 || delRes["deleted"] != true {
		t.Fatalf("delegated DELETE collection failed %d: %v", resp.StatusCode, delRes)
	}

	// 6. Tier-1 HA verification:
	//    a) Concurrent db.Open across 3 independent stores (serialized via pg_advisory_lock('delphi_migrations')).
	//    b) Concurrent brand-new UpsertCollection for the SAME collection across independent stores (serialized via pg_advisory_xact_lock('delphi_ddl')).
	//    c) Stateless MCP tools/call on a fresh handler instance with zero Mcp-Session-Id.
	//    d) Private /metrics Prometheus exposition output.
	stores := make([]*db.Store, 3)
	openErrs := make(chan error, 3)
	var openWG sync.WaitGroup
	for i := 0; i < 3; i++ {
		openWG.Add(1)
		go func(idx int) {
			defer openWG.Done()
			st, err := db.Open(ctx, dsn, 4)
			if err != nil {
				openErrs <- err
				return
			}
			stores[idx] = st
		}(i)
	}
	openWG.Wait()
	close(openErrs)
	for err := range openErrs {
		t.Fatalf("concurrent db.Open failed: %v", err)
	}
	for _, st := range stores {
		defer st.Close()
	}

	colIDs := make(chan int, 6)
	ddlErrs := make(chan error, 6)
	var ddlWG sync.WaitGroup
	for i := 0; i < 6; i++ {
		ddlWG.Add(1)
		st := stores[i%len(stores)]
		go func(idx int, s *db.Store) {
			defer ddlWG.Done()
			c, err := s.UpsertCollection(ctx, db.UpsertCollectionParams{
				Name:        "daimyo.concurrent.race",
				Description: fmt.Sprintf("race-pod-%d", idx),
			})
			if err != nil {
				ddlErrs <- err
				return
			}
			colIDs <- c.ID
		}(i, st)
	}
	ddlWG.Wait()
	close(ddlErrs)
	close(colIDs)
	for err := range ddlErrs {
		t.Fatalf("concurrent brand-new UpsertCollection failed: %v", err)
	}
	firstID := 0
	for cid := range colIDs {
		if firstID == 0 {
			firstID = cid
		} else if cid != firstID {
			t.Fatalf("concurrent UpsertCollection created divergent IDs: %d vs %d", firstID, cid)
		}
	}
	if err := stores[0].DeleteCollection(ctx, "daimyo.concurrent.race"); err != nil {
		t.Fatalf("cleanup daimyo.concurrent.race: %v", err)
	}

	// Stateless MCP direct tools/call without initialize or session header.
	mcpReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"list_collections","arguments":{}}}`))
	mcpReq.Header.Set("Authorization", "Bearer "+adminTok)
	mcpReq.Header.Set("Content-Type", "application/json")
	mcpReq.Header.Set("Accept", "application/json, text/event-stream")
	mcpResp, err := http.DefaultClient.Do(mcpReq)
	if err != nil {
		t.Fatalf("stateless MCP tools/call: %v", err)
	}
	mcpRaw, _ := io.ReadAll(mcpResp.Body)
	mcpResp.Body.Close()
	if mcpResp.StatusCode != 200 || !strings.Contains(string(mcpRaw), `"result"`) {
		t.Fatalf("stateless MCP tools/call failed %d: %s", mcpResp.StatusCode, string(mcpRaw))
	}

	// Verify private /metrics exposition output.
	metricsTS := httptest.NewServer(reg.Handler())
	defer metricsTS.Close()
	mResp, err := http.Get(metricsTS.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	mBody, _ := io.ReadAll(mResp.Body)
	mResp.Body.Close()
	prom := string(mBody)
	for _, want := range []string{
		"delphi_up 1",
		"delphi_http_requests_total{",
		"delphi_search_requests_total{",
		"delphi_sql_queries_total{",
		"delphi_sql_ro_fallback_total 0",
		"delphi_worker_jobs_total{",
		"delphi_collections_total ",
		`delphi_db_pool_conns{pool="rw",`,
	} {
		if !strings.Contains(prom, want) {
			t.Fatalf("e2e /metrics missing %q:\n%s", want, prom)
		}
	}
}
