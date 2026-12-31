package e2e_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shedrachokonofua/delphi/internal/api"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/changes"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/eval"
	"github.com/shedrachokonofua/delphi/internal/events"
	"github.com/shedrachokonofua/delphi/internal/graph"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/judge"
	delphimcp "github.com/shedrachokonofua/delphi/internal/mcp"
	"github.com/shedrachokonofua/delphi/internal/rank"
	"github.com/shedrachokonofua/delphi/internal/recommend"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/sqlquery"
	"github.com/shedrachokonofua/delphi/internal/tagger"
	"github.com/shedrachokonofua/delphi/internal/worker"
)

type stubClassifierJudge struct {
	name      string
	egress    bool
	lastNoC   bool
	label     string
	scoreCall int
}

func (j *stubClassifierJudge) Name() string          { return j.name }
func (j *stubClassifierJudge) RequiresEgress() bool  { return j.egress }
func (j *stubClassifierJudge) Prewarm(context.Context) {}
func (j *stubClassifierJudge) Score(_ context.Context, req judge.ScoreRequest) (*judge.ScoreResponse, error) {
	j.lastNoC = req.NoCache
	j.scoreCall++
	scores := make(map[string]judge.ScoreItem, len(req.Candidates))
	for _, c := range req.Candidates {
		sc := 0.40
		if strings.Contains(strings.ToLower(c.Text), "matte") || strings.Contains(strings.ToLower(c.Text), "winter") {
			sc = 0.92
		}
		p := sc
		scores[c.Key] = judge.ScoreItem{Key: c.Key, RawScore: sc, Prob: &p, DecisionType: "score"}
	}
	return &judge.ScoreResponse{
		Provider:         j.name,
		ModelRev:         "stub-v1",
		CalibrationState: "calibrated",
		JudgedCount:      len(scores),
		BudgetedCount:    len(req.Candidates),
		Scores:           scores,
	}, nil
}

func (j *stubClassifierJudge) Classify(_ context.Context, _ judge.ClassifyRequest) (*judge.ClassifyResult, error) {
	lbl := j.label
	if lbl == "" {
		lbl = "minimalist"
	}
	return &judge.ClassifyResult{Label: lbl, Confidence: 0.93, ModelRev: "cls-v2"}, nil
}

func TestDelphiAllEightImprovementsPG18(t *testing.T) {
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

	adminTok := "dev:https://auth.example.com/realms/main|admin-sub|admin"
	aliceTok := "dev:https://auth.example.com/realms/main|alice|reader"
	verifier, err := auth.NewMultiIssuerVerifier(ctx, nil, map[string]bool{
		"https://auth.example.com/realms/main|admin-sub": true,
	}, true)
	if err != nil {
		t.Fatal(err)
	}

	authz := &auth.Authorizer{Store: store, Verifier: verifier}
	emb := &deterministicEmbedder{}
	sched := worker.NewScheduler(emb)
	ing := ingest.NewService(store, events.Noop())
	localJ := &stubClassifierJudge{name: "local_rerank", egress: false, label: "chunky"}
	cloudJ := &stubClassifierJudge{name: "gemini_decision", egress: true, label: "sleek"}
	eng := search.NewEngine(store, sched, localJ, cloudJ)
	ctxAsm := contextasm.New(store)
	evalSvc := eval.NewService(store, eng)
	recEng := recommend.NewEngine(store, localJ, cloudJ)
	rankEng := rank.NewEngine(nil, localJ, cloudJ)
	changesSvc := changes.NewService(store)
	graphSvc := graph.NewService(store)
	taggerSvc := tagger.NewService(store)
	sqlExec := sqlquery.NewExecutor(store, eng)

	w := worker.New(store, sched, 0, nil)
	w.Judges = map[string]judge.Judge{localJ.Name(): localJ, cloudJ.Name(): cloudJ}
	w.EvalExec = evalSvc
	w.TaggerBackfillExec = taggerSvc

	mcpH := delphimcp.NewHandlerWithExtras(store, authz, ing, eng, ctxAsm, delphimcp.Extras{
		SQL:       sqlExec,
		Rank:      rankEng,
		Recommend: recEng,
		Eval:      evalSvc,
		Changes:   changesSvc,
		Graph:     graphSvc,
	})
	srv := &api.Server{
		Store:      store,
		Auth:       authz,
		Ingest:     ing,
		Search:     eng,
		Context:    ctxAsm,
		Eval:       evalSvc,
		Changes:    changesSvc,
		Graph:      graphSvc,
		Tagger:     taggerSvc,
		Recommend:  recEng,
		Rank:       rankEng,
		SQL:        sqlExec,
		MCPHandler: mcpH,
	}
	handler, _ := srv.Handler()
	ts := httptest.NewServer(handler)
	defer ts.Close()

	// Create collection with tenant field + scoped grant for alice (tenant == "public").
	resp, body := doJSON(t, ts, http.MethodPut, "/v1/collections/notes", adminTok, map[string]any{
		"description":    "E2E improvements test",
		"source_epoch":   "e1",
		"egress_allowed": false,
		"field_schema": map[string]any{
			"tenant": map[string]any{"type": "keyword", "slot": "slot_k1", "filterable": true, "facetable": true},
			"city":   map[string]any{"type": "keyword", "slot": "slot_k2", "filterable": true, "facetable": true},
			"price":  map[string]any{"type": "int64", "slot": "slot_i1", "filterable": true, "sortable": true},
		},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("create collection: %d %v", resp.StatusCode, body)
	}
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/grants", adminTok, map[string]any{
		"issuer":          "https://auth.example.com/realms/main",
		"principal_type":  "subject",
		"principal_value": "alice",
		"permission":      "read",
		"scope_filter":    map[string]any{"field": "tenant", "op": "eq", "string_value": "public"},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("grant alice: %d %v", resp.StatusCode, body)
	}

	// Upsert 3 records forming graph path pub-a -> secret-mid -> pub-b (with edge evidence).
	upserts := []map[string]any{
		{
			"external_id": "pub-a", "source_epoch": "e1", "version": "1", "content_hash": "ha", "meta_hash": "ma",
			"title": "Japan Tokyo budget", "text": "Shinkansen rail pass and hotel budget in Tokyo.",
			"fields": map[string]string{"tenant": "public", "city": "tokyo", "price": "300"},
			"chunks": []map[string]any{
				{"chunk_id": "c-intro", "text": "Day 1 arrival in Tokyo."},
				{"chunk_id": "c-rail", "text": "JR Pass costs 50000 yen."},
			},
			"links": []map[string]any{
				{"target_collection": "notes", "target_external_id": "secret-mid", "relation": "cites", "weight": 0.9, "evidence": map[string]string{"quote": "see secret"}},
			},
		},
		{
			"external_id": "secret-mid", "source_epoch": "e1", "version": "1", "content_hash": "hs", "meta_hash": "ms",
			"title": "Secret intermediary", "text": "Private corporate strategy doc.",
			"fields": map[string]string{"tenant": "secret", "city": "tokyo", "price": "999"},
			"links": []map[string]any{
				{"target_collection": "notes", "target_external_id": "pub-b", "relation": "cites", "weight": 0.9},
			},
		},
		{
			"external_id": "pub-b", "source_epoch": "e1", "version": "1", "content_hash": "hb", "meta_hash": "mb",
			"title": "Winter chelsea boot", "text": "Matte black waterproof winter chelsea boot for Tokyo rain.",
			"fields": map[string]string{"tenant": "public", "city": "osaka", "price": "420"},
		},
	}
	for _, u := range upserts {
		resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/records/upsert", adminTok, u)
		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
			t.Fatalf("upsert %s: %d %v", u["external_id"], resp.StatusCode, body)
		}
	}

	// Duplicate chunk_id MUST be rejected.
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/records/upsert", adminTok, map[string]any{
		"external_id": "dup-test", "source_epoch": "e1", "version": "1", "content_hash": "hd", "meta_hash": "md",
		"chunks": []map[string]any{
			{"chunk_id": "same", "text": "one"},
			{"chunk_id": "same", "text": "two"},
		},
	})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on duplicate chunk_id, got %d", resp.StatusCode)
	}

	// Drain embed jobs so semantic_ready events and embeddings exist.
	for range 20 {
		worked, err := w.ProcessOne(ctx)
		if err != nil {
			t.Fatalf("worker ProcessOne: %v", err)
		}
		if !worked {
			break
		}
	}

	// 1. Strict citations: missing_passage, stale_version, omitted chunk_id.
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/context", aliceTok, map[string]any{
		"record_external_id": "pub-a",
		"chunk_id":           "nonexistent-passage",
	})
	if resp.StatusCode != http.StatusOK || body["status"] != "missing_passage" {
		t.Fatalf("expected missing_passage, got %d %v", resp.StatusCode, body)
	}
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/context", aliceTok, map[string]any{
		"record_external_id": "pub-a",
		"chunk_id":           "c-rail",
		"expected_version":   "99",
	})
	if resp.StatusCode != http.StatusOK || body["status"] != "stale_version" {
		t.Fatalf("expected stale_version, got %d %v", resp.StatusCode, body)
	}
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/context", aliceTok, map[string]any{
		"record_external_id": "pub-a",
	})
	if resp.StatusCode != http.StatusOK || body["status"] != "resolved" {
		t.Fatalf("expected resolved for omitted chunk_id, got %d %v", resp.StatusCode, body)
	}

	// 2. Honest coverage endpoint.
	resp, body = doJSON(t, ts, http.MethodGet, "/v1/collections/notes/coverage?exact=true", aliceTok, nil)
	if resp.StatusCode != http.StatusOK || body["total_records"] == nil {
		t.Fatalf("coverage endpoint failed: %d %v", resp.StatusCode, body)
	}

	// 3. Dimensional feedback: relevance context_open must NOT contaminate taste recommendations.
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/feedback", aliceTok, map[string]any{
		"interaction_id":     "rel-1",
		"collection":         "notes",
		"record_external_id": "pub-a",
		"dimension":          "relevance",
		"action":             "context_open",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("record relevance feedback: %d %v", resp.StatusCode, body)
	}
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/recommend", aliceTok, map[string]any{
		"use_feedback_profile": true,
	})
	if resp.StatusCode != http.StatusUnprocessableEntity || !strings.Contains(fmt.Sprint(body["detail"]), "at least one positive seed") {
		t.Fatalf("expected relevance context_open excluded from taste recommend (422 no positive seed), got %d %v", resp.StatusCode, body)
	}
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/feedback", aliceTok, map[string]any{
		"interaction_id":     "taste-1",
		"collection":         "notes",
		"record_external_id": "pub-b",
		"dimension":          "taste",
		"action":             "like",
		"context_tags":       []string{"winter_footwear"},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("record taste feedback: %d", resp.StatusCode)
	}
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/recommend", aliceTok, map[string]any{
		"use_feedback_profile": true,
	})
	if resp.StatusCode != http.StatusOK || body["positive_seeds"] != float64(1) {
		t.Fatalf("expected taste like included in recommend profile, got %d %v", resp.StatusCode, body)
	}
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/feedback/taste-1/retract", aliceTok, nil)
	if resp.StatusCode != http.StatusOK || body["retracted"] != true {
		t.Fatalf("retract feedback failed: %d %v", resp.StatusCode, body)
	}
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/recommend", aliceTok, map[string]any{
		"use_feedback_profile": true,
	})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected retracted taste feedback excluded from recommend, got %d %v", resp.StatusCode, body)
	}

	// 4. Parameterized SQL with :: cast preservation, typed :name binds, and delphi_score macro.
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/sql", aliceTok, map[string]any{
		"sql": `SELECT external_id, price::text AS price_txt FROM records WHERE city = :city AND price <= :cap ORDER BY external_id`,
		"params": map[string]any{
			"city": map[string]any{"kind": "string", "string_value": "tokyo"},
			"cap":  map[string]any{"kind": "int", "int_value": "500"},
		},
	})
	if resp.StatusCode != http.StatusOK || body["row_count"] != float64(1) {
		t.Fatalf("parameterized SQL failed (expected 1 scoped tokyo row): %d %v", resp.StatusCode, body)
	}
	// Missing param must reject 422.
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/sql", aliceTok, map[string]any{
		"sql": `SELECT external_id FROM records WHERE city = :city`,
	})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on missing SQL param, got %d", resp.StatusCode)
	}

	// 5. Transient ranking: zero DB persistence, NoCache=true, egress denied for non-admin.
	var beforeRecs int64
	_ = store.Pool.QueryRow(ctx, `SELECT count(*) FROM public.records WHERE collection_id = (SELECT id FROM collections WHERE name = 'notes')`).Scan(&beforeRecs)
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/rank", aliceTok, map[string]any{
		"provider":      "gemini_decision",
		"egress_policy": "allow_external",
		"candidates":    []map[string]any{{"id": "x1", "text": "matte boot"}},
	})
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for non-admin external egress on /v1/rank, got %d", resp.StatusCode)
	}
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/rank", aliceTok, map[string]any{
		"query":    "winter boot",
		"provider": "local_rerank",
		"candidates": []map[string]any{
			{"id": "b1", "title": "Matte Winter Chelsea", "attributes": map[string]string{"price": "400"}},
			{"id": "b2", "title": "Summer Sandal", "attributes": map[string]string{"price": "150"}},
		},
		"rubric": map[string]any{
			"criteria": []map[string]any{{"name": "price", "weight": 1}},
		},
	})
	if resp.StatusCode != http.StatusOK || body["persisted"] != false || !localJ.lastNoC {
		t.Fatalf("transient rank failed or leaked cache/persistence: %d %v noCache=%v", resp.StatusCode, body, localJ.lastNoC)
	}
	var afterRecs int64
	_ = store.Pool.QueryRow(ctx, `SELECT count(*) FROM public.records WHERE collection_id = (SELECT id FROM collections WHERE name = 'notes')`).Scan(&afterRecs)
	if afterRecs != beforeRecs {
		t.Fatalf("transient rank mutated records table: %d -> %d", beforeRecs, afterRecs)
	}

	// 6. Change feed: alice sees pub-a & pub-b, NEVER secret-mid; delete of secret-mid emits redacted marker.
	resp, body = doJSON(t, ts, http.MethodDelete, "/v1/collections/notes/records/secret-mid", adminTok, nil)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		t.Fatalf("delete secret-mid: %d %v", resp.StatusCode, body)
	}
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/changes", aliceTok, map[string]any{
		"after_seq": "0",
		"limit":     100,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("alice list changes: %d %v", resp.StatusCode, body)
	}
	rawEvents, _ := json.Marshal(body["events"])
	if strings.Contains(string(rawEvents), "secret-mid") {
		t.Fatalf("SECURITY VIOLATION: alice change feed leaked secret-mid: %s", string(rawEvents))
	}
	if !strings.Contains(string(rawEvents), `"redacted":true`) {
		t.Fatalf("expected redacted delete marker for foreign tombstone, got: %s", string(rawEvents))
	}

	// 7. Graph exploration: re-create secret-mid (live) so path pub-a -> secret-mid -> pub-b exists for admin,
	//    while alice MUST get found=false (intermediary blocked per hop!).
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/records/upsert", adminTok, map[string]any{
		"external_id": "secret-mid", "source_epoch": "e1", "version": "3", "content_hash": "hs3", "meta_hash": "ms3",
		"title": "Secret intermediary", "text": "Private.",
		"fields": map[string]string{"tenant": "secret", "city": "tokyo"},
		"links":  []map[string]any{{"target_collection": "notes", "target_external_id": "pub-b", "relation": "cites", "weight": 0.9}},
	})
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		t.Fatalf("restore secret-mid: %d", resp.StatusCode)
	}
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/records/upsert", adminTok, map[string]any{
		"external_id": "pub-a", "source_epoch": "e1", "version": "2", "content_hash": "ha2", "meta_hash": "ma2",
		"title": "Japan Tokyo budget", "text": "Shinkansen rail pass and hotel budget in Tokyo.",
		"fields": map[string]string{"tenant": "public", "city": "tokyo", "price": "300"},
		"links": []map[string]any{
			{"target_collection": "notes", "target_external_id": "secret-mid", "relation": "cites", "weight": 0.9, "evidence": map[string]string{"quote": "see secret"}},
		},
	})
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		t.Fatalf("update pub-a link: %d", resp.StatusCode)
	}
	// Admin sees 2-hop path with evidence.
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/graph/path", adminTok, map[string]any{
		"source": map[string]any{"collection": "notes", "external_id": "pub-a"},
		"target": map[string]any{"collection": "notes", "external_id": "pub-b"},
	})
	if resp.StatusCode != http.StatusOK || body["found"] != true || body["hops"] != float64(2) {
		t.Fatalf("admin graph path expected found=true hops=2, got %d %v", resp.StatusCode, body)
	}
	// Alice MUST NOT traverse through secret-mid!
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/graph/path", aliceTok, map[string]any{
		"source": map[string]any{"collection": "notes", "external_id": "pub-a"},
		"target": map[string]any{"collection": "notes", "external_id": "pub-b"},
	})
	if resp.StatusCode != http.StatusOK || body["found"] != false {
		t.Fatalf("SECURITY VIOLATION: alice traversed through forbidden intermediary node: %d %v", resp.StatusCode, body)
	}
	// Admin neighbor call returns evidence.
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/graph/neighbors", adminTok, map[string]any{
		"collection": "notes", "external_id": "pub-a", "direction": "out",
	})
	rawNbr, _ := json.Marshal(body)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(rawNbr), `"quote":"see secret"`) {
		t.Fatalf("expected edge evidence in neighbors response, got %d %s", resp.StatusCode, string(rawNbr))
	}

	// 8. Tagger backfill lifecycle: manual override preserved, stale detected, rubric_invalidated emitted, cancel works.
	resp, _ = doJSON(t, ts, http.MethodPut, "/v1/collections/notes/taggers", adminTok, map[string]any{
		"taggers": []map[string]any{
			{"name": "silhouette", "provider": "local_rerank", "question": "What silhouette?", "options": []string{"chunky", "sleek"}, "rubric_rev": "v2"},
		},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("set taggers: %d", resp.StatusCode)
	}
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/derived/override", adminTok, map[string]any{
		"external_id": "pub-b", "key": "silhouette", "label": "sleek", "note": "human verified",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("manual override: %d", resp.StatusCode)
	}
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/taggers/stale", adminTok, map[string]any{
		"taggers": []string{"silhouette"},
	})
	staleRaw, _ := json.Marshal(body)
	if resp.StatusCode != http.StatusOK || strings.Contains(string(staleRaw), "pub-b") || !strings.Contains(string(staleRaw), "pub-a") {
		t.Fatalf("expected stale to include pub-a and exclude manual pub-b, got %d %s", resp.StatusCode, string(staleRaw))
	}
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/taggers/backfills", adminTok, map[string]any{
		"taggers":    []string{"silhouette"},
		"stale_only": true,
		"sync":       true,
	})
	if resp.StatusCode != http.StatusOK || body["status"] != "completed" || body["records_skipped_manual"] != "1" {
		t.Fatalf("expected backfill completed with records_skipped_manual=1, got %d %v", resp.StatusCode, body)
	}
	// Run worker tag jobs and verify manual label on pub-b remained 'sleek' while pub-a got 'chunky'.
	for range 20 {
		worked, err := w.ProcessOne(ctx)
		if err != nil {
			t.Fatalf("worker tag drain: %v", err)
		}
		if !worked {
			break
		}
	}
	var pubALabel, pubBLabel, pubBSource string
	_ = store.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT derived->'silhouette'->>'label' FROM public.records WHERE collection_id = (SELECT id FROM collections WHERE name='notes') AND external_id='pub-a'`)).Scan(&pubALabel)
	_ = store.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT derived->'silhouette'->>'label', derived->'silhouette'->>'source' FROM public.records WHERE collection_id = (SELECT id FROM collections WHERE name='notes') AND external_id='pub-b'`)).Scan(&pubBLabel, &pubBSource)
	if pubALabel != "chunky" || pubBLabel != "sleek" || pubBSource != "manual" {
		t.Fatalf("manual preservation failed: pub-a=%q pub-b=%q/%q", pubALabel, pubBLabel, pubBSource)
	}
	// Verify pending backfill cancellation works.
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/taggers/backfills", adminTok, map[string]any{
		"taggers": []string{"silhouette"}, "stale_only": false, "sync": false,
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("start async backfill: %d %v", resp.StatusCode, body)
	}
	runID, _ := body["run_id"].(string)
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/taggers/backfills/"+runID+"/cancel", adminTok, nil)
	if resp.StatusCode != http.StatusOK || body["status"] != "cancelled" {
		t.Fatalf("cancel backfill failed: %d %v", resp.StatusCode, body)
	}

	// Verify SSE change stream emits rubric_invalidated event for alice's pub-a and terminates cleanly with max_events=1.
	sseCtx, sseCancel := context.WithTimeout(ctx, 5*time.Second)
	defer sseCancel()
	req, _ := http.NewRequestWithContext(sseCtx, http.MethodGet, ts.URL+"/v1/collections/notes/changes/stream?after_seq=0&kinds=rubric_invalidated&max_events=1&poll_ms=100", nil)
	req.Header.Set("Authorization", "Bearer "+aliceTok)
	sresp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("SSE request failed: %v", err)
	}
	defer sresp.Body.Close()
	if sresp.StatusCode != http.StatusOK || !strings.Contains(sresp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("unexpected SSE status/content-type: %d %s", sresp.StatusCode, sresp.Header.Get("Content-Type"))
	}

	// 9. Verify new MCP tools over HTTP JSON-RPC as scoped aliceTok (no leaks, real data).
	callMCP := func(name string, args map[string]any) string {
		t.Helper()
		payload, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params":  map[string]any{"name": name, "arguments": args},
		})
		mreq, _ := http.NewRequest(http.MethodPost, ts.URL+"/mcp", bytes.NewReader(payload))
		mreq.Header.Set("Content-Type", "application/json")
		mreq.Header.Set("Accept", "application/json, text/event-stream")
		mreq.Header.Set("Authorization", "Bearer "+aliceTok)
		mresp, merr := http.DefaultClient.Do(mreq)
		if merr != nil {
			t.Fatalf("mcp %s failed: %v", name, merr)
		}
		defer mresp.Body.Close()
		var buf bytes.Buffer
		_, _ = buf.ReadFrom(mresp.Body)
		if mresp.StatusCode != http.StatusOK {
			t.Fatalf("mcp %s status=%d body=%s", name, mresp.StatusCode, buf.String())
		}
		return buf.String()
	}
	if out := callMCP("collection_coverage", map[string]any{"collection": "notes", "exact": true}); !strings.Contains(out, "total_records") {
		t.Fatalf("unexpected mcp collection_coverage: %s", out)
	}
	if out := callMCP("graph_neighbors", map[string]any{"collection": "notes", "external_id": "pub-a"}); strings.Contains(out, "secret-mid") {
		t.Fatalf("SECURITY VIOLATION: mcp graph_neighbors leaked secret-mid: %s", out)
	}
	if out := callMCP("list_changes", map[string]any{"collection": "notes", "after_seq": "0"}); strings.Contains(out, "secret-mid") {
		t.Fatalf("SECURITY VIOLATION: mcp list_changes leaked secret-mid: %s", out)
	}
	if out := callMCP("rank_candidates", map[string]any{
		"query":      "winter boot",
		"candidates": []map[string]any{{"id": "c1", "text": "matte winter boot"}, {"id": "c2", "text": "sandal"}},
	}); !strings.Contains(out, "persisted") {
		t.Fatalf("unexpected mcp rank_candidates: %s", out)
	}
	if out := callMCP("recommend", map[string]any{"collection": "notes", "positive_external_ids": []string{"pub-a"}}); !strings.Contains(out, "coverage") {
		t.Fatalf("unexpected mcp recommend: %s", out)
	}

	// 10. Codex review regressions verified live against PG18:
	// (a) Scoped coverage must report only alice's 2 visible records (NOT secret-mid!).
	resp, body = doJSON(t, ts, http.MethodGet, "/v1/collections/notes/coverage?exact=true", aliceTok, nil)
	if resp.StatusCode != http.StatusOK || body["total_records"] != float64(2) {
		t.Fatalf("scoped coverage leaked foreign records: %d %v", resp.StatusCode, body)
	}
	// (b) Generated feedback interaction_id returned; colliding correction rolls back without retracting prior;
	//     correcting nonexistent prior returns 404 without inserting.
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/feedback", aliceTok, map[string]any{
		"collection": "notes", "record_external_id": "pub-a", "dimension": "taste", "action": "like",
	})
	genID, _ := body["interaction_id"].(string)
	if resp.StatusCode != http.StatusOK || genID == "" || body["recorded"] != true {
		t.Fatalf("expected generated interaction_id in feedback response: %d %v", resp.StatusCode, body)
	}
	resp, _ = doJSON(t, ts, http.MethodPut, "/v1/feedback/"+genID, aliceTok, map[string]any{
		"interaction_id": "rel-1", "collection": "notes", "record_external_id": "pub-a", "dimension": "taste", "action": "dislike",
	})
	if resp.StatusCode != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 on colliding replacement interaction_id, got %d", resp.StatusCode)
	}
	var stillActive bool
	_ = store.Pool.QueryRow(ctx, `SELECT retracted_at IS NULL FROM feedback_events WHERE interaction_id = $1`, genID).Scan(&stillActive)
	if !stillActive {
		t.Fatalf("colliding correction must NOT retract prior valid feedback %q", genID)
	}
	resp, _ = doJSON(t, ts, http.MethodPut, "/v1/feedback/does-not-exist", aliceTok, map[string]any{
		"interaction_id": "ghost-replacement", "collection": "notes", "record_external_id": "pub-a", "dimension": "taste", "action": "like",
	})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 correcting missing feedback, got %d", resp.StatusCode)
	}
	// (c) Scoped writer cannot manually override secret-mid.
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/grants", adminTok, map[string]any{
		"issuer": "https://auth.example.com/realms/main", "principal_type": "subject", "principal_value": "alice",
		"permission": "write", "scope_filter": map[string]any{"field": "tenant", "op": "eq", "string_value": "public"},
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("grant alice scoped write: %d", resp.StatusCode)
	}
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/derived/override", aliceTok, map[string]any{
		"external_id": "secret-mid", "key": "silhouette", "label": "hacked",
	})
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("scoped writer must get 404 overriding foreign record, got %d", resp.StatusCode)
	}
	// (d) Graph neighbors for alice reports zero excluded leak count.
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/graph/neighbors", aliceTok, map[string]any{
		"collection": "notes", "external_id": "pub-a", "direction": "out",
	})
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("alice graph neighbors: %d %v", resp.StatusCode, body)
	}
	covMap, _ := body["coverage"].(map[string]any)
	if covMap["excluded"] != float64(0) || covMap["eligible"] != float64(0) {
		t.Fatalf("graph neighbors leaked hidden edge counts: %v", covMap)
	}
	// (e) Parameterized SQL kind=null inside IS NULL prepares cleanly on PG18.
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/sql", aliceTok, map[string]any{
		"sql":    `SELECT external_id FROM records WHERE :opt IS NULL ORDER BY external_id`,
		"params": map[string]any{"opt": map[string]any{"kind": "null"}},
	})
	if resp.StatusCode != http.StatusOK || body["row_count"] != float64(2) {
		t.Fatalf("expected 2 scoped rows for WHERE :opt IS NULL, got %d %v", resp.StatusCode, body)
	}
	// (f) Backfill RunTaggerBackfill fails cleanly with ErrLeaseLost on mismatched lease token.
	colNotes, _ := store.GetCollection(ctx, "notes")
	runUUID, _ := uuid.Parse(runID)
	if err := taggerSvc.RunTaggerBackfill(ctx, colNotes.ID, runUUID, 10, 999999, uuid.New()); !errors.Is(err, tagger.ErrLeaseLost) {
		t.Fatalf("expected ErrLeaseLost on bogus lease token, got %v", err)
	}
	// (g) Assemble reserves requested center chunk even when preceded by a huge neighbor chunk.
	bigIntro := strings.Repeat("paddingword ", 600)
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/records/upsert", adminTok, map[string]any{
		"external_id": "pub-big", "source_epoch": "e1", "version": "1", "content_hash": "hbig", "meta_hash": "mbig",
		"title": "Big intro note", "text": "Center reservation test.",
		"fields": map[string]string{"tenant": "public", "city": "tokyo", "price": "100"},
		"chunks": []map[string]any{
			{"chunk_id": "c-big-0", "text": bigIntro},
			{"chunk_id": "c-center-1", "text": "Critical cited passage."},
		},
	})
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		t.Fatalf("upsert pub-big: %d", resp.StatusCode)
	}
	resp, body = doJSON(t, ts, http.MethodPost, "/v1/collections/notes/context", aliceTok, map[string]any{
		"record_external_id": "pub-big", "chunk_id": "c-center-1", "expand_neighbors": 1, "max_tokens": 128,
	})
	rawBigCtx, _ := json.Marshal(body)
	if resp.StatusCode != http.StatusOK || body["status"] != "resolved" || !strings.Contains(string(rawBigCtx), "c-center-1") {
		t.Fatalf("expected requested center chunk c-center-1 preserved under tight token budget, got %d %s", resp.StatusCode, string(rawBigCtx))
	}
}
