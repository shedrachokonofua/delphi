package e2e_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/api"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/eval"
	"github.com/shedrachokonofua/delphi/internal/events"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/judge"
	"github.com/shedrachokonofua/delphi/internal/ltr"
	delphimcp "github.com/shedrachokonofua/delphi/internal/mcp"
	"github.com/shedrachokonofua/delphi/internal/media"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/recommend"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/sqlquery"
	"github.com/shedrachokonofua/delphi/internal/worker"
)

// multimodalDeterministicEmbedder implements both worker.Embedder and worker.MultimodalEmbedder.
type multimodalDeterministicEmbedder struct {
	base            deterministicEmbedder
	multimodalCalls atomic.Int64
}

func (m *multimodalDeterministicEmbedder) Embed(ctx context.Context, model string, inputs []string) ([][]float32, error) {
	return m.base.Embed(ctx, model, inputs)
}

func (m *multimodalDeterministicEmbedder) EmbedMultimodal(ctx context.Context, model string, inputs []worker.EmbedInput) ([][]float32, error) {
	m.multimodalCalls.Add(int64(len(inputs)))
	texts := make([]string, len(inputs))
	for i, in := range inputs {
		var parts []string
		if in.Text != "" {
			parts = append(parts, in.Text)
		}
		if in.ImageDataURI != "" {
			parts = append(parts, "visual_image_signal")
		}
		if in.AudioDataURI != "" {
			parts = append(parts, "audio_waveform_signal")
		}
		texts[i] = strings.Join(parts, " ")
	}
	return m.base.Embed(ctx, model, texts)
}

// mockEnricher implements worker.Enricher for deterministic E2E vision OCR + ASR tests.
type mockEnricher struct {
	captionCalls atomic.Int64
	asrCalls     atomic.Int64
}

func (m *mockEnricher) CaptionImage(_ context.Context, _ string, _ string, _ string) (string, error) {
	m.captionCalls.Add(1)
	return "Architecture whiteboard diagram showing PostgreSQL split binary vector shards and zero HNSW memory", nil
}

func (m *mockEnricher) TranscribeAudio(_ context.Context, _ string, _ string, _ []byte) (string, error) {
	m.asrCalls.Add(1)
	return "Voice memo discussing PostgreSQL write amplification mitigation and vacuum tuning", nil
}

// mockVLJudge verifies multimodal image inputs arrive on Judge.Score.
type mockVLJudge struct {
	sawQueryImage     atomic.Bool
	sawCandidateImage atomic.Bool
}

func (j *mockVLJudge) Name() string          { return "local_rerank" }
func (j *mockVLJudge) RequiresEgress() bool  { return false }
func (j *mockVLJudge) SupportsImages() bool  { return true }
func (j *mockVLJudge) Prewarm(context.Context) {}
func (j *mockVLJudge) Score(_ context.Context, req judge.ScoreRequest) (*judge.ScoreResponse, error) {
	if req.QueryImageDataURI != "" {
		j.sawQueryImage.Store(true)
	}
	scores := make(map[string]judge.ScoreItem, len(req.Candidates))
	for _, c := range req.Candidates {
		sc := 0.4
		if c.ImageDataURI != "" {
			j.sawCandidateImage.Store(true)
			sc = 0.96
		} else if strings.Contains(strings.ToLower(c.Text), "whiteboard") {
			sc = 0.85
		}
		p := sc
		scores[c.Key] = judge.ScoreItem{Key: c.Key, RawScore: sc, Prob: &p, DecisionType: "local_rerank"}
	}
	return &judge.ScoreResponse{
		Provider:         j.Name(),
		ModelRev:         "qwen3-vl-reranker-8b-mock",
		CalibrationState: "calibrated",
		JudgedCount:      len(scores),
		BudgetedCount:    len(req.Candidates),
		Scores:           scores,
		LatencyMs:        3,
	}, nil
}

func makeTestPNGBytes(t *testing.T, r, g, b uint8) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 16, 16))
	c := color.RGBA{R: r, G: g, B: b, A: 255}
	for y := 0; y < 16; y++ {
		for x := 0; x < 16; x++ {
			img.Set(x, y, c)
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestDelphiFivePillarsLivePG18(t *testing.T) {
	dsn := os.Getenv("DELPHI_TEST_DSN")
	if dsn == "" {
		t.Skip("set DELPHI_TEST_DSN to run live PG 18 integration tests")
	}
	ctx := context.Background()

	// Fresh schema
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

	pngBytes := makeTestPNGBytes(t, 40, 120, 220)
	wavBytes := []byte("RIFF\x24\x00\x00\x00WAVEfmt ")

	// Local allowlisted media server (SeaweedFS/S3 stand-in)
	mediaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/img/diagram.png", "/img/caption-only.png":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
		case "/audio/memo.wav":
			w.Header().Set("Content-Type", "audio/wav")
			_, _ = w.Write(wavBytes)
		default:
			http.NotFound(w, r)
		}
	}))
	defer mediaSrv.Close()

	verifier, err := auth.NewMultiIssuerVerifier(ctx, nil, map[string]bool{
		"https://auth.example.com/realms/main|admin-sub": true,
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	authz := &auth.Authorizer{Store: store, Verifier: verifier}
	emb := &multimodalDeterministicEmbedder{}
	sched := worker.NewScheduler(emb)
	vlJudge := &mockVLJudge{}
	enricher := &mockEnricher{}
	fetcher := media.NewFetcher([]string{mediaSrv.URL}, 10*1024*1024, "")
	reg := metrics.NewRegistry(metrics.NewStoreStatsSource(store))

	ing := ingest.NewService(store, events.Noop())
	ltrSvc := ltr.NewService(store)
	eng := search.NewEngine(store, sched, vlJudge)
	eng.Metrics = reg
	eng.MediaFetcher = fetcher
	eng.LTR = ltrSvc
	ctxAsm := contextasm.New(store)
	evalSvc := eval.NewService(store, eng)
	recEng := recommend.NewEngine(store, vlJudge)
	sqlExec := sqlquery.NewExecutor(store, eng)
	sqlExec.Metrics = reg

	w := worker.New(store, sched, 0, nil)
	w.Judges = map[string]judge.Judge{vlJudge.Name(): vlJudge}
	w.EvalExec = evalSvc
	w.LTRExec = ltrSvc
	w.Enricher = enricher
	w.MediaFetcher = fetcher
	w.EnrichSem = make(chan struct{}, 2)
	w.Metrics = reg

	srv := &api.Server{
		Store:      store,
		Auth:       authz,
		Ingest:     ing,
		Search:     eng,
		Context:    ctxAsm,
		Eval:       evalSvc,
		LTR:        ltrSvc,
		Recommend:  recEng,
		SQL:        sqlExec,
		EmbedModel: "wemm-omni-9b-1024d-v1",
		LiteLLMMod: "aether/wemm-embedding-omni-9b",
		MCPHandler: delphimcp.NewHandler(store, authz, ing, eng, ctxAsm, sqlExec),
		Metrics:    reg,
	}
	h, _ := srv.Handler()
	ts := httptest.NewServer(h)
	defer ts.Close()

	adminTok := "dev:https://auth.example.com/realms/main|admin-sub|admin"
	readerTok := "dev:https://auth.example.com/realms/main|alice-sub|reader"

	drainWorker := func() {
		t.Helper()
		for i := 0; i < 200; i++ {
			worked, err := w.ProcessOne(ctx)
			if err != nil {
				t.Fatalf("worker ProcessOne: %v", err)
			}
			if !worked {
				return
			}
		}
		t.Fatalf("worker did not drain within 200 iterations")
	}

	// --- Setup collections: colA (primary multimodal + synonyms) & colB (cross-collection graph target with scope_filter) ---
	resp, _ := doJSON(t, ts, http.MethodPut, "/v1/collections/notes.alpha", adminTok, map[string]any{
		"trust_domain": "personal",
		"description":  "Five Pillars primary test corpus",
		"source_epoch": "e1",
		"field_schema": map[string]any{
			"source": map[string]any{"type": "keyword", "slot": "slot_k1", "filterable": true, "facetable": true},
			"org":    map[string]any{"type": "keyword", "slot": "slot_k2", "filterable": true},
		},
		"profiles": map[string]any{
			"default": map[string]any{"mode": "hybrid", "target": "passages", "judge_provider": "none"},
			"vl":      map[string]any{"mode": "hybrid", "target": "passages", "judge_provider": "local_rerank", "judge_max_candidates": 10},
		},
		"enrichment": map[string]any{
			"auto_caption_images":   true,
			"auto_transcribe_audio": true,
			"vision_model":          "aether/qwen3-vl-8b",
			"asr_model":             "aether/qwen3-asr",
		},
		"synonyms": map[string][]string{
			"pg": {"postgresql", "postgres"},
		},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("create notes.alpha failed: %d", resp.StatusCode)
	}
	resp, _ = doJSON(t, ts, http.MethodPut, "/v1/collections/docs.beta", adminTok, map[string]any{
		"trust_domain": "personal",
		"description":  "Cross-collection graph target",
		"source_epoch": "e1",
		"field_schema": map[string]any{
			"org": map[string]any{"type": "keyword", "slot": "slot_k1", "filterable": true},
		},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("create docs.beta failed: %d", resp.StatusCode)
	}
	// Grant reader unscoped access on notes.alpha and org='acme' scoped access on docs.beta!
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/grants", adminTok, map[string]any{
		"issuer": "https://auth.example.com/realms/main", "principal_type": "role", "principal_value": "reader", "permission": "read",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("grant notes.alpha failed: %d", resp.StatusCode)
	}
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/docs.beta/grants", adminTok, map[string]any{
		"issuer": "https://auth.example.com/realms/main", "principal_type": "role", "principal_value": "reader", "permission": "read",
		"scope_filter": map[string]any{"field": "org", "op": "eq", "string_value": "acme"},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("grant docs.beta failed: %d", resp.StatusCode)
	}

	// Upsert records in docs.beta (one visible to alice org=acme, one secret org=secret)
	for _, r := range []map[string]any{
		{
			"external_id": "beta-acme", "source_epoch": "e1", "version": "1", "content_hash": "ba1", "meta_hash": "m1",
			"title": "Acme Runbook", "text": "Connected cross-collection incident runbook for Acme.",
			"fields": map[string]string{"org": "acme"},
		},
		{
			"external_id": "beta-secret", "source_epoch": "e1", "version": "1", "content_hash": "bs1", "meta_hash": "m1",
			"title": "Secret Runbook", "text": "Top secret unrelated tenant runbook.",
			"fields": map[string]string{"org": "secret"},
		},
	} {
		resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/docs.beta/records/upsert", adminTok, r)
		if resp.StatusCode != 200 {
			t.Fatalf("upsert docs.beta %v failed: %d", r["external_id"], resp.StatusCode)
		}
	}

	// --- Upsert rich corpus in notes.alpha covering all 5 pillars ---
	caption := "Instant caption screenshot of Grafana latency panel"
	records := []map[string]any{
		{
			"external_id": "doc-multimodal", "source_epoch": "e1", "version": "1", "content_hash": "mm1", "meta_hash": "m1",
			"title": "Storage Architecture Visuals", "text": "Design overview referencing [[docs.beta:beta-acme]].",
			"fields": map[string]string{"source": "wiki", "org": "acme"},
			"tags":   []string{"architecture", "visual"},
			"links": []map[string]any{
				{"target_collection": "docs.beta", "target_external_id": "beta-acme", "relation": "references", "weight": 1.0},
				{"target_collection": "docs.beta", "target_external_id": "beta-secret", "relation": "references", "weight": 1.0},
			},
			"media": []map[string]any{
				{"media_id": "cap1", "uri": mediaSrv.URL + "/img/caption-only.png", "mime_type": "image/png", "modality": "image", "caption": &caption, "enrich": "never"},
				{"media_id": "wb1", "uri": mediaSrv.URL + "/img/diagram.png", "mime_type": "image/png", "modality": "image", "enrich": "force"},
				{"media_id": "aud1", "uri": mediaSrv.URL + "/audio/memo.wav", "mime_type": "audio/wav", "modality": "audio_segment", "enrich": "force"},
			},
		},
		{
			"external_id": "doc-lexical-1", "source_epoch": "e1", "version": "1", "content_hash": "lex1", "meta_hash": "m1",
			"title": "PostgreSQL QueryPlanner Tuning", "text": "Avoiding write amplification under high memory allocation pressure using pg_stat_statements metrics.",
			"fields": map[string]string{"source": "blog", "org": "acme"},
		},
		{
			"external_id": "doc-lexical-2", "source_epoch": "e1", "version": "1", "content_hash": "lex2", "meta_hash": "m1",
			"title": "Distant Words Note", "text": "Avoiding write amplification with memory far far far far far away from pressure; however this approach is deprecated.",
			"fields": map[string]string{"source": "blog", "org": "acme"},
		},
		{
			"external_id": "doc-chunks", "source_epoch": "e1", "version": "1", "content_hash": "chk1", "meta_hash": "m1",
			"title": "Multi-Chunk Telemetry Guide",
			"fields": map[string]string{"source": "handbook", "org": "acme"},
			"chunking": "explicit",
			"chunks": []map[string]any{
				{"chunk_id": "c0", "text": "Section zero introduces cluster networking."},
				{"chunk_id": "c1", "text": "Section one details PostgreSQL vacuum tuning for high throughput."},
				{"chunk_id": "c2", "text": "Section two concludes with alerting thresholds."},
			},
		},
	}
	for _, rec := range records {
		resp, body := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/records/upsert", adminTok, rec)
		if resp.StatusCode != 200 {
			t.Fatalf("upsert %v failed %d: %v", rec["external_id"], resp.StatusCode, body)
		}
	}

	// Populate derived.* JSONB directly on doc-lexical-1 to test Pillar 3 derived.* filtering!
	if _, err := store.Pool.Exec(ctx, `UPDATE records SET derived = '{"urgency":{"label":"high","prob":0.93},"topic":"database"}'::jsonb WHERE external_id = 'doc-lexical-1'`); err != nil {
		t.Fatalf("seed derived jsonb: %v", err)
	}

	// 1. PILLAR 1: Instant BM25 search on caller-supplied media caption BEFORE worker finishes enrich!
	resp, instCap := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/search", readerTok, map[string]any{
		"query":      "Grafana latency panel",
		"mode":       "lexical",
		"modalities": []string{"image"},
	})
	if resp.StatusCode != 200 || len(instCap["hits"].([]any)) == 0 {
		t.Fatalf("expected instant BM25 hit on image caption, got %d %v", resp.StatusCode, instCap)
	}
	firstCapHit := instCap["hits"].([]any)[0].(map[string]any)
	if firstCapHit["modality"] != "image" {
		t.Fatalf("expected modality=image, got %v", firstCapHit)
	}

	// Drain worker -> runs embed + async enrich (vision OCR + ASR) + chunk_input_hash re-embed!
	drainWorker()
	if enricher.captionCalls.Load() < 1 || enricher.asrCalls.Load() < 1 {
		t.Fatalf("expected vision caption (%d) and ASR (%d) enrich jobs to execute", enricher.captionCalls.Load(), enricher.asrCalls.Load())
	}
	if emb.multimodalCalls.Load() < 1 {
		t.Fatalf("expected EmbedMultimodal calls > 0, got %d", emb.multimodalCalls.Load())
	}

	// Search by enriched ASR transcript (modality=audio_segment) & Vision OCR (modality=image)!
	resp, asrSearch := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/search", readerTok, map[string]any{
		"query":      "voice memo vacuum tuning",
		"modalities": []string{"audio_segment"},
	})
	if resp.StatusCode != 200 || len(asrSearch["hits"].([]any)) == 0 {
		t.Fatalf("expected enriched audio_segment hit, got %d %v", resp.StatusCode, asrSearch)
	}

	// Query by image (query_media base64) + multimodal VL rerank judge!
	b64PNG := base64.StdEncoding.EncodeToString(pngBytes)
	resp, mmSearch := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/search", readerTok, map[string]any{
		"profile": "vl",
		"query":   "whiteboard architecture",
		"query_media": []map[string]any{
			{"mime_type": "image/png", "data_base64": b64PNG},
		},
		"modalities": []string{"image"},
	})
	if resp.StatusCode != 200 || len(mmSearch["hits"].([]any)) == 0 {
		t.Fatalf("expected multimodal image query hit, got %d %v", resp.StatusCode, mmSearch)
	}
	if !vlJudge.sawQueryImage.Load() || !vlJudge.sawCandidateImage.Load() {
		t.Fatalf("expected multimodal VL judge to receive query image (%v) and candidate image (%v)", vlJudge.sawQueryImage.Load(), vlJudge.sawCandidateImage.Load())
	}

	// SSRF origin guard: non-allowlisted query_media URI MUST fail with 422!
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/search", readerTok, map[string]any{
		"query_media": []map[string]any{
			{"uri": "http://169.254.169.254/latest/meta-data/", "mime_type": "image/png"},
		},
	})
	if resp.StatusCode != 422 {
		t.Fatalf("expected 422 blocking disallowed SSRF query_media origin, got %d", resp.StatusCode)
	}

	// 2. BASELINE FIX: Unsafe promotion of incomplete building generation rejected (409) unless ?force=true!
	resp, gen2 := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/generations", adminTok, map[string]any{})
	if resp.StatusCode != 200 {
		t.Fatalf("create gen2 failed: %d", resp.StatusCode)
	}
	gen2ID := gen2["generation_id"].(string)
	resp, _ = doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/generations/"+gen2ID+"/promote", adminTok, nil)
	if resp.StatusCode != 409 {
		t.Fatalf("expected 409 rejecting unsafe promotion of incomplete building generation, got %d", resp.StatusCode)
	}
	drainWorker()
	resp, promOK := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/generations/"+gen2ID+"/promote", adminTok, nil)
	if resp.StatusCode != 200 || promOK["status"] != "active" {
		t.Fatalf("expected 200 promoting completed gen2, got %d %v", resp.StatusCode, promOK)
	}

	// 3. PILLAR 2: Lexical parity — exact "phrase", NEAR/n proximity, CamelCase/snake_case, synonyms, typo/prefix!
	resp, nearRes := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/search", readerTok, map[string]any{
		"query": `"write amplification" memory NEAR/3 pressure`,
		"mode":  "lexical",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("NEAR search failed: %d %v", resp.StatusCode, nearRes)
	}
	nearHits := nearRes["hits"].([]any)
	if len(nearHits) != 1 || nearHits[0].(map[string]any)["record_external_id"] != "doc-lexical-1" {
		t.Fatalf("expected exact phrase + NEAR/3 to match ONLY doc-lexical-1, got %v", nearHits)
	}

	// Synonym expansion ("pg" -> "postgresql")
	resp, synRes := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/search", readerTok, map[string]any{
		"query": "pg QueryPlanner",
		"mode":  "lexical",
	})
	if resp.StatusCode != 200 || len(synRes["hits"].([]any)) == 0 {
		t.Fatalf("expected synonym + CamelCase hit, got %d %v", resp.StatusCode, synRes)
	}

	// Typo tolerance & Prefix autocomplete via pg_trgm
	resp, prefRes := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/search", readerTok, map[string]any{
		"query":  "Multi-Chunk",
		"mode":   "lexical",
		"prefix": true,
	})
	if resp.StatusCode != 200 || len(prefRes["hits"].([]any)) == 0 {
		t.Fatalf("expected prefix match on title, got %d %v", resp.StatusCode, prefRes)
	}

	// 4. PILLAR 3: Filterable derived.* predicates + Exhaustive Semantic SQL + media virtual table!
	resp, derRes := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/search", readerTok, map[string]any{
		"query":  "write amplification",
		"filter": "derived.urgency = 'high' AND derived.urgency.prob >= '0.8'",
	})
	if resp.StatusCode != 200 || len(derRes["hits"].([]any)) != 1 || derRes["hits"].([]any)[0].(map[string]any)["record_external_id"] != "doc-lexical-1" {
		t.Fatalf("expected derived.* filter to match ONLY doc-lexical-1, got %d %v", resp.StatusCode, derRes)
	}

	// SQL over logical `media` virtual table
	resp, mediaSQL := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/sql", readerTok, map[string]any{
		"sql": "SELECT record_external_id, modality, derived_text FROM media ORDER BY modality, chunk_id",
	})
	if resp.StatusCode != 200 || int(mediaSQL["row_count"].(float64)) < 3 || mediaSQL["exhaustive"] != true {
		t.Fatalf("expected >=3 rows from SQL media table with exhaustive=true, got %d %v", resp.StatusCode, mediaSQL)
	}

	// Semantic SQL functions: delphi_match, delphi_similar, delphi_cluster, delphi_deduplicate.
	// Each distinct macro runs a search, so a query may use at most sqlquery.MaxSearchMacros (3).
	semQueries := []string{
		`SELECT external_id,
		        delphi_similar('doc-lexical-1') AS sim,
		        delphi_cluster(2) AS cluster_id
		   FROM records
		  WHERE delphi_match('postgresql', 0.0001)
		  ORDER BY sim DESC`,
		`SELECT external_id, delphi_deduplicate(0.99) AS is_canonical
		   FROM records
		  WHERE delphi_match('postgresql', 0.0001)`,
	}
	for _, q := range semQueries {
		resp, semSQL := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/sql", readerTok, map[string]any{"sql": q})
		if resp.StatusCode != 200 || int(semSQL["row_count"].(float64)) == 0 {
			t.Fatalf("expected semantic SQL functions to return rows, got %d %v\n%s", resp.StatusCode, semSQL, q)
		}
	}
	resp, tooMany := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/sql", readerTok, map[string]any{
		"sql": `SELECT external_id, delphi_similar('doc-lexical-1') AS sim, delphi_cluster(2) AS c, delphi_deduplicate(0.99) AS d
		          FROM records WHERE delphi_match('postgresql', 0.0001)`,
	})
	if resp.StatusCode != 422 {
		t.Fatalf("expected 4 distinct semantic macros to be rejected (limit 3), got %d %v", resp.StatusCode, tooMany)
	}

	// 5. PILLAR 4: Cross-collection 2-hop PPR (enforcing scope_filter!) + inline expand + MMR/max_per_source + stance + citations!
	resp, crossRes := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/search", readerTok, map[string]any{
		"query": "Storage Architecture Visuals",
		"graph": map[string]any{"hops": 2, "cross_collection": true, "boost": 0.5},
		"limit": 10,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("cross-collection graph search failed: %d %v", resp.StatusCode, crossRes)
	}
	foundAcmeBeta, leakedSecretBeta := false, false
	for _, raw := range crossRes["hits"].([]any) {
		hm := raw.(map[string]any)
		if hm["record_external_id"] == "beta-acme" && hm["collection"] == "docs.beta" {
			foundAcmeBeta = true
			if !strings.HasPrefix(fmt.Sprint(hm["citation"]), "docs.beta:beta-acme@v1") {
				t.Fatalf("expected versioned citation for cross-collection hit, got %v", hm["citation"])
			}
		}
		if hm["record_external_id"] == "beta-secret" {
			leakedSecretBeta = true
		}
	}
	if !foundAcmeBeta || leakedSecretBeta {
		t.Fatalf("cross-collection PPR authz mismatch: foundAcmeBeta=%v leakedSecretBeta=%v hits=%v", foundAcmeBeta, leakedSecretBeta, crossRes["hits"])
	}

	// Inline expand_neighbors + MMR + max_per_source + stance!
	resp, agentRes := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/search", readerTok, map[string]any{
		"query":            "PostgreSQL vacuum tuning write amplification",
		"expand_neighbors": 1,
		"mmr_diversity":    0.4,
		"max_per_source":   1,
		"stance":           true,
		"explain":          true,
		"limit":            5,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("agent-native search failed: %d %v", resp.StatusCode, agentRes)
	}
	stanceObj, ok := agentRes["stance"].(map[string]any)
	if !ok || stanceObj["label"] == "" {
		t.Fatalf("expected stance summary on response, got %v", agentRes["stance"])
	}
	// Verify max_per_source=1 enforced (at most 1 "blog" hit) and expanded_chunks populated on doc-chunks!
	blogCount := 0
	sawExpanded := false
	for _, raw := range agentRes["hits"].([]any) {
		hm := raw.(map[string]any)
		if flds, ok := hm["fields"].(map[string]any); ok && flds["source"] == "blog" {
			blogCount++
		}
		if ecs, ok := hm["expanded_chunks"].([]any); ok && len(ecs) > 0 {
			sawExpanded = true
		}
	}
	if blogCount > 1 {
		t.Fatalf("expected max_per_source=1 to cap blog hits <= 1, got %d", blogCount)
	}
	if !sawExpanded {
		t.Fatalf("expected expand_neighbors=1 to attach expanded_chunks on multi-chunk hit, got %v", agentRes["hits"])
	}

	// Verify inferred link was extracted separately from source links!
	var inferredCnt int
	if err := store.Pool.QueryRow(ctx, `SELECT count(*) FROM record_links WHERE src_external_id = 'doc-multimodal' AND provenance = 'inferred'`).Scan(&inferredCnt); err != nil || inferredCnt < 1 {
		t.Fatalf("expected inferred link extracted from [[docs.beta:beta-acme]], got count=%d err=%v", inferredCnt, err)
	}

	// 6. PILLAR 5: Pure-Go Regularized LTR (feature log + feedback/agent cite -> train -> active scoring -> rollback)!
	// Perform a search to capture search_id and feature logs, then record agent `cite` + negative `skip` feedback.
	resp, ltrSeed := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/search", readerTok, map[string]any{
		"query": "postgresql tuning",
		"limit": 10,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("ltr seed search failed: %d", resp.StatusCode)
	}
	sid := ltrSeed["execution"].(map[string]any)["search_id"].(string)
	hits := ltrSeed["hits"].([]any)
	// A record can appear as several hits (one per chunk); a pair needs two distinct records.
	var distinct []string
	for _, raw := range hits {
		ext := raw.(map[string]any)["record_external_id"].(string)
		if !slices.Contains(distinct, ext) {
			distinct = append(distinct, ext)
		}
	}
	if len(distinct) < 2 {
		t.Fatalf("expected >=2 distinct records for LTR pair construction, got %v", distinct)
	}
	posExt, negExt := distinct[len(distinct)-1], distinct[0]

	for _, fb := range []map[string]any{
		{"interaction_id": "ltr-pos-1", "search_id": sid, "collection": "notes.alpha", "record_external_id": posExt, "action": "cite", "weight": 2.0},
		{"interaction_id": "ltr-neg-1", "search_id": sid, "collection": "notes.alpha", "record_external_id": negExt, "action": "thumbs_down", "weight": -1.5},
	} {
		resp, fbBody := doJSON(t, ts, http.MethodPost, "/v1/feedback", readerTok, fb)
		if resp.StatusCode != 200 || fbBody["recorded"] != true {
			t.Fatalf("record LTR feedback failed: %d %v", resp.StatusCode, fbBody)
		}
	}

	// Train & auto-promote LTR v1!
	resp, m1 := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/ltr/train", adminTok, map[string]any{
		"profile":      "default",
		"l2_lambda":    0.1,
		"auto_promote": true,
	})
	if resp.StatusCode != 200 || int(m1["version"].(float64)) != 1 || m1["status"] != "active" {
		t.Fatalf("expected LTR v1 trained and active, got %d %v", resp.StatusCode, m1)
	}

	// Search now runs pure-Go LTR v1 and reports execution.ltr_model_version == 1 + explain.ltr_score!
	resp, ltrRes := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/search", readerTok, map[string]any{
		"query":   "postgresql tuning",
		"explain": true,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("LTR-scored search failed: %d %v", resp.StatusCode, ltrRes)
	}
	ltrExec := ltrRes["execution"].(map[string]any)
	if ltrExec["ltr_model_version"] == nil || int(ltrExec["ltr_model_version"].(float64)) != 1 {
		t.Fatalf("expected execution.ltr_model_version=1, got %v", ltrExec)
	}
	firstLTRHit := ltrRes["hits"].([]any)[0].(map[string]any)
	if firstLTRHit["explain"].(map[string]any)["ltr_score"] == nil {
		t.Fatalf("expected explain.ltr_score populated, got %v", firstLTRHit["explain"])
	}

	// Train LTR v2 (candidate only), then test atomic promote & rollback back to v1!
	resp, m2 := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/ltr/train", adminTok, map[string]any{
		"profile":      "default",
		"auto_promote": false,
	})
	if resp.StatusCode != 200 || int(m2["version"].(float64)) != 2 {
		t.Fatalf("expected LTR v2 candidate, got %d %v", resp.StatusCode, m2)
	}
	resp, prom2 := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/ltr/models/2/promote?profile=default", adminTok, nil)
	if resp.StatusCode != 200 || int(prom2["version"].(float64)) != 2 || prom2["status"] != "active" {
		t.Fatalf("promote LTR v2 failed: %d %v", resp.StatusCode, prom2)
	}
	resp, rb1 := doJSON(t, ts, http.MethodPost, "/v1/collections/notes.alpha/ltr/models/1/promote?profile=default", adminTok, nil)
	if resp.StatusCode != 200 || int(rb1["version"].(float64)) != 1 || rb1["status"] != "active" {
		t.Fatalf("rollback LTR v1 failed: %d %v", resp.StatusCode, rb1)
	}
	resp, listM := doJSON(t, ts, http.MethodGet, "/v1/collections/notes.alpha/ltr/models", readerTok, nil)
	if resp.StatusCode != 200 || len(listM["models"].([]any)) != 2 {
		t.Fatalf("expected 2 LTR model versions listed, got %d %v", resp.StatusCode, listM)
	}
}
