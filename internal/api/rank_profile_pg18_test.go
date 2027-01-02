package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/shedrachokonofua/delphi/internal/api"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/eval"
	"github.com/shedrachokonofua/delphi/internal/events"
	"github.com/shedrachokonofua/delphi/internal/feedbackprofile"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/judge"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/rank"
	sqlschema "github.com/shedrachokonofua/delphi/sql"
)

type captureRankJudge struct {
	lastReq judge.ScoreRequest
}

func (c *captureRankJudge) Name() string          { return "local_rerank" }
func (c *captureRankJudge) RequiresEgress() bool  { return false }
func (c *captureRankJudge) SupportsImages() bool  { return true }
func (c *captureRankJudge) Prewarm(context.Context) {}
func (c *captureRankJudge) Score(_ context.Context, req judge.ScoreRequest) (*judge.ScoreResponse, error) {
	c.lastReq = req
	scores := make(map[string]judge.ScoreItem, len(req.Candidates))
	for _, cand := range req.Candidates {
		// Deterministic shift so an active liked profile example visibly moves ranking order.
		score := 0.45
		likedLine, dislikedLine := "", ""
		for _, ln := range strings.Split(req.Criteria, "\n") {
			if strings.HasPrefix(ln, "Liked examples:") {
				likedLine = ln
			} else if strings.HasPrefix(ln, "Disliked examples:") {
				dislikedLine = ln
			}
		}
		if strings.Contains(likedLine, "Matte Chelsea") && strings.Contains(strings.ToLower(cand.Text), "lug") {
			score = 0.92
		} else if strings.Contains(dislikedLine, "Matte Chelsea") && strings.Contains(strings.ToLower(cand.Text), "lug") {
			score = 0.12
		} else if strings.Contains(strings.ToLower(cand.Text), "glossy") {
			score = 0.70
		}
		scores[cand.Key] = judge.ScoreItem{Key: cand.Key, RawScore: score, DecisionType: "score"}
	}
	return &judge.ScoreResponse{
		Provider:         c.Name(),
		ModelRev:         "capture-v1",
		CalibrationState: "none",
		JudgedCount:      len(scores),
		BudgetedCount:    len(req.Candidates),
		Scores:           scores,
	}, nil
}

// TestRankProfileAndTypedExamplesLivePG18 verifies scoped feedback profile loading,
// opt-in ranking influence, retract/supersede/expiry invalidation, scope isolation,
// row-level visibility before evidence/revision hashing, truncation/DB-error disclosure,
// typed record_ref resolution, and zero candidate persistence against real PG 18.
func TestRankProfileAndTypedExamplesLivePG18(t *testing.T) {
	pool := startEphemeralPG(t)
	ctx := context.Background()

	_, err := pool.Exec(ctx, `
CREATE TABLE collections (
  id                 INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name               TEXT NOT NULL UNIQUE,
  trust_domain       TEXT NOT NULL DEFAULT 'personal',
  description        TEXT NOT NULL DEFAULT '',
  egress_allowed     BOOLEAN NOT NULL DEFAULT false,
  valid_time_default TEXT NOT NULL DEFAULT 'all',
  source_epoch       TEXT NOT NULL DEFAULT 'e1',
  epoch_seq          BIGINT NOT NULL DEFAULT 1,
  write_seq          BIGINT NOT NULL DEFAULT 0,
  last_reconciled_at TIMESTAMPTZ,
  reconcile_floor_version BIGINT,
  managed_by         TEXT,
  field_schema       JSONB NOT NULL DEFAULT '{}'::jsonb,
  profiles           JSONB NOT NULL DEFAULT '{}'::jsonb,
  enrichment         JSONB NOT NULL DEFAULT '{}'::jsonb,
  synonyms           JSONB NOT NULL DEFAULT '{}'::jsonb,
  storage_class      TEXT NOT NULL DEFAULT 'full',
  text_config        TEXT NOT NULL DEFAULT 'english',
  field_terms_fastupdate BOOLEAN NOT NULL DEFAULT false,
  profile_version    INT NOT NULL DEFAULT 1,
  active_generation  BIGINT,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE collection_grants (
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  issuer             TEXT NOT NULL,
  principal_type     TEXT NOT NULL CHECK (principal_type IN ('subject', 'role')),
  principal_value    TEXT NOT NULL,
  permission         TEXT NOT NULL CHECK (permission IN ('read', 'write', 'admin')),
  scope_filter       JSONB,
  PRIMARY KEY (collection_id, issuer, principal_type, principal_value, permission)
);
CREATE TABLE namespace_grants (
  prefix             TEXT NOT NULL,
  issuer             TEXT NOT NULL,
  principal_type     TEXT NOT NULL CHECK (principal_type IN ('subject', 'role')),
  principal_value    TEXT NOT NULL,
  permission         TEXT NOT NULL CHECK (permission IN ('read', 'write', 'admin')),
  max_egress_allowed BOOLEAN NOT NULL DEFAULT false,
  scope_filter       JSONB,
  PRIMARY KEY (prefix, issuer, principal_type, principal_value, permission)
);
CREATE TABLE embedding_generations (
  id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  embed_model        TEXT NOT NULL DEFAULT 'm',
  litellm_model      TEXT NOT NULL DEFAULT 'm',
  dimensions         INT NOT NULL DEFAULT 1024,
  chunker_version    TEXT NOT NULL DEFAULT 'v1',
  modalities         TEXT[] NOT NULL DEFAULT ARRAY['text'],
  status             TEXT NOT NULL DEFAULT 'active',
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  filter_index_seq   BIGINT,
  filter_index_ready_at TIMESTAMPTZ
);
CREATE TABLE records (
  collection_id      INT NOT NULL,
  id                 BIGINT GENERATED ALWAYS AS IDENTITY,
  external_id        TEXT NOT NULL,
  parent_external_id TEXT,
  epoch_seq          BIGINT NOT NULL DEFAULT 1,
  version            BIGINT NOT NULL DEFAULT 1,
  write_seq          BIGINT NOT NULL DEFAULT 1,
  content_hash       TEXT NOT NULL DEFAULT 'h',
  meta_hash          TEXT NOT NULL DEFAULT 'm',
  deleted            BOOLEAN NOT NULL DEFAULT false,
  skip_embedding     BOOLEAN NOT NULL DEFAULT false,
  current_set_id     BIGINT,
  valid_from         TIMESTAMPTZ,
  valid_until        TIMESTAMPTZ,
  group_key          TEXT,
  occurred_at        TIMESTAMPTZ,
  slot_k1            TEXT,
  slot_k2            TEXT,
  slot_k3            TEXT,
  slot_k4            TEXT,
  slot_b1            BOOLEAN,
  slot_b2            BOOLEAN,
  slot_i1            BIGINT,
  slot_i2            BIGINT,
  actor_label        TEXT,
  tags               TEXT[] NOT NULL DEFAULT '{}',
  fields             JSONB NOT NULL DEFAULT '{}'::jsonb,
  derived            JSONB NOT NULL DEFAULT '{}'::jsonb,
  media              JSONB NOT NULL DEFAULT '[]'::jsonb,
  media_modalities   TEXT[] NOT NULL DEFAULT '{}',
  title              TEXT,
  body               TEXT,
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (collection_id, id),
  UNIQUE (collection_id, external_id)
) PARTITION BY LIST (collection_id);
CREATE TABLE passage_sets (collection_id INT NOT NULL, id BIGINT GENERATED ALWAYS AS IDENTITY, record_id BIGINT NOT NULL, PRIMARY KEY (collection_id, id)) PARTITION BY LIST (collection_id);
CREATE TABLE passages (
  collection_id INT NOT NULL,
  id            BIGINT GENERATED ALWAYS AS IDENTITY,
  set_id        BIGINT NOT NULL,
  record_id     BIGINT NOT NULL,
  chunk_index   INT NOT NULL DEFAULT 0,
  chunk_id      TEXT NOT NULL DEFAULT 'c0',
  token_count   INT NOT NULL DEFAULT 10,
  chunk_text    TEXT NOT NULL DEFAULT '',
  provenance    JSONB NOT NULL DEFAULT '{}'::jsonb,
  modality      TEXT NOT NULL DEFAULT 'text',
  media_uri     TEXT,
  media_mime    TEXT,
  media_sha256  TEXT,
  derived_text  TEXT,
  locator       JSONB NOT NULL DEFAULT '{}'::jsonb,
  PRIMARY KEY (collection_id, id)
) PARTITION BY LIST (collection_id);
CREATE TABLE feedback_events (
  id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  interaction_id     TEXT NOT NULL,
  search_id          TEXT,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  record_external_id TEXT NOT NULL,
  issuer             TEXT NOT NULL,
  subject            TEXT NOT NULL,
  dimension          TEXT NOT NULL DEFAULT 'relevance' CHECK (dimension IN ('relevance','taste','intent','outcome')),
  action             TEXT NOT NULL CHECK (action IN ('impression','click','save','read','skip','dismiss','thumbs_up','thumbs_down','cite','context_open','like','dislike','consider','buy','return','wear','abandon','retract','correct')),
  polarity           SMALLINT NOT NULL DEFAULT 0 CHECK (polarity IN (-1, 0, 1)),
  position           INT,
  weight             DOUBLE PRECISION NOT NULL DEFAULT 1.0,
  context_tags       TEXT[] NOT NULL DEFAULT '{}',
  context_key        TEXT NOT NULL DEFAULT '',
  expires_at         TIMESTAMPTZ,
  supersedes_id      TEXT,
  retracted_at       TIMESTAMPTZ,
  metadata           JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (issuer, subject, interaction_id)
);`)
	if err != nil {
		t.Fatalf("bootstrap tables: %v", err)
	}
	if _, err := pool.Exec(ctx, sqlschema.Migration0010SQL+"\n"+sqlschema.Migration0012SQL); err != nil {
		t.Fatalf("apply collection migrations: %v", err)
	}

	schemaRaw, _ := json.Marshal(map[string]db.FieldDef{
		"org": {Type: "keyword", Slot: "slot_k1", Filterable: true},
	})
	var colID int
	if err := pool.QueryRow(ctx, `INSERT INTO collections(name, field_schema, active_generation) VALUES ('lab.rank', $1, 1) RETURNING id`, schemaRaw).Scan(&colID); err != nil {
		t.Fatal(err)
	}
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE records_c%d PARTITION OF records FOR VALUES IN (%d)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE passage_sets_c%d PARTITION OF passage_sets FOR VALUES IN (%d)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE passages_c%d PARTITION OF passages FOR VALUES IN (%d)`, colID, colID))

	// Seed 2 visible (acme) records and 1 hidden (beta) record.
	_, err = pool.Exec(ctx, fmt.Sprintf(`
		INSERT INTO records_c%d (collection_id, external_id, title, body, slot_k1, fields) VALUES
		($1, 'boot-liked', 'Matte Chelsea', 'Waterproof matte black leather with lug sole', 'acme', '{"finish":"matte"}'),
		($1, 'boot-other', 'Loafer Draft', 'Unlined suede loafer', 'acme', '{"finish":"suede"}'),
		($1, 'boot-secret', 'SECRET_BETA_TOKEN', 'Hidden tenant item', 'beta', '{"finish":"classified"}')`, colID), colID)
	if err != nil {
		t.Fatal(err)
	}

	store := &db.Store{Pool: pool}
	verifier, err := auth.NewMultiIssuerVerifier(ctx, nil, map[string]bool{"https://auth.example.com|admin": true}, true)
	if err != nil {
		t.Fatal(err)
	}
	authz := &auth.Authorizer{Store: store, Verifier: verifier}
	capJudge := &captureRankJudge{}
	rankEng := rank.NewEngine(nil, capJudge)
	rankEng.Store = store

	srv := &api.Server{
		Store:   store,
		Auth:    authz,
		Ingest:  ingest.NewService(store, events.Noop()),
		Eval:    eval.NewService(store, nil),
		Rank:    rankEng,
		Metrics: metrics.NewRegistry(metrics.NewStoreStatsSource(store)),
	}
	h, _ := srv.Handler()
	ts := httptest.NewServer(h)
	defer ts.Close()

	adminTok := "dev:https://auth.example.com|admin|admin"
	acmeTok := "dev:https://auth.example.com|alice|acme-reader"

	resp, grantBody := doReq(t, ts, http.MethodPut, "/v1/collections/lab.rank/grants", adminTok, map[string]any{
		"issuer":          "https://auth.example.com",
		"principal_type":  "role",
		"principal_value": "acme-reader",
		"permission":      "read",
		"scope_filter":    map[string]any{"field": "org", "op": "eq", "string_value": "acme"},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("grant lab.rank failed: %d %v", resp.StatusCode, grantBody)
	}

	cands := []map[string]any{
		{"id": "cand-glossy", "title": "Glossy Boot", "text": "glossy patent leather"},
		{"id": "cand-lug", "title": "Lug Boot", "text": "matte leather lug sole"},
	}

	// 1. Baseline stateless rank (no profile): glossy scores higher, persisted=false, zero rows written.
	resp, base := doReq(t, ts, http.MethodPost, "/v1/rank", acmeTok, map[string]any{
		"query":      "winter boots",
		"candidates": cands,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("baseline rank failed: %d %v", resp.StatusCode, base)
	}
	if base["persisted"] != false || base["items"].([]any)[0].(map[string]any)["id"] != "cand-glossy" {
		t.Fatalf("unexpected baseline rank: %v", base)
	}

	// 2. Record opt-in taste feedback (winter) + context_open relevance (must stay excluded from taste)
	//    + direct hidden-record feedback row for alice (simulates scope revoked after feedback was recorded).
	resp, _ = doReq(t, ts, http.MethodPost, "/v1/feedback", acmeTok, map[string]any{
		"interaction_id":     "fb-like-winter",
		"collection":         "lab.rank",
		"record_external_id": "boot-liked",
		"dimension":          "taste",
		"action":             "like",
		"context_key":        "winter",
		"context_tags":       []string{"boots"},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("record taste feedback failed: %d", resp.StatusCode)
	}
	_, err = pool.Exec(ctx, `
		INSERT INTO feedback_events (interaction_id, collection_id, record_external_id, issuer, subject, dimension, action, polarity, weight, context_key, context_tags)
		VALUES
		('fb-open-winter', $1, 'boot-other', 'https://auth.example.com', 'alice', 'relevance', 'context_open', 1, 1.0, 'winter', ARRAY['boots']),
		('fb-hidden-winter', $1, 'boot-secret', 'https://auth.example.com', 'alice', 'taste', 'like', 1, 2.0, 'winter', ARRAY['boots'])`,
		colID)
	if err != nil {
		t.Fatal(err)
	}

	// 3. In-scope profile ranking shifts top item to cand-lug, exposes revision + evidence, excludes hidden & context_open.
	resp, profRes := doReq(t, ts, http.MethodPost, "/v1/rank", acmeTok, map[string]any{
		"query":      "winter boots",
		"candidates": cands,
		"profile": map[string]any{
			"collection":   "lab.rank",
			"context_key":  "winter",
			"context_tags": []string{"boots"},
		},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("profile rank failed: %d %v", resp.StatusCode, profRes)
	}
	if profRes["items"].([]any)[0].(map[string]any)["id"] != "cand-lug" {
		t.Fatalf("expected opt-in profile to flip ranking to cand-lug, got %v", profRes["items"])
	}
	rev1, _ := profRes["profile_revision"].(string)
	pcov := profRes["profile_coverage"].(map[string]any)
	pevs := profRes["profile_evidence"].([]any)
	if rev1 == "" || int(pcov["applied_count"].(float64)) != 1 || int(pcov["excluded_visibility"].(float64)) != 1 || len(pevs) != 1 {
		t.Fatalf("expected 1 applied visible signal and 1 excluded_visibility, got rev=%q cov=%v ev=%v", rev1, pcov, pevs)
	}
	if strings.Contains(capJudge.lastReq.Criteria, "SECRET_BETA_TOKEN") || strings.Contains(capJudge.lastReq.Criteria, "Loafer Draft") {
		t.Fatalf("hidden or context_open record leaked into criteria: %q", capJudge.lastReq.Criteria)
	}

	// 4. Different context_key (summer) stays unaffected.
	resp, summerRes := doReq(t, ts, http.MethodPost, "/v1/rank", acmeTok, map[string]any{
		"query":      "summer boots",
		"candidates": cands,
		"profile": map[string]any{
			"collection":  "lab.rank",
			"context_key": "summer",
		},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("summer profile rank failed: %d", resp.StatusCode)
	}
	if summerRes["items"].([]any)[0].(map[string]any)["id"] != "cand-glossy" || summerRes["profile_revision"] != nil {
		t.Fatalf("expected summer scope unaffected, got %v", summerRes)
	}

	// 5. Typed record_ref for hidden item degrades without leaking SECRET_BETA_TOKEN.
	resp, refRes := doReq(t, ts, http.MethodPost, "/v1/rank", acmeTok, map[string]any{
		"query":      "boots",
		"candidates": cands,
		"preferences": map[string]any{
			"positive_examples": []map[string]any{
				{"record_ref": map[string]any{"collection": "lab.rank", "external_id": "boot-secret"}},
			},
		},
	})
	if resp.StatusCode != 200 || strings.Contains(capJudge.lastReq.Criteria, "SECRET_BETA_TOKEN") {
		t.Fatalf("hidden record_ref leaked or failed: status=%d criteria=%q", resp.StatusCode, capJudge.lastReq.Criteria)
	}

	// 6. Retracting feedback removes influence and clears revision.
	resp, _ = doReq(t, ts, http.MethodPost, "/v1/feedback/fb-like-winter/retract", acmeTok, nil)
	if resp.StatusCode != 200 {
		t.Fatalf("retract failed: %d", resp.StatusCode)
	}
	resp, afterRetract := doReq(t, ts, http.MethodPost, "/v1/rank", acmeTok, map[string]any{
		"query":      "winter boots",
		"candidates": cands,
		"profile":    map[string]any{"collection": "lab.rank", "context_key": "winter"},
	})
	if resp.StatusCode != 200 || afterRetract["items"].([]any)[0].(map[string]any)["id"] != "cand-glossy" || afterRetract["profile_revision"] != nil {
		t.Fatalf("expected retracted feedback removed, got %v", afterRetract)
	}

	// 7. Superseding and expiry remove prior signal influence.
	past := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	resp, _ = doReq(t, ts, http.MethodPost, "/v1/feedback", acmeTok, map[string]any{
		"interaction_id":     "fb-exp",
		"collection":         "lab.rank",
		"record_external_id": "boot-liked",
		"dimension":          "taste",
		"action":             "like",
		"context_key":        "fall",
		"expires_at":         past,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("expired feedback insert failed: %d", resp.StatusCode)
	}
	resp, expRes := doReq(t, ts, http.MethodPost, "/v1/rank", acmeTok, map[string]any{
		"query":      "fall boots",
		"candidates": cands,
		"profile":    map[string]any{"collection": "lab.rank", "context_key": "fall"},
	})
	if resp.StatusCode != 200 || expRes["items"].([]any)[0].(map[string]any)["id"] != "cand-glossy" {
		t.Fatalf("expected expired feedback excluded, got %v", expRes)
	}

	resp, _ = doReq(t, ts, http.MethodPost, "/v1/feedback", acmeTok, map[string]any{
		"interaction_id":     "fb-sup-1",
		"collection":         "lab.rank",
		"record_external_id": "boot-liked",
		"dimension":          "taste",
		"action":             "like",
		"context_key":        "spring",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("fb-sup-1 failed: %d", resp.StatusCode)
	}
	resp, _ = doReq(t, ts, http.MethodPut, "/v1/feedback/fb-sup-1", acmeTok, map[string]any{
		"interaction_id":     "fb-sup-2",
		"collection":         "lab.rank",
		"record_external_id": "boot-liked",
		"dimension":          "taste",
		"action":             "dislike",
		"context_key":        "spring",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("fb-sup-2 supersede failed: %d", resp.StatusCode)
	}
	resp, supRes := doReq(t, ts, http.MethodPost, "/v1/rank", acmeTok, map[string]any{
		"query":      "spring boots",
		"candidates": cands,
		"profile":    map[string]any{"collection": "lab.rank", "context_key": "spring"},
	})
	if resp.StatusCode != 200 || supRes["items"].([]any)[0].(map[string]any)["id"] != "cand-glossy" {
		t.Fatalf("expected superseded like no longer influences ranking, got %v", supRes)
	}
	supCov := supRes["profile_coverage"].(map[string]any)
	supEv := supRes["profile_evidence"].([]any)
	if int(supCov["positive_count"].(float64)) != 0 || int(supCov["negative_count"].(float64)) != 1 || len(supEv) != 1 || supEv[0].(map[string]any)["interaction_id"] != "fb-sup-2" {
		t.Fatalf("expected only fb-sup-2 negative evidence after supersede, got cov=%v ev=%v", supCov, supEv)
	}

	// 8. Truncation disclosure via feedbackprofile.Load Limit=1 when >1 rows match.
	col, err := store.GetCollection(ctx, "lab.rank")
	if err != nil {
		t.Fatal(err)
	}
	truncProf, err := feedbackprofile.Load(ctx, store, col, feedbackprofile.Request{
		Issuer:  "https://auth.example.com",
		Subject: "alice",
		Limit:   1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !truncProf.Coverage.Truncated {
		t.Fatalf("expected Truncated=true when >1 active feedback rows exist, got %+v", truncProf.Coverage)
	}

	// 9. Zero candidate persistence invariant.
	var recCnt, fbCnt int
	_ = pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM records_c%d`, colID)).Scan(&recCnt)
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM feedback_events`).Scan(&fbCnt)
	if recCnt != 3 || fbCnt != 6 {
		t.Fatalf("transient ranking mutated DB: records=%d (want 3) feedback=%d (want 6)", recCnt, fbCnt)
	}
	_ = refRes

	// 10. OpenAPI endpoint responds cleanly and advertises profile + typed examples without image_uri.
	oaResp, err := http.Get(ts.URL + "/openapi.json")
	if err != nil {
		t.Fatal(err)
	}
	defer oaResp.Body.Close()
	if oaResp.StatusCode != 200 {
		t.Fatalf("GET /openapi.json returned %d", oaResp.StatusCode)
	}
	var oaDoc map[string]any
	if err := json.NewDecoder(oaResp.Body).Decode(&oaDoc); err != nil {
		t.Fatalf("decode openapi.json: %v", err)
	}
	schemas := oaDoc["components"].(map[string]any)["schemas"].(map[string]any)
	exSchema, ok := schemas["Example"].(map[string]any)
	if !ok {
		t.Fatalf("openapi.json missing Example schema")
	}
	exProps := exSchema["properties"].(map[string]any)
	if _, has := exProps["image_uri"]; has {
		t.Fatalf("openapi Example schema must not expose image_uri: %v", exProps)
	}
	for _, want := range []string{"text", "attributes", "image_base64", "image_mime", "record_ref"} {
		if _, has := exProps[want]; !has {
			t.Fatalf("openapi Example schema missing %q: %v", want, exProps)
		}
	}
	if _, ok := schemas["ProfileRef"].(map[string]any); !ok {
		t.Fatalf("openapi.json missing ProfileRef schema")
	}

	// 11. Closed pool surfaces DB error instead of silently swallowing profile failures.
	pool.Close()
	if _, err := feedbackprofile.Load(ctx, store, col, feedbackprofile.Request{
		Issuer:  "https://auth.example.com",
		Subject: "alice",
	}); err == nil {
		t.Fatalf("expected feedbackprofile.Load to return DB error on closed pool")
	}
}
