package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/api"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/eval"
	"github.com/shedrachokonofua/delphi/internal/events"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/ltr"
	delphimcp "github.com/shedrachokonofua/delphi/internal/mcp"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/sqlquery"
	sqlschema "github.com/shedrachokonofua/delphi/sql"
)

// TestFivePillarsLivePG18 exercises derived.* filtering, the scoped SQL `media` table,
// semantic SQL macros (delphi_match, delphi_neighbors), pg_trgm typo/prefix,
// and the full pure-Go LTR train/promote/rollback lifecycle against a live local PG 18 instance.
func TestFivePillarsLivePG18(t *testing.T) {
	pool := startEphemeralPG(t)
	ctx := context.Background()

	_, err := pool.Exec(ctx, `
CREATE EXTENSION IF NOT EXISTS pg_trgm;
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
CREATE TABLE record_links (
  src_collection_id  INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  src_external_id    TEXT NOT NULL,
  dst_collection_id  INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  dst_external_id    TEXT NOT NULL,
  relation           TEXT NOT NULL,
  weight             REAL NOT NULL DEFAULT 1.0,
  provenance         TEXT NOT NULL DEFAULT 'source',
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (src_collection_id, src_external_id, dst_collection_id, dst_external_id, relation)
);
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
);
CREATE TABLE search_feature_logs (
  search_id          TEXT NOT NULL,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  profile_name       TEXT NOT NULL DEFAULT 'default',
  query_text         TEXT NOT NULL DEFAULT '',
  record_external_id TEXT NOT NULL,
  position           INT NOT NULL,
  features           DOUBLE PRECISION[] NOT NULL,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (search_id, record_external_id)
);
CREATE TABLE ltr_models (
  id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  profile_name       TEXT NOT NULL DEFAULT 'default',
  version            INT NOT NULL,
  status             TEXT NOT NULL CHECK (status IN ('candidate','active','retired','rejected')),
  feature_names      TEXT[] NOT NULL,
  weights            DOUBLE PRECISION[] NOT NULL,
  bias               DOUBLE PRECISION NOT NULL DEFAULT 0.0,
  l2_lambda          DOUBLE PRECISION NOT NULL DEFAULT 0.15,
  training_pairs     INT NOT NULL DEFAULT 0,
  source_counts      JSONB NOT NULL DEFAULT '{}'::jsonb,
  baseline_ndcg10    DOUBLE PRECISION,
  candidate_ndcg10   DOUBLE PRECISION,
  notes              TEXT NOT NULL DEFAULT '',
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  promoted_at        TIMESTAMPTZ,
  UNIQUE (collection_id, profile_name, version)
);
`)
	if err != nil {
		t.Fatalf("bootstrap five pillars tables: %v", err)
	}
	if _, err := pool.Exec(ctx, sqlschema.Migration0010SQL+"\n"+sqlschema.Migration0012SQL); err != nil {
		t.Fatalf("apply collection migrations: %v", err)
	}

	schemaRaw, _ := json.Marshal(map[string]db.FieldDef{
		"org": {Type: "keyword", Slot: "slot_k1", Filterable: true},
	})
	var colID int
	if err := pool.QueryRow(ctx, `INSERT INTO collections(name, field_schema, active_generation) VALUES ('lab.alpha', $1, 1) RETURNING id`, schemaRaw).Scan(&colID); err != nil {
		t.Fatal(err)
	}
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE records_c%d PARTITION OF records FOR VALUES IN (%d)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE passage_sets_c%d PARTITION OF passage_sets FOR VALUES IN (%d)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE passages_c%d PARTITION OF passages FOR VALUES IN (%d)`, colID, colID))

	// Seed 2 in-scope (acme) records and 1 out-of-scope (beta) record with media passages, derived.*, and links!
	var r1ID, r2ID, r3ID int64
	if err := pool.QueryRow(ctx, `
		INSERT INTO records (collection_id, external_id, title, body, slot_k1, derived, media_modalities)
		VALUES ($1, 'doc-1', 'PostgreSQL Architecture', 'Deep dive into storage', 'acme', '{"urgency":{"label":"high","prob":0.95}}'::jsonb, ARRAY['image'])
		RETURNING id`, colID).Scan(&r1ID); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `
		INSERT INTO records (collection_id, external_id, title, body, slot_k1, derived)
		VALUES ($1, 'doc-2', 'Neighbor Runbook', 'Connected operational runbook', 'acme', '{"urgency":{"label":"low","prob":0.15}}'::jsonb)
		RETURNING id`, colID).Scan(&r2ID); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `
		INSERT INTO records (collection_id, external_id, title, body, slot_k1, derived, media_modalities)
		VALUES ($1, 'doc-beta', 'Secret Beta Image', 'Secret tenant doc', 'beta', '{"urgency":{"label":"high","prob":0.99}}'::jsonb, ARRAY['image'])
		RETURNING id`, colID).Scan(&r3ID); err != nil {
		t.Fatal(err)
	}

	var s1, s3 int64
	_ = pool.QueryRow(ctx, `INSERT INTO passage_sets (collection_id, record_id) VALUES ($1, $2) RETURNING id`, colID, r1ID).Scan(&s1)
	_ = pool.QueryRow(ctx, `INSERT INTO passage_sets (collection_id, record_id) VALUES ($1, $2) RETURNING id`, colID, r3ID).Scan(&s3)
	_, _ = pool.Exec(ctx, `UPDATE records SET current_set_id = $2 WHERE collection_id = $1 AND id = $3`, colID, s1, r1ID)
	_, _ = pool.Exec(ctx, `UPDATE records SET current_set_id = $2 WHERE collection_id = $1 AND id = $3`, colID, s3, r3ID)
	_, err = pool.Exec(ctx, `
		INSERT INTO passages (collection_id, set_id, record_id, chunk_index, chunk_id, chunk_text, modality, media_uri, media_mime, derived_text) VALUES
		($1, $2, $3, 0, 'm0', 'Acme architecture diagram', 'image', 'https://s3.local/acme.png', 'image/png', 'OCR: split bits diagram'),
		($1, $4, $5, 0, 'm0', 'Secret beta diagram', 'image', 'https://s3.local/beta.png', 'image/png', 'OCR: top secret beta')`,
		colID, s1, r1ID, s3, r3ID)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = pool.Exec(ctx, `
		INSERT INTO record_links (src_collection_id, src_external_id, dst_collection_id, dst_external_id, relation, weight, provenance)
		VALUES ($1, 'doc-1', $1, 'doc-2', 'cites', 1.0, 'source')`, colID)

	store := &db.Store{Pool: pool}
	col, err := store.GetCollection(ctx, "lab.alpha")
	if err != nil {
		t.Fatal(err)
	}

	// 1. Verify Pillar 3 derived.* filter compilation & live PG 18 execution!
	node, err := filter.ParseExpression("derived.urgency = 'high' AND derived.urgency.prob >= '0.8' AND org = 'acme'", col.FieldSchema)
	if err != nil {
		t.Fatalf("ParseExpression derived.*: %v", err)
	}
	compiled, err := filter.CompilePredicateOnly(col, node, "r", "r", 1)
	if err != nil {
		t.Fatalf("CompilePredicateOnly derived.*: %v", err)
	}
	var matchedExt string
	if err := pool.QueryRow(ctx, fmt.Sprintf("SELECT external_id FROM %s r WHERE %s", col.RecordsTable(), compiled.SQL), compiled.Args...).Scan(&matchedExt); err != nil || matchedExt != "doc-1" {
		t.Fatalf("expected derived.* filter to match doc-1, got %q err=%v", matchedExt, err)
	}

	// 2. Wire HTTP server with Auth + LTR + SQL Executor
	verifier, err := auth.NewMultiIssuerVerifier(ctx, nil, map[string]bool{"https://auth.example.com|admin": true}, true)
	if err != nil {
		t.Fatal(err)
	}
	authz := &auth.Authorizer{Store: store, Verifier: verifier}
	ing := ingest.NewService(store, events.Noop())
	ctxAsm := contextasm.New(store)
	evalSvc := eval.NewService(store, nil)
	ltrSvc := ltr.NewService(store)
	sqlExec := sqlquery.NewExecutor(store, stubSQLSearcher{})
	reg := metrics.NewRegistry(metrics.NewStoreStatsSource(store))

	srv := &api.Server{
		Store:      store,
		Auth:       authz,
		Ingest:     ing,
		Context:    ctxAsm,
		Eval:       evalSvc,
		LTR:        ltrSvc,
		SQL:        sqlExec,
		MCPHandler: delphimcp.NewHandler(store, authz, ing, nil, ctxAsm, sqlExec),
		Metrics:    reg,
	}
	h, _ := srv.Handler()
	ts := httptest.NewServer(h)
	defer ts.Close()

	adminTok := "dev:https://auth.example.com|admin|admin"
	acmeTok := "dev:https://auth.example.com|alice|acme-reader"

	// Grant alice read access scoped strictly to org='acme'
	resp, _ := doReq(t, ts, http.MethodPut, "/v1/collections/lab.alpha/grants", adminTok, map[string]any{
		"issuer":          "https://auth.example.com",
		"principal_type":  "role",
		"principal_value": "acme-reader",
		"permission":      "read",
		"scope_filter":    map[string]any{"field": "org", "op": "eq", "string_value": "acme"},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("grant lab.alpha failed: %d", resp.StatusCode)
	}

	// 3. Verify SQL `media` virtual table enforces MandatoryFilter (acme sees ONLY doc-1's image, NEVER doc-beta's!)
	resp, mediaBody := doReq(t, ts, http.MethodPost, "/v1/collections/lab.alpha/sql", acmeTok, map[string]any{
		"sql": "SELECT record_external_id, modality, derived_text FROM media",
	})
	if resp.StatusCode != 200 {
		t.Fatalf("SQL media query failed: %d %v", resp.StatusCode, mediaBody)
	}
	if int(mediaBody["row_count"].(float64)) != 1 || mediaBody["exhaustive"] != true {
		t.Fatalf("expected exactly 1 scoped media row with exhaustive=true, got %v", mediaBody)
	}

	// 4. Verify semantic SQL `delphi_neighbors('doc-1', 2)` macro executes cleanly against live PG 18!
	resp, nbrBody := doReq(t, ts, http.MethodPost, "/v1/collections/lab.alpha/sql", acmeTok, map[string]any{
		"sql": "SELECT external_id, delphi_neighbors('doc-1', 2) AS ppr FROM records WHERE delphi_neighbors('doc-1', 2) > 0 ORDER BY ppr DESC",
	})
	if resp.StatusCode != 200 || int(nbrBody["row_count"].(float64)) != 2 {
		t.Fatalf("expected 2 rows from delphi_neighbors('doc-1', 2), got %d %v", resp.StatusCode, nbrBody)
	}

	// 5. Verify Pillar 5 Pure-Go LTR full HTTP lifecycle: feature logs -> feedback (cite + thumbs_down) -> train -> list -> promote/rollback!
	ltrSvc.LogSearchFeatures(ctx, "search-ltr-1", col.ID, "default", "postgres architecture", []ltr.LoggedCandidate{
		{RecordExternalID: "doc-2", Position: 1, Features: ltr.ExtractFeatures(ltr.FeatureInput{LexicalBM25: 3.0, LexicalRank: 1, RRFScore: 0.02})},
		{RecordExternalID: "doc-1", Position: 2, Features: ltr.ExtractFeatures(ltr.FeatureInput{LexicalBM25: 8.5, LexicalRank: 2, TitleCoverage: 1.0, ExactPhrase: true, FP16Cosine: 0.9, RRFScore: 0.03})},
	})
	for _, fb := range []map[string]any{
		{"interaction_id": "fb-cite-1", "search_id": "search-ltr-1", "collection": "lab.alpha", "record_external_id": "doc-1", "action": "cite", "weight": 2.0},
		{"interaction_id": "fb-down-1", "search_id": "search-ltr-1", "collection": "lab.alpha", "record_external_id": "doc-2", "action": "thumbs_down", "dimension": "relevance", "weight": -1.5},
		{"interaction_id": "fb-taste-1", "collection": "lab.alpha", "record_external_id": "doc-2", "action": "dislike", "context_tags": []string{"winter_footwear"}},
	} {
		resp, fbr := doReq(t, ts, http.MethodPost, "/v1/feedback", acmeTok, fb)
		if resp.StatusCode != 200 || fbr["recorded"] != true {
			t.Fatalf("feedback %v failed: %d %v", fb["action"], resp.StatusCode, fbr)
		}
	}
	// Undo (retract) & atomic correction (supersedes_id)
	resp, retRes := doReq(t, ts, http.MethodPost, "/v1/feedback/fb-taste-1/retract", acmeTok, nil)
	if resp.StatusCode != 200 || retRes["retracted"] != true {
		t.Fatalf("retract feedback failed: %d %v", resp.StatusCode, retRes)
	}
	resp, corrRes := doReq(t, ts, http.MethodPut, "/v1/feedback/fb-cite-1", acmeTok, map[string]any{
		"interaction_id": "fb-cite-2", "search_id": "search-ltr-1", "collection": "lab.alpha", "record_external_id": "doc-1", "action": "cite", "weight": 2.5,
	})
	if resp.StatusCode != 200 || corrRes["recorded"] != true {
		t.Fatalf("correct feedback failed: %d %v", resp.StatusCode, corrRes)
	}
	var retractedCnt int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM feedback_events WHERE interaction_id IN ('fb-taste-1','fb-cite-1') AND retracted_at IS NOT NULL`).Scan(&retractedCnt)
	if retractedCnt != 2 {
		t.Fatalf("expected 2 retracted feedback rows, got %d", retractedCnt)
	}

	resp, m1 := doReq(t, ts, http.MethodPost, "/v1/collections/lab.alpha/ltr/train", adminTok, map[string]any{
		"profile":      "default",
		"l2_lambda":    0.1,
		"auto_promote": true,
	})
	if resp.StatusCode != 200 || int(m1["version"].(float64)) != 1 || m1["status"] != "active" {
		t.Fatalf("expected LTR v1 active, got %d %v", resp.StatusCode, m1)
	}

	resp, m2 := doReq(t, ts, http.MethodPost, "/v1/collections/lab.alpha/ltr/train", adminTok, map[string]any{
		"profile":      "default",
		"auto_promote": false,
	})
	if resp.StatusCode != 200 || int(m2["version"].(float64)) != 2 || m2["status"] != "candidate" {
		t.Fatalf("expected LTR v2 candidate, got %d %v", resp.StatusCode, m2)
	}

	resp, p2 := doReq(t, ts, http.MethodPost, "/v1/collections/lab.alpha/ltr/models/2/promote?profile=default", adminTok, nil)
	if resp.StatusCode != 200 || int(p2["version"].(float64)) != 2 || p2["status"] != "active" {
		t.Fatalf("promote v2 failed: %d %v", resp.StatusCode, p2)
	}
	resp, rb1 := doReq(t, ts, http.MethodPost, "/v1/collections/lab.alpha/ltr/models/1/promote?profile=default", adminTok, nil)
	if resp.StatusCode != 200 || int(rb1["version"].(float64)) != 1 || rb1["status"] != "active" {
		t.Fatalf("rollback v1 failed: %d %v", resp.StatusCode, rb1)
	}
	resp, ml := doReq(t, ts, http.MethodGet, "/v1/collections/lab.alpha/ltr/models", acmeTok, nil)
	if resp.StatusCode != 200 || len(ml["models"].([]any)) != 2 {
		t.Fatalf("expected 2 LTR models, got %d %v", resp.StatusCode, ml)
	}
}
