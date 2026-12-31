package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/api"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/events"
	"github.com/shedrachokonofua/delphi/internal/fuzzy"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	delphimcp "github.com/shedrachokonofua/delphi/internal/mcp"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/sqlquery"
	sqlschema "github.com/shedrachokonofua/delphi/sql"
)

// TestFieldScopedFuzzyMatchingLivePG18 verifies every acceptance criterion for field-scoped
// fuzzy lexical matching and canonical entity resolution against a live PostgreSQL 18 + pg_trgm instance.
func TestFieldScopedFuzzyMatchingLivePG18(t *testing.T) {
	pool := startEphemeralPG(t)
	ctx := context.Background()

	_, err := pool.Exec(ctx, `
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE SEQUENCE IF NOT EXISTS delphi_write_seq;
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
  auto_taggers       JSONB NOT NULL DEFAULT '[]'::jsonb,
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
CREATE TABLE record_field_terms (
  collection_id      INT NOT NULL,
  id                 BIGINT GENERATED ALWAYS AS IDENTITY,
  record_id          BIGINT NOT NULL,
  field_name         TEXT NOT NULL,
  raw_value          TEXT NOT NULL,
  norm_value         TEXT NOT NULL,
  canonical_id       TEXT,
  PRIMARY KEY (collection_id, id)
) PARTITION BY LIST (collection_id);
CREATE TABLE field_entities (
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  field_name         TEXT NOT NULL,
  canonical_id       TEXT NOT NULL,
  display_value      TEXT NOT NULL DEFAULT '',
  aliases            TEXT[] NOT NULL DEFAULT '{}',
  norm_aliases       TEXT[] NOT NULL DEFAULT '{}',
  metadata           JSONB NOT NULL DEFAULT '{}'::jsonb,
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (collection_id, field_name, canonical_id)
);
CREATE TABLE field_entity_aliases (
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  field_name         TEXT NOT NULL,
  canonical_id       TEXT NOT NULL,
  raw_alias          TEXT NOT NULL,
  norm_alias         TEXT NOT NULL,
  PRIMARY KEY (collection_id, field_name, canonical_id, norm_alias),
  FOREIGN KEY (collection_id, field_name, canonical_id)
    REFERENCES field_entities(collection_id, field_name, canonical_id) ON DELETE CASCADE
);
CREATE INDEX field_entity_aliases_trgm_idx ON field_entity_aliases USING gin (norm_alias gin_trgm_ops);
CREATE INDEX field_entity_aliases_prefix_idx ON field_entity_aliases (collection_id, field_name, norm_alias text_pattern_ops);
CREATE TABLE passage_sets (collection_id INT NOT NULL, id BIGINT GENERATED ALWAYS AS IDENTITY, record_id BIGINT NOT NULL, PRIMARY KEY (collection_id, id)) PARTITION BY LIST (collection_id);
CREATE TABLE passages (
  collection_id INT NOT NULL, id BIGINT GENERATED ALWAYS AS IDENTITY, set_id BIGINT NOT NULL, record_id BIGINT NOT NULL,
  chunk_index INT NOT NULL DEFAULT 0, chunk_id TEXT NOT NULL DEFAULT 'c0', token_count INT NOT NULL DEFAULT 10,
  chunk_text TEXT NOT NULL DEFAULT '', chunk_input_hash TEXT NOT NULL DEFAULT '', provenance JSONB NOT NULL DEFAULT '{}'::jsonb,
  modality TEXT NOT NULL DEFAULT 'text', media_index INT, media_uri TEXT, media_mime TEXT, media_sha256 TEXT, derived_text TEXT, locator JSONB NOT NULL DEFAULT '{}'::jsonb,
  PRIMARY KEY (collection_id, id)
) PARTITION BY LIST (collection_id);
CREATE TABLE passage_bits (generation_id BIGINT NOT NULL, passage_id BIGINT NOT NULL, record_id BIGINT NOT NULL, PRIMARY KEY (generation_id, passage_id)) PARTITION BY LIST (generation_id);
CREATE TABLE passage_vectors (generation_id BIGINT NOT NULL, passage_id BIGINT NOT NULL, PRIMARY KEY (generation_id, passage_id)) PARTITION BY LIST (generation_id);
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
CREATE TABLE jobs (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  priority SMALLINT NOT NULL DEFAULT 1,
  job_kind TEXT NOT NULL,
  dedupe_key TEXT NOT NULL UNIQUE,
  collection_id INT NOT NULL,
  generation_id BIGINT,
  record_id BIGINT,
  epoch_seq BIGINT NOT NULL DEFAULT 1,
  record_version BIGINT NOT NULL DEFAULT 1,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  status TEXT NOT NULL DEFAULT 'pending',
  lease_token UUID,
  lease_until TIMESTAMPTZ,
  attempts INT NOT NULL DEFAULT 0,
  last_error TEXT NOT NULL DEFAULT '',
  available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE feedback_events (
  id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  interaction_id     TEXT NOT NULL UNIQUE,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  record_external_id TEXT NOT NULL,
  issuer             TEXT NOT NULL,
  subject            TEXT NOT NULL,
  action             TEXT NOT NULL,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
`)
	if err != nil {
		t.Fatalf("bootstrap fuzzy schema: %v", err)
	}
	if _, err := pool.Exec(ctx, sqlschema.Migration0010SQL+"\n"+sqlschema.Migration0012SQL+"\n"+sqlschema.Migration0015SQL+"\n"+sqlschema.Migration0016SQL+"\n"+sqlschema.Migration0017SQL+"\n"+sqlschema.Migration0018SQL+"\n"+sqlschema.Migration0019SQL+"\n"+sqlschema.Migration0020SQL); err != nil {
		t.Fatalf("apply collection migrations: %v", err)
	}

	schemaRaw, _ := json.Marshal(map[string]db.FieldDef{
		"org":         {Type: "keyword", Slot: "slot_k1", Filterable: true},
		"sender_id":   {Type: "keyword", Slot: "slot_k2", Filterable: true},
		"occurred_at": {Type: "timestamptz", Slot: "occurred_at", Filterable: true, Sortable: true},
		"sender_aliases": {
			Type:       "trgm_text[]",
			Filterable: true,
			Fuzzy: &db.FuzzyFieldConfig{
				Enabled:          true,
				DefaultThreshold: 0.35,
				CanonicalField:   "sender_id",
				MaxCandidates:    500,
			},
		},
	})
	var colID int
	if err := pool.QueryRow(ctx, `INSERT INTO collections(name, field_schema, active_generation) VALUES ('mnemo.inbox', $1, 1) RETURNING id`, schemaRaw).Scan(&colID); err != nil {
		t.Fatal(err)
	}
	_, _ = pool.Exec(ctx, fmt.Sprintf(`INSERT INTO embedding_generations(collection_id, embed_model, litellm_model, status) VALUES (%d, 'm', 'm', 'active')`, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE records_c%d PARTITION OF records FOR VALUES IN (%d)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE record_field_terms_c%d PARTITION OF record_field_terms FOR VALUES IN (%d)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_trgm_idx ON record_field_terms_c%d USING gin (norm_value gin_trgm_ops)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_prefix_idx ON record_field_terms_c%d (field_name, norm_value text_pattern_ops)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_canon_idx ON record_field_terms_c%d (field_name, canonical_id) WHERE canonical_id IS NOT NULL`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE passage_sets_c%d PARTITION OF passage_sets FOR VALUES IN (%d)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE passages_c%d PARTITION OF passages FOR VALUES IN (%d)`, colID, colID))
	_, _ = pool.Exec(ctx, `CREATE TABLE passage_bits_g1 PARTITION OF passage_bits FOR VALUES IN (1)`)
	_, _ = pool.Exec(ctx, `CREATE TABLE passage_vectors_g1 PARTITION OF passage_vectors FOR VALUES IN (1)`)

	store := &db.Store{Pool: pool}
	reg := metrics.NewRegistry(metrics.NewStoreStatsSource(store))
	verifier, err := auth.NewMultiIssuerVerifier(ctx, nil, map[string]bool{"https://auth.example.com|admin": true}, true)
	if err != nil {
		t.Fatal(err)
	}
	authz := &auth.Authorizer{Store: store, Verifier: verifier}
	ing := ingest.NewService(store, events.Noop())
	fuzzyEng := fuzzy.NewEngine(store, reg)
	searchEng := search.NewEngine(store, nil)
	searchEng.Metrics = reg
	searchEng.Fuzzy = fuzzyEng
	ctxAsm := contextasm.New(store)
	sqlExec := sqlquery.NewExecutor(store, searchEng)
	sqlExec.Metrics = reg

	srv := &api.Server{
		Store:      store,
		Auth:       authz,
		Ingest:     ing,
		Search:     searchEng,
		Fuzzy:      fuzzyEng,
		Context:    ctxAsm,
		SQL:        sqlExec,
		MCPHandler: delphimcp.NewHandler(store, authz, ing, searchEng, ctxAsm, sqlExec),
		Metrics:    reg,
	}
	h, _ := srv.Handler()
	ts := httptest.NewServer(h)
	defer ts.Close()

	adminTok := "dev:https://auth.example.com|admin|admin"
	acmeTok := "dev:https://auth.example.com|alice|acme-reader"

	// Grant alice read access strictly scoped to org='acme'
	resp, _ := doReq(t, ts, http.MethodPut, "/v1/collections/mnemo.inbox/grants", adminTok, map[string]any{
		"issuer": "https://auth.example.com", "principal_type": "role", "principal_value": "acme-reader",
		"permission":   "read",
		"scope_filter": map[string]any{"field": "org", "op": "eq", "string_value": "acme"},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("grant failed: %d", resp.StatusCode)
	}

	// 1. Register canonical entities & multivalued aliases via generic POST /entities/batch
	resp, entRes := doReq(t, ts, http.MethodPost, "/v1/collections/mnemo.inbox/entities/batch", adminTok, map[string]any{
		"entities": []map[string]any{
			{
				"field_name":    "sender_aliases",
				"canonical_id":  "person_jon",
				"display_value": "Jonathan Smith",
				"aliases":       []string{"Jonathan Smith", "Jon Smith", "jsmith@acme.com", "jon.smith@gmail.com"},
			},
			{
				"field_name":    "sender_aliases",
				"canonical_id":  "person_jose",
				"display_value": "José Álvarez",
				"aliases":       []string{"José Álvarez", "j.alvarez@acme.com"},
			},
			{
				"field_name":    "sender_aliases",
				"canonical_id":  "person_secret",
				"display_value": "Jonathan Secret",
				"aliases":       []string{"Jonathan Secret", "jsecret@beta.com"},
			},
		},
	})
	if resp.StatusCode != 200 || int(entRes["upserted"].(float64)) != 3 {
		t.Fatalf("upsert entities failed: %d %v", resp.StatusCode, entRes)
	}

	// 2. Upsert messages referencing different aliases of the same canonical people (+ out-of-scope beta record!)
	msgs := []map[string]any{
		{
			"external_id": "msg-1", "source_epoch": "e1", "version": "1", "content_hash": "h1", "meta_hash": "m1",
			"title": "United Flight Confirmation", "text": "Your flight confirmation code XY123 is confirmed.",
			"fields": map[string]string{
				"org":            "acme",
				"sender_id":      "person_jon",
				"occurred_at":    "2026-12-10T10:00:00Z",
				"sender_aliases": `["jsmith@acme.com"]`,
			},
			"skip_embedding": true,
		},
		{
			"external_id": "msg-2", "source_epoch": "e1", "version": "1", "content_hash": "h2", "meta_hash": "m1",
			"title": "Dinner Tonight", "text": "Meet at the bistro around 7pm.",
			"fields": map[string]string{
				"org":         "acme",
				"sender_id":   "person_jon",
				"occurred_at": "2026-12-11T10:00:00Z",
			},
			"field_terms": []map[string]any{
				{"field": "sender_aliases", "value": "jon.smith@gmail.com", "canonical_id": "person_jon"},
			},
			"skip_embedding": true,
		},
		{
			"external_id": "msg-3", "source_epoch": "e1", "version": "1", "content_hash": "h3", "meta_hash": "m1",
			"title": "Iberia Flight Confirmation", "text": "Flight confirmation for Madrid trip.",
			"fields": map[string]string{
				"org":            "acme",
				"sender_id":      "person_jose",
				"occurred_at":    "2026-12-12T10:00:00Z",
				"sender_aliases": `["José Álvarez", "j.alvarez@acme.com"]`,
			},
			"skip_embedding": true,
		},
		{
			"external_id": "msg-secret", "source_epoch": "e1", "version": "1", "content_hash": "h4", "meta_hash": "m1",
			"title": "Beta Secret Flight Confirmation", "text": "Secret beta flight confirmation.",
			"fields": map[string]string{
				"org":            "beta",
				"sender_id":      "person_secret",
				"occurred_at":    "2026-12-13T10:00:00Z",
				"sender_aliases": `["Jonathan Secret", "jsecret@beta.com"]`,
			},
			"skip_embedding": true,
		},
	}
	for _, m := range msgs {
		resp, body := doReq(t, ts, http.MethodPost, "/v1/collections/mnemo.inbox/records/upsert", adminTok, m)
		if resp.StatusCode != 200 {
			t.Fatalf("upsert %v failed: %d %v", m["external_id"], resp.StatusCode, body)
		}
	}

	// 3. Example API: query="flight confirmation" + mandatory fuzzy filter sender_aliases="Jonathon" (threshold=0.4)
	// Resolves "Jonathon" -> "Jonathan Smith" -> canonical_id="person_jon" -> matches msg-1 (jsmith@acme.com)!
	// Strictly excludes msg-3 (José) and msg-secret (out-of-scope org=beta)!
	resp, sRes := doReq(t, ts, http.MethodPost, "/v1/collections/mnemo.inbox/search", acmeTok, map[string]any{
		"query": "flight confirmation",
		"mode":  "lexical",
		"sort":  []map[string]any{{"field": "occurred_at", "dir": "desc"}},
		"filters": []map[string]any{
			{
				"field":     "sender_aliases",
				"op":        "fuzzy",
				"value":     "Jonathon",
				"threshold": 0.4,
			},
		},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("fuzzy filtered search failed: %d %v", resp.StatusCode, sRes)
	}
	hits := sRes["hits"].([]any)
	if len(hits) != 1 {
		t.Fatalf("expected exactly 1 hit (msg-1), got %d: %v", len(hits), hits)
	}
	h0 := hits[0].(map[string]any)
	if h0["record_external_id"] != "msg-1" {
		t.Fatalf("expected msg-1, got %v", h0)
	}
	fms := h0["field_matches"].([]any)
	if len(fms) != 1 || fms[0].(map[string]any)["canonical_id"] != "person_jon" || fms[0].(map[string]any)["similarity"].(float64) < 0.4 {
		t.Fatalf("expected field_matches explainability with canonical_id=person_jon, got %v", fms)
	}
	if sRes["execution"].(map[string]any)["fuzzy"] == nil {
		t.Fatalf("expected execution.fuzzy telemetry, got %v", sRes["execution"])
	}

	// 4. Cross-alias person resolution with NO full-text query -> matches BOTH msg-1 (jsmith@acme.com) and msg-2 (jon.smith@gmail.com)!
	resp, allJon := doReq(t, ts, http.MethodPost, "/v1/collections/mnemo.inbox/search", acmeTok, map[string]any{
		"filters": []map[string]any{
			{"field": "sender_aliases", "op": "fuzzy", "value": "Jonathon", "threshold": 0.4},
		},
	})
	if resp.StatusCode != 200 || len(allJon["hits"].([]any)) != 2 {
		t.Fatalf("expected 2 messages across Jonathan's aliases (msg-1 + msg-2), got %d %v", resp.StatusCode, allJon)
	}

	// 5. Accent-insensitive matching: "Jose Alvarez" matches "José Álvarez" (msg-3)!
	resp, joseRes := doReq(t, ts, http.MethodPost, "/v1/collections/mnemo.inbox/search", acmeTok, map[string]any{
		"filters": []map[string]any{
			{"field": "sender_aliases", "op": "fuzzy", "value": "Jose Alvarez", "threshold": 0.5},
		},
	})
	if resp.StatusCode != 200 || len(joseRes["hits"].([]any)) != 1 || joseRes["hits"].([]any)[0].(map[string]any)["record_external_id"] != "msg-3" {
		t.Fatalf("expected accent-folded match on msg-3, got %d %v", resp.StatusCode, joseRes)
	}

	// 6. Unmatched mandatory fuzzy filter MUST return ZERO results!
	resp, emptyRes := doReq(t, ts, http.MethodPost, "/v1/collections/mnemo.inbox/search", acmeTok, map[string]any{
		"query": "flight confirmation",
		"mode":  "lexical",
		"sort":  []map[string]any{{"field": "occurred_at", "dir": "desc"}},
		"filters": []map[string]any{
			{"field": "sender_aliases", "op": "fuzzy", "value": "ZzyzxNonexistent", "threshold": 0.4},
		},
	})
	if resp.StatusCode != 200 || len(emptyRes["hits"].([]any)) != 0 || emptyRes["execution"].(map[string]any)["outcome"] != "no_hits" {
		t.Fatalf("expected 0 hits on unmatched mandatory fuzzy filter, got %d %v", resp.StatusCode, emptyRes)
	}

	// 7. Field match autocomplete + deduplication + short-query fallback + deterministic pagination + scope isolation!
	resp, ac1 := doReq(t, ts, http.MethodPost, "/v1/collections/mnemo.inbox/fields/sender_aliases/match", acmeTok, map[string]any{
		"query":       "jo",
		"deduplicate": true,
		"limit":       1,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("autocomplete match failed: %d %v", resp.StatusCode, ac1)
	}
	if ac1["fallback_used"] != "short_query_prefix" {
		t.Fatalf("expected short_query_prefix fallback on 2-char query, got %v", ac1)
	}
	mPage1 := ac1["matches"].([]any)
	if len(mPage1) != 1 || ac1["next_cursor"] == nil {
		t.Fatalf("expected 1 match + next_cursor on page 1, got %v", ac1)
	}
	resp, ac2 := doReq(t, ts, http.MethodPost, "/v1/collections/mnemo.inbox/fields/sender_aliases/match", acmeTok, map[string]any{
		"query":       "jo",
		"deduplicate": true,
		"limit":       10,
		"cursor":      ac1["next_cursor"].(string),
	})
	if resp.StatusCode != 200 {
		t.Fatalf("autocomplete page 2 failed: %d %v", resp.StatusCode, ac2)
	}
	mPage2 := ac2["matches"].([]any)
	// Verify person_secret (beta org) NEVER leaked across pages 1 or 2!
	seenCanon := map[string]bool{}
	for _, raw := range append(mPage1, mPage2...) {
		cid := raw.(map[string]any)["canonical_id"].(string)
		if cid == "person_secret" {
			t.Fatalf("SECURITY VIOLATION: out-of-scope person_secret leaked in MatchField!")
		}
		if seenCanon[cid] {
			t.Fatalf("duplicate canonical_id %q across paginated deduplicated pages!", cid)
		}
		seenCanon[cid] = true
	}
	if !seenCanon["person_jon"] || !seenCanon["person_jose"] {
		t.Fatalf("expected both person_jon and person_jose across paginated autocomplete, got %v", seenCanon)
	}

	// 8. Semantic SQL exposure: delphi_fuzzy(...) + scoped `field_terms` virtual table!
	resp, sqlFuzzy := doReq(t, ts, http.MethodPost, "/v1/collections/mnemo.inbox/sql", acmeTok, map[string]any{
		"sql": `SELECT external_id, delphi_fuzzy('sender_aliases', 'Jonathon', 0.4) AS sim
		        FROM records
		        WHERE delphi_fuzzy('sender_aliases', 'Jonathon', 0.4) > 0
		        ORDER BY sim DESC, external_id ASC`,
	})
	if resp.StatusCode != 200 || int(sqlFuzzy["row_count"].(float64)) != 2 {
		t.Fatalf("expected 2 scoped rows from SQL delphi_fuzzy(), got %d %v", resp.StatusCode, sqlFuzzy)
	}
	resp, sqlFT := doReq(t, ts, http.MethodPost, "/v1/collections/mnemo.inbox/sql", acmeTok, map[string]any{
		"sql": `SELECT record_external_id, field_name, norm_value, canonical_id FROM field_terms ORDER BY record_external_id`,
	})
	if resp.StatusCode != 200 || int(sqlFT["row_count"].(float64)) < 3 {
		t.Fatalf("expected >=3 scoped rows from SQL field_terms table, got %d %v", resp.StatusCode, sqlFT)
	}

	// 9. MCP `match_field` tool call (enforcing authz scope!)
	mcpResp, mcpBody := callMCP(t, ts, acmeTok, "", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "match_field",
			"arguments": map[string]any{
				"collection":  "mnemo.inbox",
				"field":       "sender_aliases",
				"query":       "Jonathon",
				"threshold":   0.4,
				"deduplicate": true,
			},
		},
	})
	if mcpResp.StatusCode != 200 || !strings.Contains(mcpBody, "person_jon") || strings.Contains(mcpBody, "person_secret") {
		t.Fatalf("unexpected MCP match_field response %d: %s", mcpResp.StatusCode, mcpBody)
	}

	// 10. Prometheus telemetry verification!
	prom := string(reg.Render(ctx))
	for _, metricName := range []string{
		"delphi_fuzzy_requests_total",
		"delphi_fuzzy_duration_seconds",
		"delphi_fuzzy_candidates",
		"delphi_fuzzy_top_similarity",
	} {
		if !strings.Contains(prom, metricName) {
			t.Fatalf("expected Prometheus metric %q in exposition", metricName)
		}
	}
}
