package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shedrachokonofua/delphi/internal/analytics"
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
	"github.com/shedrachokonofua/delphi/internal/worker"
	sqlschema "github.com/shedrachokonofua/delphi/sql"
)

func setupFourFeaturesPG18(t *testing.T) (*db.Store, *db.Collection, *search.Engine, *contextasm.Assembler, *fuzzy.Engine, *analytics.Recorder, *analytics.Service, http.Handler, *metrics.Registry) {
	t.Helper()
	pool := startEphemeralPG(t)
	ctx := context.Background()

	_, err := pool.Exec(ctx, `
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE SEQUENCE IF NOT EXISTS delphi_write_seq;
CREATE TABLE collections (
  id                     INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name                   TEXT NOT NULL UNIQUE,
  trust_domain           TEXT NOT NULL DEFAULT 'personal',
  description            TEXT NOT NULL DEFAULT '',
  egress_allowed         BOOLEAN NOT NULL DEFAULT false,
  valid_time_default     TEXT NOT NULL DEFAULT 'all',
  source_epoch           TEXT NOT NULL DEFAULT 'e1',
  epoch_seq              BIGINT NOT NULL DEFAULT 1,
  write_seq              BIGINT NOT NULL DEFAULT 0,
  last_reconciled_at     TIMESTAMPTZ,
  reconcile_floor_version BIGINT,
  managed_by             TEXT,
  field_schema           JSONB NOT NULL DEFAULT '{}'::jsonb,
  profiles               JSONB NOT NULL DEFAULT '{}'::jsonb,
  enrichment             JSONB NOT NULL DEFAULT '{}'::jsonb,
  synonyms               JSONB NOT NULL DEFAULT '{}'::jsonb,
  storage_class          TEXT NOT NULL DEFAULT 'full',
  text_config            TEXT NOT NULL DEFAULT 'english',
  field_terms_fastupdate BOOLEAN NOT NULL DEFAULT false,
  auto_taggers           JSONB NOT NULL DEFAULT '[]'::jsonb,
  profile_version        INT NOT NULL DEFAULT 1,
  active_generation      BIGINT,
  created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at             TIMESTAMPTZ NOT NULL DEFAULT now()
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
CREATE TABLE passage_sets (
  collection_id INT NOT NULL,
  id            BIGINT GENERATED ALWAYS AS IDENTITY,
  record_id     BIGINT NOT NULL,
  PRIMARY KEY (collection_id, id)
) PARTITION BY LIST (collection_id);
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
CREATE TABLE record_field_terms (
  collection_id INT NOT NULL,
  id            BIGINT GENERATED ALWAYS AS IDENTITY,
  record_id     BIGINT NOT NULL,
  field_name    TEXT NOT NULL,
  raw_value     TEXT NOT NULL,
  norm_value    TEXT NOT NULL,
  canonical_id  TEXT,
  PRIMARY KEY (collection_id, id)
) PARTITION BY LIST (collection_id);
CREATE TABLE field_entities (
  collection_id INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  field_name    TEXT NOT NULL,
  canonical_id  TEXT NOT NULL,
  display_value TEXT NOT NULL DEFAULT '',
  aliases       TEXT[] NOT NULL DEFAULT '{}',
  norm_aliases  TEXT[] NOT NULL DEFAULT '{}',
  metadata      JSONB NOT NULL DEFAULT '{}'::jsonb,
  updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (collection_id, field_name, canonical_id)
);
CREATE TABLE field_entity_aliases (
  collection_id INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  field_name    TEXT NOT NULL,
  canonical_id  TEXT NOT NULL,
  raw_alias     TEXT NOT NULL,
  norm_alias    TEXT NOT NULL,
  PRIMARY KEY (collection_id, field_name, canonical_id, norm_alias),
  FOREIGN KEY (collection_id, field_name, canonical_id)
    REFERENCES field_entities(collection_id, field_name, canonical_id) ON DELETE CASCADE
);
CREATE TABLE jobs (
  id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  priority       SMALLINT NOT NULL DEFAULT 1,
  job_kind       TEXT NOT NULL CHECK (job_kind IN ('embed', 'enrich', 'tag', 'eval', 'ltr_train')),
  dedupe_key     TEXT NOT NULL UNIQUE,
  collection_id  INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  generation_id  BIGINT,
  record_id      BIGINT,
  epoch_seq      BIGINT,
  record_version BIGINT,
  payload        JSONB NOT NULL DEFAULT '{}'::jsonb,
  status         TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'processing', 'failed')),
  lease_token    UUID,
  lease_until    TIMESTAMPTZ,
  attempts       INT NOT NULL DEFAULT 0,
  last_error     TEXT NOT NULL DEFAULT '',
  available_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE feedback_events (
  id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  interaction_id     TEXT NOT NULL,
  search_id          TEXT,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  record_external_id TEXT NOT NULL,
  issuer             TEXT NOT NULL,
  subject            TEXT NOT NULL,
  action             TEXT NOT NULL CHECK (action IN ('impression','click','save','read','skip','dismiss','thumbs_up','thumbs_down','cite','context_open')),
  position           INT,
  weight             DOUBLE PRECISION NOT NULL DEFAULT 1.0,
  metadata           JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (issuer, subject, interaction_id)
);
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
`)
	if err != nil {
		t.Fatalf("bootstrap schema: %v", err)
	}

	// Execute the REAL migration 0009 SQL!
	if _, err := pool.Exec(ctx, sqlschema.Migration0009SQL); err != nil {
		t.Fatalf("apply Migration0009SQL: %v", err)
	}
	if _, err := pool.Exec(ctx, sqlschema.Migration0010SQL+"\n"+sqlschema.Migration0012SQL); err != nil {
		t.Fatalf("apply collection migrations: %v", err)
	}

	store := &db.Store{Pool: pool}
	schema := map[string]db.FieldDef{
		"source_key": {Type: "keyword", Slot: "slot_k1", Filterable: true, Facetable: true},
		"doc_kind":   {Type: "keyword", Slot: "slot_k2", Filterable: true, Facetable: true},
		"visibility": {Type: "keyword", Slot: "slot_k3", Filterable: true, Facetable: true},
		"file_path": {
			Type:       "keyword",
			Filterable: true,
			Fuzzy:      &db.FuzzyFieldConfig{Enabled: true, DefaultThreshold: 0.35},
		},
	}
	schemaJSON, _ := json.Marshal(schema)
	var colID int
	err = pool.QueryRow(ctx, `
		INSERT INTO collections (name, field_schema, storage_class)
		VALUES ('osprey.docs', $1::jsonb, 'full')
		RETURNING id`, schemaJSON).Scan(&colID)
	if err != nil {
		t.Fatalf("insert collection: %v", err)
	}
	for _, ddl := range []string{
		fmt.Sprintf(`CREATE TABLE records_c%d PARTITION OF records FOR VALUES IN (%d)`, colID, colID),
		fmt.Sprintf(`CREATE TABLE passage_sets_c%d PARTITION OF passage_sets FOR VALUES IN (%d)`, colID, colID),
		fmt.Sprintf(`CREATE TABLE passages_c%d PARTITION OF passages FOR VALUES IN (%d)`, colID, colID),
		fmt.Sprintf(`CREATE TABLE record_field_terms_c%d PARTITION OF record_field_terms FOR VALUES IN (%d)`, colID, colID),
		fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_rec_idx ON record_field_terms_c%d (record_id)`, colID, colID),
		fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_trgm_idx ON record_field_terms_c%d USING gin (norm_value gin_trgm_ops) WITH (fastupdate = off)`, colID, colID),
		fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_prefix_idx ON record_field_terms_c%d (field_name, norm_value text_pattern_ops)`, colID, colID),
		fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_canon_idx ON record_field_terms_c%d (field_name, canonical_id) WHERE canonical_id IS NOT NULL`, colID, colID),
	} {
		if _, err := pool.Exec(ctx, ddl); err != nil {
			t.Fatalf("partition ddl %q: %v", ddl, err)
		}
	}

	col, err := store.GetCollection(ctx, "osprey.docs")
	if err != nil {
		t.Fatalf("GetCollection: %v", err)
	}

	// Grants: admin has full access, reader has read scoped strictly to visibility='public'
	_, err = pool.Exec(ctx, `
		INSERT INTO collection_grants (collection_id, issuer, principal_type, principal_value, permission, scope_filter)
		VALUES
		  ($1, 'https://idp.test', 'subject', 'admin', 'admin', NULL),
		  ($1, 'https://idp.test', 'subject', 'reader', 'read', '{"field":"visibility","op":"eq","string_value":"public"}'::jsonb)`,
		colID)
	if err != nil {
		t.Fatalf("insert grants: %v", err)
	}

	reg := metrics.NewRegistry(nil)
	fuzzyEng := fuzzy.NewEngine(store, reg)
	rec := analytics.NewRecorder(store, reg, 1024)
	t.Cleanup(rec.Close)
	anSvc := analytics.NewService(store)
	ctxAsm := contextasm.New(store)
	eng := search.NewEngine(store, nil)
	eng.Metrics = reg
	eng.Fuzzy = fuzzyEng
	eng.Analytics = rec
	ing := ingest.NewService(store, events.Noop())
	verifier, err := auth.NewMultiIssuerVerifier(ctx, nil, map[string]bool{"https://idp.test|admin": true}, true)
	if err != nil {
		t.Fatal(err)
	}
	authz := &auth.Authorizer{Store: store, Verifier: verifier}
	sqlExec := sqlquery.NewExecutor(store, eng)
	mcpH := delphimcp.NewHandler(store, authz, ing, eng, ctxAsm, sqlExec)

	srv := &api.Server{
		Store:      store,
		Auth:       authz,
		Ingest:     ing,
		Search:     eng,
		Context:    ctxAsm,
		Fuzzy:      fuzzyEng,
		Analytics:  anSvc,
		SQL:        sqlExec,
		MCPHandler: mcpH,
		Metrics:    reg,
	}
	handler, _ := srv.Handler()
	return store, col, eng, ctxAsm, fuzzyEng, rec, anSvc, handler, reg
}

func doAuthedJSON(t *testing.T, handler http.Handler, method, path, subject string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	if subject != "" {
		req.Header.Set("Authorization", "Bearer dev:https://idp.test|"+subject+"|"+subject)
	}
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	return rr
}

func TestFourFeaturesLivePG18(t *testing.T) {
	store, col, eng, ctxAsm, fuzzyEng, rec, _, handler, reg := setupFourFeaturesPG18(t)
	ctx := context.Background()
	pool := store.Pool

	// Seed realistic Osprey-style doc tree:
	// - parent_guide (public) -> child_guide_a (public, 5 chunks: c0..c4, 100 tokens each)
	// - parent_secret (secret) -> child_secret (public record, secret parent — must NEVER leak parent!)
	// - changelog_rec (public, 3 chunks)
	insertDoc := func(extID, parentExt, title, body, sourceKey, docKind, vis, filePath string, numChunks int, chunkTok int) {
		var pExt *string
		if parentExt != "" {
			p := parentExt
			pExt = &p
		}
		var recID int64
		fieldsJSON, _ := json.Marshal(map[string]string{
			"source_key": sourceKey,
			"doc_kind":   docKind,
			"visibility": vis,
			"file_path":  filePath,
		})
		if err := pool.QueryRow(ctx, fmt.Sprintf(`
			INSERT INTO %s (collection_id, external_id, parent_external_id, title, body, slot_k1, slot_k2, slot_k3, fields)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb)
			RETURNING id`, col.RecordsTable()),
			col.ID, extID, pExt, title, body, sourceKey, docKind, vis, fieldsJSON,
		).Scan(&recID); err != nil {
			t.Fatalf("insert record %s: %v", extID, err)
		}
		if numChunks > 0 {
			var setID int64
			if err := pool.QueryRow(ctx, fmt.Sprintf(`
				INSERT INTO %s (collection_id, record_id) VALUES ($1, $2) RETURNING id`, col.PassageSetsTable()),
				col.ID, recID,
			).Scan(&setID); err != nil {
				t.Fatalf("insert passage_set: %v", err)
			}
			_, _ = pool.Exec(ctx, fmt.Sprintf(`UPDATE %s SET current_set_id = $2 WHERE id = $1`, col.RecordsTable()), recID, setID)
			for i := 0; i < numChunks; i++ {
				txt := fmt.Sprintf("%s chunk %d: %s", extID, i, strings.Repeat("ripgrep regex guide ", 6))
				if _, err := pool.Exec(ctx, fmt.Sprintf(`
					INSERT INTO %s (collection_id, set_id, record_id, chunk_index, chunk_id, token_count, chunk_text)
					VALUES ($1, $2, $3, $4, $5, $6, $7)`, col.PassagesTable()),
					col.ID, setID, recID, i, fmt.Sprintf("c%d", i), chunkTok, txt,
				); err != nil {
					t.Fatalf("insert passage: %v", err)
				}
			}
		}
	}

	insertDoc("root_guide", "", "Ripgrep User Guide", strings.Repeat("Root guide intro. ", 25), "github:BurntSushi/ripgrep@14.1.1", "guide", "public", "GUIDE.md", 0, 0)
	insertDoc("sec_regex", "root_guide", "Regex Syntax", "Regex section", "github:BurntSushi/ripgrep@14.1.1", "guide", "public", "GUIDE.md", 5, 100)
	insertDoc("sec_changelog", "root_guide", "Changelog 14.1.1", "Changelog section", "github:BurntSushi/ripgrep@14.1.1", "changelog", "public", "CHANGELOG.md", 3, 100)
	insertDoc("secret_parent", "", "TOP SECRET", "CLASSIFIED PARENT CONTENT", "github:BurntSushi/ripgrep@14.1.1", "guide", "secret", "SECRET.md", 0, 0)
	insertDoc("child_of_secret", "secret_parent", "Public Child", "Public content", "github:BurntSushi/ripgrep@14.1.1", "reference", "public", "PUBLIC.md", 2, 100)

	// =========================================================================
	// 1. Batch Context Packing: dedup chunks + dedup ancestors + authz + bench
	// =========================================================================
	t.Run("BatchContextPackAndBench", func(t *testing.T) {
		// Two overlapping hits on sec_regex (c1 ±1 = c0,c1,c2 and c2 ±1 = c1,c2,c3) + sec_changelog (shares root_guide!)
		// + child_of_secret (must NOT leak secret_parent to reader) + missing_doc (skipped cleanly)
		rr := doAuthedJSON(t, handler, http.MethodPost, "/v1/collections/osprey.docs/context/pack", "reader", map[string]any{
			"items": []map[string]any{
				{"record_external_id": "sec_regex", "chunk_id": "c1"},
				{"record_external_id": "sec_regex", "chunk_id": "c2"},
				{"record_external_id": "sec_changelog", "chunk_id": "c0"},
				{"record_external_id": "child_of_secret", "chunk_id": "c0"},
				{"record_external_id": "secret_parent"},
				{"record_external_id": "does_not_exist"},
			},
			"expand_neighbors": 1,
			"include_parent":   true,
			"max_tokens":       2000,
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("pack status=%d body=%s", rr.Code, rr.Body.String())
		}
		var packed api.PackResultDTO
		if err := json.Unmarshal(rr.Body.Bytes(), &packed); err != nil {
			t.Fatal(err)
		}
		if packed.DedupedChunks != 2 {
			t.Fatalf("expected 2 deduped overlapping chunks (c1,c2), got %d", packed.DedupedChunks)
		}
		if packed.DedupedAncestors != 2 {
			t.Fatalf("expected 2 deduped shared ancestors (root_guide on sec_regex#2 and sec_changelog), got %d", packed.DedupedAncestors)
		}
		if packed.SkippedRecords != 2 {
			t.Fatalf("expected 2 skipped records (secret_parent + does_not_exist), got %d", packed.SkippedRecords)
		}
		if strings.Contains(rr.Body.String(), "CLASSIFIED") {
			t.Fatalf("SECURITY VIOLATION: secret parent body leaked to scoped reader!")
		}
		// Ensure strict citation resolution distinguishes omitted chunk_id, missing chunk_id, and stale version.
		rrMissing := doAuthedJSON(t, handler, http.MethodPost, "/v1/collections/osprey.docs/context", "reader", map[string]any{
			"record_external_id": "sec_regex",
			"chunk_id":           "nonexistent-passage",
			"expand_neighbors":   1,
		})
		if rrMissing.Code != http.StatusOK {
			t.Fatalf("strict missing context status=%d body=%s", rrMissing.Code, rrMissing.Body.String())
		}
		var missDTO api.ContextResultDTO
		if err := json.Unmarshal(rrMissing.Body.Bytes(), &missDTO); err != nil {
			t.Fatal(err)
		}
		if missDTO.Status != contextasm.StatusMissingPassage || len(missDTO.Chunks) != 0 || missDTO.MissingChunkID == nil || *missDTO.MissingChunkID != "nonexistent-passage" {
			t.Fatalf("expected missing_passage with empty chunks, got %+v", missDTO)
		}
		rrStale := doAuthedJSON(t, handler, http.MethodPost, "/v1/collections/osprey.docs/context", "reader", map[string]any{
			"record_external_id": "sec_regex",
			"expected_version":   "9999",
		})
		var staleDTO api.ContextResultDTO
		if err := json.Unmarshal(rrStale.Body.Bytes(), &staleDTO); err != nil {
			t.Fatal(err)
		}
		if staleDTO.Status != contextasm.StatusStaleVersion || len(staleDTO.Chunks) != 0 || staleDTO.Version == "9999" {
			t.Fatalf("expected stale_version with empty chunks, got %+v", staleDTO)
		}
		rrDoc := doAuthedJSON(t, handler, http.MethodPost, "/v1/collections/osprey.docs/context", "reader", map[string]any{
			"record_external_id": "sec_regex",
		})
		var docDTO api.ContextResultDTO
		if err := json.Unmarshal(rrDoc.Body.Bytes(), &docDTO); err != nil {
			t.Fatal(err)
		}
		if docDTO.Status != contextasm.StatusResolved || len(docDTO.Chunks) == 0 || docDTO.Chunks[0].ChunkIndex != 0 {
			t.Fatalf("expected document-level resolved starting at chunk 0, got %+v", docDTO)
		}
		rrPackStrict := doAuthedJSON(t, handler, http.MethodPost, "/v1/collections/osprey.docs/context/pack", "reader", map[string]any{
			"items": []map[string]any{
				{"record_external_id": "sec_regex", "chunk_id": "missing-id"},
				{"record_external_id": "sec_regex", "expected_version": "9999"},
				{"record_external_id": "sec_regex"},
			},
		})
		var packStrict api.PackResultDTO
		if err := json.Unmarshal(rrPackStrict.Body.Bytes(), &packStrict); err != nil {
			t.Fatal(err)
		}
		if packStrict.MissingPassages != 1 || packStrict.StaleVersions != 1 {
			t.Fatalf("expected 1 missing_passage and 1 stale_version, got %+v", packStrict)
		}
		// Ensure strict budget enforcement works
		rrTight := doAuthedJSON(t, handler, http.MethodPost, "/v1/collections/osprey.docs/context/pack", "reader", map[string]any{
			"items": []map[string]any{
				{"record_external_id": "sec_regex", "chunk_id": "c1"},
				{"record_external_id": "sec_changelog", "chunk_id": "c0"},
			},
			"expand_neighbors": 1,
			"include_parent":   true,
			"max_tokens":       250,
		})
		var tight api.PackResultDTO
		if err := json.Unmarshal(rrTight.Body.Bytes(), &tight); err != nil {
			t.Fatal(err)
		}
		if !tight.Truncated || tight.TotalTokens > 250 {
			t.Fatalf("expected truncated pack <=250 tokens, got truncated=%v tokens=%d", tight.Truncated, tight.TotalTokens)
		}

		// Benchmark: 5 sequential Assemble() calls vs 1 batched Pack() call (30 iterations)
		const iters = 30
		seqItems := []struct{ ext, cid string }{
			{"sec_regex", "c1"},
			{"sec_regex", "c2"},
			{"sec_regex", "c3"},
			{"sec_changelog", "c0"},
			{"child_of_secret", "c0"},
		}
		seqDurs := make([]float64, iters)
		var seqTokens int
		for i := 0; i < iters; i++ {
			t0 := time.Now()
			sumTok := 0
			for _, it := range seqItems {
				cid := it.cid
				res, err := ctxAsm.Assemble(ctx, col, contextasm.Request{
					RecordExternalID: it.ext,
					ChunkID:          &cid,
					ExpandNeighbors:  1,
					IncludeParent:    true,
					MaxTokens:        3000,
				})
				if err != nil {
					t.Fatal(err)
				}
				sumTok += res.TotalTokens
			}
			seqDurs[i] = float64(time.Since(t0).Microseconds()) / 1000.0
			seqTokens = sumTok
		}
		packItems := make([]contextasm.PackItemInput, 0, len(seqItems))
		for _, it := range seqItems {
			cid := it.cid
			packItems = append(packItems, contextasm.PackItemInput{RecordExternalID: it.ext, ChunkID: &cid})
		}
		packDurs := make([]float64, iters)
		var packTokens int
		for i := 0; i < iters; i++ {
			t0 := time.Now()
			res, err := ctxAsm.Pack(ctx, col, contextasm.PackRequest{
				Items:           packItems,
				ExpandNeighbors: 1,
				IncludeParent:   true,
				MaxTokens:       3000,
			})
			if err != nil {
				t.Fatal(err)
			}
			packDurs[i] = float64(time.Since(t0).Microseconds()) / 1000.0
			packTokens = res.TotalTokens
		}
		sort.Float64s(seqDurs)
		sort.Float64s(packDurs)
		p95Idx := (iters * 95) / 100
		t.Logf("BENCH context/pack vs 5x sequential Assemble (iters=%d): seq p50=%.2fms p95=%.2fms tokens=%d | pack p50=%.2fms p95=%.2fms tokens=%d (speedup=%.2fx, token_savings=%.1f%%)",
			iters,
			seqDurs[iters/2], seqDurs[p95Idx], seqTokens,
			packDurs[iters/2], packDurs[p95Idx], packTokens,
			seqDurs[iters/2]/max(0.001, packDurs[iters/2]),
			100.0*float64(seqTokens-packTokens)/float64(max(1, seqTokens)),
		)
		if packTokens >= seqTokens {
			t.Fatalf("expected deduplicated Pack tokens (%d) < sequential Assemble tokens (%d)", packTokens, seqTokens)
		}
	})

	// =========================================================================
	// 2. Online Field Reindex (sync + CAS-leased worker) + Throughput Benchmark
	// =========================================================================
	t.Run("OnlineFieldReindexAndBench", func(t *testing.T) {
		// Seed 1,000 additional records WITHOUT populating record_field_terms (simulating enabling fuzzy on existing data!)
		_, err := pool.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s (collection_id, external_id, title, body, slot_k1, slot_k2, slot_k3, fields)
			SELECT
				$1,
				'bulk_' || g,
				'Bulk Doc ' || g,
				'Body ' || g,
				'github:org/repo@1.0',
				CASE WHEN g %% 4 = 0 THEN 'changelog' WHEN g %% 3 = 0 THEN 'reference' ELSE 'guide' END,
				'public',
				jsonb_build_object('source_key', 'github:org/repo@1.0', 'doc_kind', 'guide', 'visibility', 'public', 'file_path', 'docs/module_' || g || '/GUIDE.md')
			FROM generate_series(1, 1000) AS g`, col.RecordsTable()), col.ID)
		if err != nil {
			t.Fatalf("seed 1000 records: %v", err)
		}
		// Insert an explicit non-targeted field term that online reindex MUST preserve!
		var secRegexID int64
		_ = pool.QueryRow(ctx, fmt.Sprintf(`SELECT id FROM %s WHERE external_id = 'sec_regex'`, col.RecordsTable())).Scan(&secRegexID)
		_, _ = pool.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s (collection_id, record_id, field_name, raw_value, norm_value, canonical_id)
			VALUES ($1, $2, 'custom_tag', 'KeepMe', 'keepme', 'tag:keep')`, col.FieldTermsTable()), col.ID, secRegexID)

		// Authz check: reader MUST get 403 on POST /fields/reindex
		rrDenied := doAuthedJSON(t, handler, http.MethodPost, "/v1/collections/osprey.docs/fields/reindex", "reader", map[string]any{"sync": true})
		if rrDenied.Code != http.StatusForbidden {
			t.Fatalf("expected 403 for non-admin reindex, got %d", rrDenied.Code)
		}

		// Run async enqueue + execute via real Worker.ProcessOne CAS-leased job!
		rrAsync := doAuthedJSON(t, handler, http.MethodPost, "/v1/collections/osprey.docs/fields/reindex", "admin", map[string]any{
			"fields":     []string{"file_path"},
			"batch_size": 250,
			"sync":       false,
		})
		if rrAsync.Code != http.StatusOK {
			t.Fatalf("async reindex status=%d body=%s", rrAsync.Code, rrAsync.Body.String())
		}
		var asyncDTO struct {
			RunID  string `json:"run_id"`
			Status string `json:"status"`
		}
		if err := json.Unmarshal(rrAsync.Body.Bytes(), &asyncDTO); err != nil {
			t.Fatal(err)
		}
		if asyncDTO.Status != "pending" {
			t.Fatalf("expected pending status, got %q", asyncDTO.Status)
		}

		t0 := time.Now()
		w := worker.New(store, nil, 100*time.Millisecond, nil)
		w.FieldReindexExec = fuzzyEng
		w.Metrics = reg
		worked, werr := w.ProcessOne(ctx)
		reindexDur := time.Since(t0)
		if !worked || werr != nil {
			t.Fatalf("worker ProcessOne worked=%v err=%v", worked, werr)
		}

		rrGet := doAuthedJSON(t, handler, http.MethodGet, "/v1/collections/osprey.docs/fields/reindex/"+asyncDTO.RunID, "admin", nil)
		if rrGet.Code != http.StatusOK {
			t.Fatalf("get reindex run status=%d body=%s", rrGet.Code, rrGet.Body.String())
		}
		var doneDTO struct {
			Status         string `json:"status"`
			RecordsScanned string `json:"records_scanned"`
			RecordsUpdated string `json:"records_updated"`
			TermsWritten   string `json:"terms_written"`
		}
		_ = json.Unmarshal(rrGet.Body.Bytes(), &doneDTO)
		if doneDTO.Status != "completed" || doneDTO.RecordsScanned != "1005" || doneDTO.TermsWritten != "1005" {
			t.Fatalf("unexpected completed reindex stats: %+v", doneDTO)
		}
		t.Logf("BENCH online field reindex (1005 records, batch=250, CAS-leased worker): %v (%.0f recs/sec)",
			reindexDur.Round(time.Millisecond), 1005.0/max(0.001, reindexDur.Seconds()))

		// Non-targeted explicit field term MUST still be intact!
		var kept int
		_ = pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s WHERE field_name = 'custom_tag' AND norm_value = 'keepme'`, col.FieldTermsTable())).Scan(&kept)
		if kept != 1 {
			t.Fatalf("expected custom_tag term preserved across targeted reindex, got %d", kept)
		}

		// List runs endpoint
		rrList := doAuthedJSON(t, handler, http.MethodGet, "/v1/collections/osprey.docs/fields/reindex", "admin", nil)
		if rrList.Code != http.StatusOK || !strings.Contains(rrList.Body.String(), asyncDTO.RunID) {
			t.Fatalf("list reindex runs unexpected: %d %s", rrList.Code, rrList.Body.String())
		}
	})

	// =========================================================================
	// 3. Query- & Fuzzy-Filter-Scoped Facets (Osprey doc_kind + zero-hit guard)
	// =========================================================================
	t.Run("FuzzyAndQueryScopedFacets", func(t *testing.T) {
		// Mandatory fuzzy filter on file_path="GUIDE.md" should scope doc_kind facets to ONLY records matching GUIDE.md
		rr := doAuthedJSON(t, handler, http.MethodPost, "/v1/collections/osprey.docs/search", "reader", map[string]any{
			"filters": []map[string]any{
				{"field": "file_path", "op": "exact", "value": "GUIDE.md"},
			},
			"facets": []map[string]any{
				{"field": "doc_kind", "limit": 10},
			},
			"limit": 10,
		})
		if rr.Code != http.StatusOK {
			t.Fatalf("fuzzy faceted search status=%d body=%s", rr.Code, rr.Body.String())
		}
		var res api.SearchResult
		if err := json.Unmarshal(rr.Body.Bytes(), &res); err != nil {
			t.Fatal(err)
		}
		dk, ok := res.Facets["doc_kind"]
		if !ok || len(dk.Buckets) != 1 || dk.Buckets[0].Value != "guide" || dk.Buckets[0].Count != 2 {
			t.Fatalf("expected doc_kind facet scoped to GUIDE.md -> [{guide 2}], got %+v", dk)
		}

		// Unmatched mandatory fuzzy filter MUST return zero hits AND empty facet buckets (never collection totals!)
		rrZero := doAuthedJSON(t, handler, http.MethodPost, "/v1/collections/osprey.docs/search", "reader", map[string]any{
			"filters": []map[string]any{
				{"field": "file_path", "op": "exact", "value": "DOES_NOT_EXIST_999.md"},
			},
			"facets": []map[string]any{
				{"field": "doc_kind", "scope": "query", "limit": 10},
			},
			"limit": 10,
		})
		if rrZero.Code != http.StatusOK {
			t.Fatalf("zero fuzzy search status=%d body=%s", rrZero.Code, rrZero.Body.String())
		}
		var zeroRes api.SearchResult
		_ = json.Unmarshal(rrZero.Body.Bytes(), &zeroRes)
		if len(zeroRes.Hits) != 0 {
			t.Fatalf("expected 0 hits, got %d", len(zeroRes.Hits))
		}
		zdk, ok := zeroRes.Facets["doc_kind"]
		if !ok || zdk.Domain != "query_match" || len(zdk.Buckets) != 0 {
			t.Fatalf("expected empty query_match doc_kind facet on zero-hit fuzzy filter, got %+v", zdk)
		}
	})

	// =========================================================================
	// 4. Search Quality & Zero-Hit Analytics + Authz + Retention
	// =========================================================================
	t.Run("SearchAnalytics", func(t *testing.T) {
		// Record a couple of realistic search events (including zero-hit and low-score) directly via engine Recorder
		lowScore := 0.008
		goodScore := 0.42
		rec.Record(analytics.QueryEvent{
			SearchID: uuid.NewString(), CollectionID: col.ID, ProfileName: "default",
			QueryText: "nonexistent symbol xyz", Mode: "hybrid", Outcome: "no_hits",
			HitCount: 0, LatencyMs: 14, HadFuzzyFilter: true,
		})
		rec.Record(analytics.QueryEvent{
			SearchID: uuid.NewString(), CollectionID: col.ID, ProfileName: "default",
			QueryText: "Nonexistent  Symbol XYZ", Mode: "hybrid", Outcome: "no_hits",
			HitCount: 0, LatencyMs: 16,
		})
		rec.Record(analytics.QueryEvent{
			SearchID: uuid.NewString(), CollectionID: col.ID, ProfileName: "default",
			QueryText: "weak match query", Mode: "hybrid", Outcome: "ok",
			HitCount: 2, TopScore: &lowScore, LatencyMs: 28,
		})
		rec.Record(analytics.QueryEvent{
			SearchID: uuid.NewString(), CollectionID: col.ID, ProfileName: "default",
			QueryText: "ripgrep regex guide", Mode: "lexical", Outcome: "ok",
			HitCount: 5, TopScore: &goodScore, Degraded: true, DegradedReason: "embed_unavailable", LatencyMs: 42,
		})
		if err := rec.Flush(ctx); err != nil {
			t.Fatalf("flush analytics: %v", err)
		}

		// Record feedback signal
		_, _ = pool.Exec(ctx, `
			INSERT INTO feedback_events (interaction_id, collection_id, record_external_id, issuer, subject, action)
			VALUES ('i1', $1, 'sec_regex', 'https://idp.test', 'reader', 'context_open'),
			       ('i2', $1, 'sec_regex', 'https://idp.test', 'reader', 'cite')`, col.ID)

		// Authz check: non-admin reader MUST get 403!
		rrDenied := doAuthedJSON(t, handler, http.MethodGet, "/v1/collections/osprey.docs/analytics?window_hours=24", "reader", nil)
		if rrDenied.Code != http.StatusForbidden {
			t.Fatalf("expected 403 for non-admin analytics, got %d", rrDenied.Code)
		}

		rr := doAuthedJSON(t, handler, http.MethodGet, "/v1/collections/osprey.docs/analytics?window_hours=24&limit=10", "admin", nil)
		if rr.Code != http.StatusOK {
			t.Fatalf("analytics status=%d body=%s", rr.Code, rr.Body.String())
		}
		var rep analytics.Report
		if err := json.Unmarshal(rr.Body.Bytes(), &rep); err != nil {
			t.Fatal(err)
		}
		if rep.TotalSearches < 6 {
			t.Fatalf("expected >=6 logged searches (4 synthetic + 2 from facets test), got %d", rep.TotalSearches)
		}
		if rep.ZeroHitCount < 3 {
			t.Fatalf("expected >=3 zero-hit searches, got %d", rep.ZeroHitCount)
		}
		if rep.DegradedCount != 1 {
			t.Fatalf("expected 1 degraded search, got %d", rep.DegradedCount)
		}
		if len(rep.TopZeroHitQueries) == 0 || rep.TopZeroHitQueries[0].Query != "nonexistent symbol xyz" || rep.TopZeroHitQueries[0].Count != 2 {
			t.Fatalf("expected normalized zero-hit query count=2, got %+v", rep.TopZeroHitQueries)
		}
		if len(rep.TopLowScoreQueries) == 0 || rep.TopLowScoreQueries[0].Query != "weak match query" {
			t.Fatalf("expected weak match query in low_score list, got %+v", rep.TopLowScoreQueries)
		}
		if rep.Feedback.ContextOpens != 1 || rep.Feedback.Cites != 1 {
			t.Fatalf("unexpected feedback summary: %+v", rep.Feedback)
		}

		// Verify retention purge helper works
		purged, err := analytics.NewService(store).PurgeBefore(ctx, time.Now().UTC().Add(time.Hour))
		if err != nil || purged < 6 {
			t.Fatalf("PurgeBefore purged=%d err=%v", purged, err)
		}
		t.Logf("ANALYTICS verified: total=%d zero_hits=%d (%.1f%%) degraded=%d p50=%.1fms p95=%.1fms",
			rep.TotalSearches, rep.ZeroHitCount, rep.ZeroHitRate*100, rep.DegradedCount, rep.P50Ms, rep.P95Ms)
	})

	// =========================================================================
	// 5. Ensure search engine still passes smoke check with zero-panic & MCP pack_context
	// =========================================================================
	_ = eng
	t.Run("MCPPackContext", func(t *testing.T) {
		body := map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"method":  "tools/call",
			"params": map[string]any{
				"name": "pack_context",
				"arguments": map[string]any{
					"collection":       "osprey.docs",
					"expand_neighbors": 1,
					"include_parent":   true,
					"max_tokens":       1500,
					"items": []map[string]any{
						{"external_id": "sec_regex", "chunk_id": "c1"},
						{"external_id": "sec_regex", "chunk_id": "c2"},
					},
				},
			},
		}
		raw, _ := json.Marshal(body)
		req := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set("Authorization", "Bearer dev:https://idp.test|reader|reader")
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `\"deduped_chunks\": 2`) {
			t.Fatalf("MCP pack_context failed: status=%d body=%s", rr.Code, rr.Body.String())
		}
	})

	// Verify Prometheus metrics rendered cleanly
	rendered := string(reg.Render(ctx))
	for _, metricName := range []string{
		"delphi_context_pack_duration_seconds",
		"delphi_context_pack_deduped_chunks_total",
		"delphi_analytics_dropped_total",
		`kind="reindex_fields"`,
	} {
		if !strings.Contains(rendered, metricName) {
			t.Fatalf("expected metric %q in /metrics output", metricName)
		}
	}
}
