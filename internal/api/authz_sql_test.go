package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shedrachokonofua/delphi/internal/api"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/config"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/events"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	delphimcp "github.com/shedrachokonofua/delphi/internal/mcp"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/sqlquery"
	sqlschema "github.com/shedrachokonofua/delphi/sql"
)

type stubSQLSearcher struct{}

func (stubSQLSearcher) Search(_ context.Context, col *db.Collection, req search.Request) (*search.Response, error) {
	if col.Name == "daimyo.notes" {
		return &search.Response{
			Hits: []search.Hit{
				{RecordExternalID: "doc-acme-1", Score: 0.91},
				{RecordExternalID: "doc-acme-2", Score: 0.42},
			},
		}, nil
	}
	return &search.Response{}, nil
}

func startEphemeralPG(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("skipping local initdb test when running as root")
	}
	initdbBin, err := exec.LookPath("initdb")
	if err != nil {
		t.Skip("initdb not found in PATH")
	}
	pgBin, err := exec.LookPath("postgres")
	if err != nil {
		t.Skip("postgres not found in PATH")
	}
	tmpDir := t.TempDir()
	dataDir := filepath.Join(tmpDir, "pgdata")
	sockDir := filepath.Join(tmpDir, "sock")
	if err := os.MkdirAll(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(initdbBin, "-D", dataDir, "-A", "trust", "-U", "delphi", "--no-locale", "-E", "UTF8").CombinedOutput(); err != nil {
		t.Fatalf("initdb: %v\n%s", err, string(out))
	}
	pgCmd := exec.Command(pgBin, "-D", dataDir, "-k", sockDir, "-h", "", "-c", "fsync=off", "-c", "synchronous_commit=off", "-c", "max_connections=32")
	logPath := filepath.Join(tmpDir, "postgres.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	pgCmd.Stdout, pgCmd.Stderr = logFile, logFile
	if err := pgCmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- pgCmd.Wait(); _ = logFile.Close() }()
	t.Cleanup(func() {
		_ = pgCmd.Process.Signal(os.Interrupt)
		select {
		case <-exited:
		case <-time.After(5 * time.Second):
			_ = pgCmd.Process.Kill()
			<-exited
		}
	})
	dsn := fmt.Sprintf("postgres://delphi@localhost/postgres?host=%s&sslmode=disable", url.QueryEscape(sockDir))
	ctx := context.Background()
	// Under -race, with every package's tests starting at once, a CI runner can take well over 10 s.
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-exited:
			exited <- err // for the cleanup
			out, _ := os.ReadFile(logPath)
			t.Fatalf("ephemeral postgres exited during startup: %v\n%s", err, out)
		default:
		}
		p, err := pgxpool.New(ctx, dsn)
		if err == nil {
			if p.Ping(ctx) == nil {
				t.Cleanup(func() { p.Close() })
				return p
			}
			p.Close()
		}
		time.Sleep(100 * time.Millisecond)
	}
	out, _ := os.ReadFile(logPath)
	t.Fatalf("ephemeral postgres did not start within 60s\n%s", out)
	return nil
}

func doReq(t *testing.T, ts *httptest.Server, method, path, tok string, body any) (*http.Response, map[string]any) {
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
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp, out
}

func callMCP(t *testing.T, ts *httptest.Server, tok, sessionID string, payload map[string]any) (*http.Response, string) {
	t.Helper()
	raw, _ := json.Marshal(payload)
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/mcp", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	if sessionID != "" {
		req.Header.Set("Mcp-Session-Id", sessionID)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, string(b)
}

func TestHTTPAndMCPAuthzAndSQLRoutes(t *testing.T) {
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
CREATE TABLE passages (collection_id INT NOT NULL, id BIGINT GENERATED ALWAYS AS IDENTITY, set_id BIGINT NOT NULL, record_id BIGINT NOT NULL, chunk_index INT NOT NULL DEFAULT 0, chunk_id TEXT NOT NULL DEFAULT 'c0', token_count INT NOT NULL DEFAULT 10, chunk_text TEXT NOT NULL DEFAULT '', provenance JSONB NOT NULL DEFAULT '{}'::jsonb, modality TEXT NOT NULL DEFAULT 'text', media_uri TEXT, media_mime TEXT, media_sha256 TEXT, derived_text TEXT, locator JSONB NOT NULL DEFAULT '{}'::jsonb, PRIMARY KEY (collection_id, id)) PARTITION BY LIST (collection_id);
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
`)
	if err != nil {
		t.Fatalf("bootstrap tables: %v", err)
	}
	if _, err := pool.Exec(ctx, sqlschema.Migration0010SQL+"\n"+sqlschema.Migration0012SQL); err != nil {
		t.Fatalf("apply collection migrations: %v", err)
	}

	// Provision 2 collections manually (no bm25/pgvector needed for these tests)
	schemaRaw, _ := json.Marshal(map[string]db.FieldDef{
		"org":      {Type: "keyword", Slot: "slot_k1", Filterable: true},
		"is_bulk":  {Type: "bool", Slot: "slot_b1", Filterable: true},
		"priority": {Type: "int64", Slot: "slot_i1", Filterable: true},
	})
	var colID, col2ID int
	if err := pool.QueryRow(ctx, `INSERT INTO collections(name, field_schema, active_generation) VALUES ('daimyo.notes', $1, 1) RETURNING id`, schemaRaw).Scan(&colID); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO collections(name, field_schema, active_generation) VALUES ('daimyo.temp', $1, 2) RETURNING id`, schemaRaw).Scan(&col2ID); err != nil {
		t.Fatal(err)
	}
	for _, cid := range []int{colID, col2ID} {
		_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE records_c%d PARTITION OF records FOR VALUES IN (%d)`, cid, cid))
		_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE passage_sets_c%d PARTITION OF passage_sets FOR VALUES IN (%d)`, cid, cid))
		_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE passages_c%d PARTITION OF passages FOR VALUES IN (%d)`, cid, cid))
	}
	_, _ = pool.Exec(ctx, `CREATE TABLE passage_bits_g1 PARTITION OF passage_bits FOR VALUES IN (1)`)
	_, _ = pool.Exec(ctx, `CREATE TABLE passage_vectors_g1 PARTITION OF passage_vectors FOR VALUES IN (1)`)
	_, _ = pool.Exec(ctx, `CREATE TABLE passage_bits_g2 PARTITION OF passage_bits FOR VALUES IN (2)`)
	_, _ = pool.Exec(ctx, `CREATE TABLE passage_vectors_g2 PARTITION OF passage_vectors FOR VALUES IN (2)`)

	// Insert acme & beta records (including parent relationship where child is acme and parent is beta!)
	_, err = pool.Exec(ctx, `
		INSERT INTO records (collection_id, external_id, parent_external_id, title, body, tags, occurred_at, slot_k1, slot_b1, slot_i1, fields) VALUES
		($1, 'doc-beta-parent', NULL, 'Beta Secret Parent', 'Secret beta content', ARRAY['beta'], '2026-12-01T00:00:00Z', 'beta', false, 1, '{"org":"beta"}'),
		($1, 'doc-acme-1', 'doc-beta-parent', 'Acme Doc One', 'Postgres analytical SQL query engine', ARRAY['postgres','sql'], '2026-12-10T00:00:00Z', 'acme', false, 10, '{"org":"acme"}'),
		($1, 'doc-acme-2', 'doc-acme-1', 'Acme Doc Two', 'Window functions and CTEs in Postgres', ARRAY['postgres'], '2026-12-11T00:00:00Z', 'acme', true, 20, '{"org":"acme"}')
	`, colID)
	if err != nil {
		t.Fatal(err)
	}
	// Create a big-body row in daimyo.temp to verify 240 KiB byte truncation
	bigBody := strings.Repeat("A", 130*1024)
	_, err = pool.Exec(ctx, `
		INSERT INTO records (collection_id, external_id, title, body, slot_k1) VALUES
		($1, 'big-1', 'Big 1', $2, 'acme'),
		($1, 'big-2', 'Big 2', $2, 'acme'),
		($1, 'big-3', 'Big 3', $2, 'acme')
	`, col2ID, bigBody)
	if err != nil {
		t.Fatal(err)
	}

	store := &db.Store{Pool: pool}
	verifier, err := auth.NewMultiIssuerVerifierWithPatterns(
		ctx,
		nil,
		[]config.OIDCProviderConfig{{Issuer: "https://daimyo.home.shdr.ch/orgs/{org}", Audience: "delphi"}},
		map[string]bool{"https://auth.example.com|admin": true},
		true,
	)
	if err != nil {
		t.Fatal(err)
	}
	authz := &auth.Authorizer{Store: store, Verifier: verifier}
	ing := ingest.NewService(store, events.Noop())
	ctxAsm := contextasm.New(store)
	reg := metrics.NewRegistry(metrics.NewStoreStatsSource(store))
	sqlExec := sqlquery.NewExecutor(store, stubSQLSearcher{})
	sqlExec.Metrics = reg

	srv := &api.Server{
		Store:      store,
		Auth:       authz,
		Ingest:     ing,
		Context:    ctxAsm,
		SQL:        sqlExec,
		MCPHandler: delphimcp.NewHandler(store, authz, ing, nil, ctxAsm, sqlExec),
		Metrics:    reg,
	}
	h, _ := srv.Handler()
	ts := httptest.NewServer(h)
	defer ts.Close()

	adminTok := "dev:https://auth.example.com|admin|admin"
	acmeReaderTok := `dev:https://daimyo.home.shdr.ch/orgs/acme|alice|member|{"org_claim":"acme"}`
	acmeNoClaimTok := `dev:https://daimyo.home.shdr.ch/orgs/acme|bob|claim-reader`
	acmeAdminTok := `dev:https://daimyo.home.shdr.ch/orgs/acme|acme-admin|ops`

	// 1. Namespace grant routes: non-admin rejected (403), invalid prefix rejected (422), admin succeeds!
	resp, _ := doReq(t, ts, http.MethodGet, "/v1/namespace-grants", acmeReaderTok, nil)
	if resp.StatusCode != 403 {
		t.Fatalf("expected 403 for non-admin list namespace grants, got %d", resp.StatusCode)
	}
	resp, _ = doReq(t, ts, http.MethodPut, "/v1/namespace-grants", adminTok, map[string]any{
		"prefix": "daimyo", "issuer": "https://daimyo.home.shdr.ch/orgs/{org}",
		"principal_type": "role", "principal_value": "member", "permission": "read",
	})
	if resp.StatusCode != 422 {
		t.Fatalf("expected 422 for prefix without delimiter, got %d", resp.StatusCode)
	}
	resp, _ = doReq(t, ts, http.MethodPut, "/v1/namespace-grants", adminTok, map[string]any{
		"prefix":             "daimyo.",
		"issuer":             "https://daimyo.home.shdr.ch/orgs/{org}",
		"principal_type":     "role",
		"principal_value":    "member",
		"permission":         "read",
		"max_egress_allowed": false,
		"scope_filter":       map[string]any{"field": "org", "op": "eq", "string_value": "${iss.org}"},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200 upsert namespace grant, got %d", resp.StatusCode)
	}
	resp, _ = doReq(t, ts, http.MethodPut, "/v1/namespace-grants", adminTok, map[string]any{
		"prefix":             "daimyo.",
		"issuer":             "https://daimyo.home.shdr.ch/orgs/acme",
		"principal_type":     "subject",
		"principal_value":    "acme-admin",
		"permission":         "admin",
		"max_egress_allowed": false,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200 upsert admin namespace grant, got %d", resp.StatusCode)
	}
	resp, nsBody := doReq(t, ts, http.MethodGet, "/v1/namespace-grants", adminTok, nil)
	if resp.StatusCode != 200 || len(nsBody["grants"].([]any)) != 2 {
		t.Fatalf("expected 2 namespace grants, got %d %v", resp.StatusCode, nsBody)
	}

	// 2. Grant with ${jwt.org_claim} via PUT /v1/collections/{col}/grants (delegated acme-admin!)
	resp, _ = doReq(t, ts, http.MethodPut, "/v1/collections/daimyo.notes/grants", acmeAdminTok, map[string]any{
		"issuer":          "https://daimyo.home.shdr.ch/orgs/acme",
		"principal_type":  "role",
		"principal_value": "claim-reader",
		"permission":      "read",
		"scope_filter":    map[string]any{"field": "org", "op": "eq", "string_value": "${jwt.org_claim}"},
	})
	if resp.StatusCode != 200 {
		t.Fatalf("expected delegated admin PUT grant to succeed, got %d", resp.StatusCode)
	}

	// Fail-closed: acmeNoClaimTok lacks org_claim -> MUST get 403 on SQL and getRecord!
	resp, _ = doReq(t, ts, http.MethodGet, "/v1/collections/daimyo.notes/records/doc-acme-1", acmeNoClaimTok, nil)
	if resp.StatusCode != 403 {
		t.Fatalf("expected 403 fail-closed when JWT claim missing, got %d", resp.StatusCode)
	}

	// 3. Egress escalation guard on PUT /v1/collections/{col}: acmeAdminTok has max_egress_allowed=false!
	egTrue := true
	resp, _ = doReq(t, ts, http.MethodPut, "/v1/collections/daimyo.notes", acmeAdminTok, map[string]any{
		"description":    "trying to enable egress",
		"egress_allowed": &egTrue,
	})
	if resp.StatusCode != 403 {
		t.Fatalf("expected 403 blocking egress_allowed false->true without max_egress_allowed, got %d", resp.StatusCode)
	}

	// 4. Scoped GetRecord & LookupRecord: in-scope returns 200, out-of-scope returns 404 (no existence leak!)
	resp, rec1 := doReq(t, ts, http.MethodGet, "/v1/collections/daimyo.notes/records/doc-acme-1", acmeReaderTok, nil)
	if resp.StatusCode != 200 || rec1["external_id"] != "doc-acme-1" {
		t.Fatalf("expected 200 for in-scope doc-acme-1, got %d %v", resp.StatusCode, rec1)
	}
	resp, _ = doReq(t, ts, http.MethodGet, "/v1/collections/daimyo.notes/records/doc-beta-parent", acmeReaderTok, nil)
	if resp.StatusCode != 404 {
		t.Fatalf("expected 404 for out-of-scope doc-beta-parent on GET, got %d", resp.StatusCode)
	}
	resp, _ = doReq(t, ts, http.MethodPost, "/v1/collections/daimyo.notes/records/lookup", acmeReaderTok, map[string]any{"external_id": "doc-beta-parent"})
	if resp.StatusCode != 404 {
		t.Fatalf("expected 404 for out-of-scope doc-beta-parent on lookup, got %d", resp.StatusCode)
	}

	// 5. Scoped Context Assembly: target out-of-scope -> 404; in-scope child with out-of-scope parent -> parent hidden (0 ancestors);
	// in-scope child (doc-acme-2) with in-scope parent (doc-acme-1) whose parent is out-of-scope (doc-beta-parent) -> ONLY 1 ancestor (doc-acme-1)!
	resp, _ = doReq(t, ts, http.MethodPost, "/v1/collections/daimyo.notes/context", acmeReaderTok, map[string]any{
		"record_external_id": "doc-beta-parent", "include_parent": true,
	})
	if resp.StatusCode != 404 {
		t.Fatalf("expected 404 for out-of-scope context target, got %d", resp.StatusCode)
	}
	resp, ctxBody := doReq(t, ts, http.MethodPost, "/v1/collections/daimyo.notes/context", acmeReaderTok, map[string]any{
		"record_external_id": "doc-acme-2", "include_parent": true, "max_parent_depth": 4,
	})
	if resp.StatusCode != 200 {
		t.Fatalf("expected 200 context for doc-acme-2, got %d %v", resp.StatusCode, ctxBody)
	}
	ancs := ctxBody["ancestors"].([]any)
	if len(ancs) != 1 || ancs[0].(map[string]any)["external_id"] != "doc-acme-1" {
		t.Fatalf("expected ONLY in-scope ancestor doc-acme-1 (NOT doc-beta-parent!), got %v", ancs)
	}

	// 6. Analytical SQL HTTP routes: schema, single-collection SQL + delphi_score, cross-collection SQL, byte truncation, and 422 on unsafe SQL!
	resp, schBody := doReq(t, ts, http.MethodGet, "/v1/collections/daimyo.notes/sql/schema", acmeReaderTok, nil)
	if resp.StatusCode != 200 || schBody["collection"] != "daimyo.notes" {
		t.Fatalf("GET sql/schema failed: %d %v", resp.StatusCode, schBody)
	}
	resp, sqlBody := doReq(t, ts, http.MethodPost, "/v1/collections/daimyo.notes/sql", acmeReaderTok, map[string]any{
		"sql": `WITH scored AS (
			SELECT external_id, title, priority, delphi_score('analytical sql') AS sc
			FROM records
		)
		SELECT external_id, title, priority, sc,
		       COUNT(*) FILTER (WHERE priority >= 10) OVER () AS high_pri_count
		FROM scored
		ORDER BY sc DESC`,
	})
	if resp.StatusCode != 200 || int(sqlBody["row_count"].(float64)) != 2 {
		t.Fatalf("POST /sql failed %d: %v", resp.StatusCode, sqlBody)
	}

	// Unsafe SQL MUST return 422
	resp, _ = doReq(t, ts, http.MethodPost, "/v1/collections/daimyo.notes/sql", acmeReaderTok, map[string]any{
		"sql": "SELECT pg_sleep(10)",
	})
	if resp.StatusCode != 422 {
		t.Fatalf("expected 422 for pg_sleep, got %d", resp.StatusCode)
	}

	// 240 KiB MaxQueryBytes truncation check on daimyo.temp (3 x 130 KiB rows -> truncates cleanly!)
	resp, bigBodyRes := doReq(t, ts, http.MethodPost, "/v1/collections/daimyo.temp/sql", acmeReaderTok, map[string]any{
		"sql": "SELECT external_id, body FROM records ORDER BY external_id",
	})
	if resp.StatusCode != 200 || bigBodyRes["truncated"] != true || int(bigBodyRes["row_count"].(float64)) >= 3 {
		t.Fatalf("expected 240 KiB byte-cap truncation (<3 rows, truncated=true), got %d count=%v trunc=%v", resp.StatusCode, bigBodyRes["row_count"], bigBodyRes["truncated"])
	}

	// Cross-collection POST /v1/sql
	resp, crossBody := doReq(t, ts, http.MethodPost, "/v1/sql", acmeReaderTok, map[string]any{
		"sql": `SELECT 'notes' AS src, COUNT(*) AS n FROM daimyo_notes UNION ALL SELECT 'temp' AS src, COUNT(*) AS n FROM "daimyo.temp" ORDER BY src`,
	})
	if resp.StatusCode != 200 || int(crossBody["row_count"].(float64)) != 2 {
		t.Fatalf("POST /v1/sql failed %d: %v", resp.StatusCode, crossBody)
	}

	// 7. MCP tools: initialize -> tools/list (all 6 tools) -> sql_schema + sql_query + get_record (scoped!)
	initResp, initBody := callMCP(t, ts, acmeReaderTok, "", map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
		"params": map[string]any{
			"protocolVersion": "2025-03-26",
			"capabilities":    map[string]any{},
			"clientInfo":      map[string]any{"name": "test", "version": "0.1.0"},
		},
	})
	if initResp.StatusCode != 200 || !strings.Contains(initBody, "delphi") {
		t.Fatalf("MCP initialize failed %d: %s", initResp.StatusCode, initBody)
	}
	sessID := initResp.Header.Get("Mcp-Session-Id")

	listResp, listBody := callMCP(t, ts, acmeReaderTok, sessID, map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/list",
	})
	if listResp.StatusCode != 200 || !strings.Contains(listBody, "sql_query") || !strings.Contains(listBody, "sql_schema") {
		t.Fatalf("MCP tools/list missing sql tools: %d %s", listResp.StatusCode, listBody)
	}

	sqlCallResp, sqlCallBody := callMCP(t, ts, acmeReaderTok, sessID, map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{
			"name": "sql_query",
			"arguments": map[string]any{
				"collection": "daimyo.notes",
				"sql":        "SELECT external_id, delphi_score('analytical sql') AS score FROM records ORDER BY score DESC",
			},
		},
	})
	if sqlCallResp.StatusCode != 200 || !strings.Contains(sqlCallBody, "doc-acme-1") || strings.Contains(sqlCallBody, "doc-beta-parent") {
		t.Fatalf("MCP sql_query unexpected response %d: %s", sqlCallResp.StatusCode, sqlCallBody)
	}

	// 7b. Stateless HA MCP: spin up a completely fresh second pod handler with zero shared session state
	// and execute tools/call directly without any prior initialize or Mcp-Session-Id!
	srvPodB := &api.Server{
		Store:      store,
		Auth:       authz,
		Ingest:     ing,
		Context:    ctxAsm,
		SQL:        sqlExec,
		MCPHandler: delphimcp.NewHandler(store, authz, ing, nil, ctxAsm, sqlExec),
		Metrics:    reg,
	}
	hPodB, _ := srvPodB.Handler()
	tsPodB := httptest.NewServer(hPodB)
	defer tsPodB.Close()

	podBCallResp, podBCallBody := callMCP(t, tsPodB, acmeReaderTok, "", map[string]any{
		"jsonrpc": "2.0", "id": 99, "method": "tools/call",
		"params": map[string]any{
			"name": "sql_query",
			"arguments": map[string]any{
				"collection": "daimyo.notes",
				"sql":        "SELECT external_id FROM records ORDER BY external_id",
			},
		},
	})
	if podBCallResp.StatusCode != 200 || !strings.Contains(podBCallBody, "doc-acme-1") || strings.Contains(podBCallBody, "doc-beta-parent") {
		t.Fatalf("stateless Pod B MCP tools/call failed %d: %s", podBCallResp.StatusCode, podBCallBody)
	}

	// Verify HTTP & SQL metrics were captured without collection-name cardinality leakage.
	prom := string(reg.Render(ctx))
	for _, want := range []string{
		`delphi_http_requests_total{method="POST",route="/v1/collections/{col}/sql",status_class="2xx"}`,
		`delphi_http_requests_total{method="POST",route="/mcp",status_class="2xx"}`,
		`delphi_sql_queries_total{mode="single",status="ok"}`,
		`delphi_sql_queries_total{mode="cross",status="ok"}`,
	} {
		if !strings.Contains(prom, want) {
			t.Fatalf("missing metric %q in API metrics render:\n%s", want, prom)
		}
	}
	if strings.Contains(prom, "daimyo.notes") || strings.Contains(prom, "doc-acme-1") {
		t.Fatalf("high-cardinality collection or record ID leaked into HTTP metrics:\n%s", prom)
	}

	// 8. Delegated admin DELETE /v1/collections/{col} deletes daimyo.temp cleanly!
	resp, delCol := doReq(t, ts, http.MethodDelete, "/v1/collections/daimyo.temp", acmeAdminTok, nil)
	if resp.StatusCode != 200 || delCol["deleted"] != true {
		t.Fatalf("DELETE /v1/collections/daimyo.temp failed %d: %v", resp.StatusCode, delCol)
	}

	// 9. DELETE /v1/namespace-grants (global admin)
	resp, delNS := doReq(t, ts, http.MethodDelete, "/v1/namespace-grants", adminTok, map[string]any{
		"prefix": "daimyo.", "issuer": "https://daimyo.home.shdr.ch/orgs/acme",
		"principal_type": "subject", "principal_value": "acme-admin", "permission": "admin",
	})
	if resp.StatusCode != 200 || delNS["deleted"] != true {
		t.Fatalf("DELETE /v1/namespace-grants failed %d: %v", resp.StatusCode, delNS)
	}
}
