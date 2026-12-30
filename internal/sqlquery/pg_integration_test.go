package sqlquery_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/config"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/sqlquery"
	sqlschema "github.com/shedrachokonofua/delphi/sql"
)

type stubSearcher struct {
	hitsByKey map[string][]search.Hit
	calls     []search.Request
}

func (s *stubSearcher) Search(_ context.Context, col *db.Collection, req search.Request) (*search.Response, error) {
	s.calls = append(s.calls, req)
	q := ""
	if req.Query != nil {
		q = *req.Query
	}
	key := col.Name + "|" + q + "|" + req.Profile + "|" + req.ScopeHash
	hits := s.hitsByKey[key]
	if hits == nil {
		hits = s.hitsByKey[col.Name+"|"+q+"|"+req.Profile]
	}
	return &search.Response{Hits: hits}, nil
}

// startLocalPG18 launches an ephemeral PostgreSQL 18 instance over a Unix socket in t.TempDir()
// so analytical SQL + authz metadata queries are tested against real PostgreSQL 18 without Docker!
func startLocalPG18(t *testing.T) (*pgxpool.Pool, string) {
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

	cmd := exec.Command(initdbBin, "-D", dataDir, "-A", "trust", "-U", "delphi", "--no-locale", "-E", "UTF8")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("initdb failed: %v\n%s", err, string(out))
	}

	pgCmd := exec.Command(pgBin,
		"-D", dataDir,
		"-k", sockDir,
		"-h", "",
		"-c", "fsync=off",
		"-c", "synchronous_commit=off",
		"-c", "max_connections=32",
	)
	if err := pgCmd.Start(); err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() {
		_ = pgCmd.Process.Signal(os.Interrupt)
		done := make(chan error, 1)
		go func() { done <- pgCmd.Wait() }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			_ = pgCmd.Process.Kill()
			<-done
		}
	})

	dsn := fmt.Sprintf("postgres://delphi@localhost/postgres?host=%s&sslmode=disable", url.QueryEscape(sockDir))
	ctx := context.Background()
	var pool *pgxpool.Pool
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		p, err := pgxpool.New(ctx, dsn)
		if err == nil {
			if perr := p.Ping(ctx); perr == nil {
				pool = p
				break
			}
			p.Close()
		}
		time.Sleep(100 * time.Millisecond)
	}
	if pool == nil {
		t.Fatalf("postgres failed to accept connections on %s", sockDir)
	}
	t.Cleanup(func() { pool.Close() })
	return pool, dsn
}

func bootstrapCoreSQLTables(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	ddl := `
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
CREATE TABLE passages (
  collection_id INT NOT NULL,
  id            BIGINT GENERATED ALWAYS AS IDENTITY,
  set_id        BIGINT NOT NULL,
  record_id     BIGINT NOT NULL,
  chunk_id      TEXT NOT NULL DEFAULT 'c0',
  modality      TEXT NOT NULL DEFAULT 'text',
  media_uri     TEXT,
  media_mime    TEXT,
  media_sha256  TEXT,
  derived_text  TEXT,
  locator       JSONB NOT NULL DEFAULT '{}'::jsonb,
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
`
	if _, err := pool.Exec(ctx, ddl); err != nil {
		t.Fatalf("bootstrap core SQL tables: %v", err)
	}
	if _, err := pool.Exec(ctx, sqlschema.Migration0010SQL+"\n"+sqlschema.Migration0012SQL); err != nil {
		t.Fatalf("apply collection migrations: %v", err)
	}
}

func TestLivePG18AuthzAndAnalyticalSQL(t *testing.T) {
	pool, dsn := startLocalPG18(t)
	ctx := context.Background()
	bootstrapCoreSQLTables(t, ctx, pool)

	store := &db.Store{Pool: pool}
	if err := store.OpenReadOnly(ctx, dsn, 4); err != nil {
		t.Fatalf("OpenReadOnly: %v", err)
	}
	defer store.Close()

	// Create 3 collections: daimyo.memory (id=1), pharos.books (id=2), secret.vault (id=3)
	schema1 := map[string]db.FieldDef{
		"org":        {Type: "keyword", Slot: "slot_k1", Filterable: true},
		"owner":      {Type: "keyword", Slot: "slot_k2", Filterable: true},
		"is_bulk":    {Type: "bool", Slot: "slot_b1", Filterable: true},
		"score_num":  {Type: "int64", Slot: "slot_i1", Filterable: true},
		"custom_lbl": {Type: "keyword", Filterable: true}, // unslotted JSONB!
	}
	s1Raw, _ := json.Marshal(schema1)
	p1Raw, _ := json.Marshal(map[string]db.QueryProfile{
		"default": {Mode: "hybrid", Target: "passages", JudgeProvider: "none"},
		"judged":  {Mode: "hybrid", Target: "passages", JudgeProvider: "local_rerank"},
	})
	var c1ID, c2ID, c3ID int
	if err := pool.QueryRow(ctx, `INSERT INTO collections(name, field_schema, profiles) VALUES ('daimyo.memory', $1, $2) RETURNING id`, s1Raw, p1Raw).Scan(&c1ID); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO collections(name, field_schema, profiles) VALUES ('pharos.books', '{}'::jsonb, $1) RETURNING id`, p1Raw).Scan(&c2ID); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `INSERT INTO collections(name, field_schema, profiles) VALUES ('secret.vault', '{}'::jsonb, $1) RETURNING id`, p1Raw).Scan(&c3ID); err != nil {
		t.Fatal(err)
	}
	for _, cid := range []int{c1ID, c2ID, c3ID} {
		if _, err := pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE records_c%d PARTITION OF records FOR VALUES IN (%d)`, cid, cid)); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE passage_sets_c%d PARTITION OF passage_sets FOR VALUES IN (%d)`, cid, cid)); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE passages_c%d PARTITION OF passages FOR VALUES IN (%d)`, cid, cid)); err != nil {
			t.Fatal(err)
		}
	}

	// Seed records across orgs + deleted tombstone + links (authorized & unauthorized targets!)
	_, err := pool.Exec(ctx, `
		INSERT INTO records (collection_id, external_id, title, body, tags, occurred_at, slot_k1, slot_k2, slot_b1, slot_i1, fields, derived, deleted) VALUES
		($1, 'm1', 'Postgres Partitioning', 'Deep dive on list partitions', ARRAY['postgres','sql'], '2026-12-10T10:00:00Z', 'acme', 'alice', false, 10, '{"custom_lbl":"alpha"}', '{"tier":"gold"}', false),
		($1, 'm2', 'Ceph WAL Tuning', 'NVMe WAL guide', ARRAY['storage'], '2026-12-11T10:00:00Z', 'acme', 'bob', false, 20, '{"custom_lbl":"beta"}', '{"tier":"silver"}', false),
		($1, 'm3', 'Beta Org Secret', 'Strictly isolated tenant data', ARRAY['secret'], '2026-12-12T10:00:00Z', 'beta', 'charlie', false, 99, '{"custom_lbl":"gamma"}', '{}', false),
		($1, 'm4', 'Deleted Note', 'Should never appear', ARRAY['deleted'], '2026-12-12T12:00:00Z', 'acme', 'alice', false, 5, '{}', '{}', true),
		($2, 'b1', 'DDIA', 'Designing Data-Intensive Applications', ARRAY['books','postgres'], '2026-12-09T08:00:00Z', NULL, NULL, NULL, NULL, '{}', '{}', false),
		($3, 's1', 'Vault Root Key', 'Top secret', ARRAY['vault'], '2026-12-09T09:00:00Z', NULL, NULL, NULL, NULL, '{}', '{}', false)
	`, c1ID, c2ID, c3ID)
	if err != nil {
		t.Fatalf("seed records: %v", err)
	}
	_, err = pool.Exec(ctx, `
		INSERT INTO record_links (src_collection_id, src_external_id, dst_collection_id, dst_external_id, relation, weight) VALUES
		($1, 'm1', $1, 'm2', 'cites', 0.9),
		($1, 'm1', $1, 'm3', 'leaks_cross_tenant', 1.0),
		($1, 'm1', $2, 'b1', 'references', 0.8),
		($1, 'm1', $3, 's1', 'leaks_secret_col', 1.0),
		($1, 'm3', $2, 'b1', 'beta_ref', 0.5)
	`, c1ID, c2ID, c3ID)
	if err != nil {
		t.Fatalf("seed links: %v", err)
	}

	// --- Test Feature 1 DB + Authorizer end-to-end against live PG18 ---
	verifier, err := auth.NewMultiIssuerVerifierWithPatterns(
		ctx,
		nil,
		[]config.OIDCProviderConfig{{Issuer: "https://daimyo.home.shdr.ch/orgs/{org}", Audience: "delphi"}},
		map[string]bool{"https://auth.example.com|global-admin": true},
		true,
	)
	if err != nil {
		t.Fatal(err)
	}
	authz := &auth.Authorizer{Store: store, Verifier: verifier}

	// Grant template-based namespace grant on "daimyo." with scope_filter org = ${iss.org}
	if err := store.UpsertNamespaceGrant(ctx, db.NamespaceGrant{
		Prefix:           "daimyo.",
		Issuer:           "https://daimyo.home.shdr.ch/orgs/{org}",
		PrincipalType:    "role",
		PrincipalValue:   "org-member",
		Permission:       "read",
		MaxEgressAllowed: false,
		ScopeFilter:      json.RawMessage(`{"field":"org","op":"eq","string_value":"${iss.org}"}`),
	}); err != nil {
		t.Fatalf("UpsertNamespaceGrant: %v", err)
	}
	// Grant delegated admin without egress on "daimyo."
	if err := store.UpsertNamespaceGrant(ctx, db.NamespaceGrant{
		Prefix:           "daimyo.",
		Issuer:           "https://daimyo.home.shdr.ch/orgs/acme",
		PrincipalType:    "subject",
		PrincipalValue:   "acme-admin",
		Permission:       "admin",
		MaxEgressAllowed: false,
	}); err != nil {
		t.Fatalf("UpsertNamespaceGrant admin: %v", err)
	}
	// Also grant pharos.books unscoped read to org-member
	if err := store.UpsertGrant(ctx, c2ID, db.Grant{
		Issuer:         "https://daimyo.home.shdr.ch/orgs/{org}",
		PrincipalType:  "role",
		PrincipalValue: "org-member",
		Permission:     "read",
	}); err != nil {
		t.Fatalf("UpsertGrant: %v", err)
	}

	// Verify ListNamespaceGrants
	nsList, err := store.ListNamespaceGrants(ctx, "daimyo.")
	if err != nil || len(nsList) != 2 {
		t.Fatalf("expected 2 namespace grants for daimyo., got %d err=%v", len(nsList), err)
	}

	// Verify delegated create rules: acme-admin can create daimyo.new with egress=false,
	// blocked on egress=true (max_egress_allowed=false), blocked on daimyo2.evil!
	acmeAdminP, err := verifier.Verify(ctx, "dev:https://daimyo.home.shdr.ch/orgs/acme|acme-admin|org-member")
	if err != nil {
		t.Fatal(err)
	}
	acmeAdminCtx := auth.WithPrincipal(ctx, acmeAdminP)
	if _, err := authz.RequireCreateCollection(acmeAdminCtx, "daimyo.new", false); err != nil {
		t.Fatalf("expected delegated admin create daimyo.new egress=false allowed: %v", err)
	}
	if _, err := authz.RequireCreateCollection(acmeAdminCtx, "daimyo.new", true); !errors.Is(err, auth.ErrForbidden) {
		t.Fatalf("expected egress=true blocked when max_egress_allowed=false, got %v", err)
	}
	if _, err := authz.RequireCreateCollection(acmeAdminCtx, "daimyo2.evil", false); !errors.Is(err, auth.ErrForbidden) {
		t.Fatalf("expected daimyo2.evil blocked by prefix boundary, got %v", err)
	}

	// Verify scoped reader for org=acme resolves MandatoryFilter (org = 'acme')
	aliceP, err := verifier.Verify(ctx, `dev:https://daimyo.home.shdr.ch/orgs/acme|alice|org-member|{"dept":"eng"}`)
	if err != nil {
		t.Fatal(err)
	}
	aliceCtx := auth.WithPrincipal(ctx, aliceP)
	col1, err := store.GetCollection(ctx, "daimyo.memory")
	if err != nil {
		t.Fatal(err)
	}
	col2, err := store.GetCollection(ctx, "pharos.books")
	if err != nil {
		t.Fatal(err)
	}
	dec1, err := authz.ResolveCollectionAccess(aliceCtx, col1, "read")
	if err != nil || dec1.MandatoryFilter == nil || dec1.ScopeHash == "" {
		t.Fatalf("expected scoped access for alice on daimyo.memory, got dec=%+v err=%v", dec1, err)
	}
	dec2, err := authz.ResolveCollectionAccess(aliceCtx, col2, "read")
	if err != nil || dec2.MandatoryFilter != nil {
		t.Fatalf("expected unscoped access for alice on pharos.books, got dec=%+v err=%v", dec2, err)
	}

	// --- Test Feature 2 live PostgreSQL 18 SQL execution + delphi_score + scope isolation ---
	stub := &stubSearcher{
		hitsByKey: map[string][]search.Hit{
			"daimyo.memory|partitioning||" + dec1.ScopeHash: {
				{RecordExternalID: "m1", Score: 0.95},
				{RecordExternalID: "m2", Score: 0.25},
			},
			"daimyo.memory|partitioning|judged|" + dec1.ScopeHash: {
				{RecordExternalID: "m1", Score: 0.99},
			},
		},
	}
	execSvc := sqlquery.NewExecutor(store, stub)

	ac1 := sqlquery.AuthorizedCollection{Collection: col1, MandatoryFilter: dec1.MandatoryFilter, ScopeHash: dec1.ScopeHash}
	ac2 := sqlquery.AuthorizedCollection{Collection: col2, MandatoryFilter: dec2.MandatoryFilter, ScopeHash: dec2.ScopeHash}
	readable := []sqlquery.AuthorizedCollection{ac1, ac2}

	// 1. Single-collection SQL with MandatoryFilter + promoted slots + unslotted JSONB + delphi_score()!
	res, err := execSvc.QueryCollection(ctx, ac1, readable, sqlquery.QueryRequest{
		SQL: `SELECT external_id, org, owner, score_num, custom_lbl,
		             delphi_score('partitioning') AS sem_score,
		             ROW_NUMBER() OVER (ORDER BY score_num DESC) AS rn
		      FROM records
		      ORDER BY sem_score DESC, external_id ASC`,
	})
	if err != nil {
		t.Fatalf("QueryCollection failed: %v", err)
	}
	// MUST return ONLY acme non-deleted rows (m1, m2) — NEVER beta (m3) or deleted (m4)!
	if res.RowCount != 2 || res.Truncated {
		t.Fatalf("expected exactly 2 acme rows (no m3/m4 leak), got count=%d truncated=%v rows=%+v", res.RowCount, res.Truncated, res.ToMapRows())
	}
	mrows := res.ToMapRows()
	if mrows[0]["external_id"] != "m1" || mrows[0]["custom_lbl"] != "alpha" || mrows[0]["sem_score"].(float64) < 0.9 {
		t.Fatalf("unexpected row 0: %+v", mrows[0])
	}
	if mrows[1]["external_id"] != "m2" || mrows[1]["custom_lbl"] != "beta" {
		t.Fatalf("unexpected row 1: %+v", mrows[1])
	}
	// Verify macro call used Target="records", Limit=250, View="ids_only" for unjudged profile, and MandatoryFilter!
	if len(stub.calls) != 1 || stub.calls[0].Target != "records" || stub.calls[0].Limit != 250 || stub.calls[0].View != "ids_only" || stub.calls[0].MandatoryFilter == nil {
		t.Fatalf("unexpected search macro call args: %+v", stub.calls)
	}

	// 2. Judged profile macro MUST use View="compact"!
	stub.calls = nil
	_, err = execSvc.QueryCollection(ctx, ac1, readable, sqlquery.QueryRequest{
		SQL: `SELECT external_id, delphi_score('partitioning', 'judged') AS s FROM records`,
	})
	if err != nil {
		t.Fatalf("judged profile delphi_score failed: %v", err)
	}
	if len(stub.calls) != 1 || stub.calls[0].View != "compact" {
		t.Fatalf("expected judged profile macro to use View='compact', got %+v", stub.calls)
	}

	// 2b. README-shape GROUP BY + AVG(delphi_score()) with positive WHERE threshold (index-scan pushdown + JSONB InitPlan!)
	aggRes, err := execSvc.QueryCollection(ctx, ac1, readable, sqlquery.QueryRequest{
		SQL: `SELECT org, COUNT(*) AS hits, ROUND(AVG(delphi_score('partitioning'))::numeric, 3) AS avg_score
		      FROM records
		      WHERE delphi_score('partitioning') > 0.5
		      GROUP BY org`,
	})
	if err != nil {
		t.Fatalf("grouped delphi_score pushdown query failed: %v", err)
	}
	if aggRes.RowCount != 1 || aggRes.ToMapRows()[0]["org"] != "acme" || aggRes.ToMapRows()[0]["hits"].(int64) != 1 {
		t.Fatalf("expected exactly 1 acme hit > 0.5 (m1=0.95, excluding m2=0.25), got %+v", aggRes.ToMapRows())
	}

	// 3. Single-collection `links` MUST exclude edges to out-of-scope records (m3) AND unauthorized collections (secret.vault)!
	linkRes, err := execSvc.QueryCollection(ctx, ac1, readable, sqlquery.QueryRequest{
		SQL: `SELECT source_external_id, target_collection, target_external_id, relation FROM links ORDER BY target_collection, target_external_id`,
	})
	if err != nil {
		t.Fatalf("single-collection links query failed: %v", err)
	}
	if linkRes.RowCount != 2 {
		t.Fatalf("expected exactly 2 authorized links (m1->m2 and m1->b1; NO m3/s1 leaks!), got %d: %+v", linkRes.RowCount, linkRes.ToMapRows())
	}

	// 4. Cross-collection JOIN + normalized alias + cross-collection delphi_score() + links!
	crossRes, err := execSvc.QueryCrossCollection(ctx, readable, sqlquery.QueryRequest{
		SQL: `SELECT m.external_id AS mem_id, b.title AS book_title, delphi_score(m.external_id, 'daimyo.memory', 'partitioning') AS sc
		      FROM daimyo_memory m
		      JOIN links l ON l.source_collection = 'daimyo.memory' AND l.source_external_id = m.external_id
		      JOIN "pharos.books" b ON l.target_collection = 'pharos.books' AND l.target_external_id = b.external_id`,
	})
	if err != nil {
		t.Fatalf("cross-collection SQL failed: %v", err)
	}
	if crossRes.RowCount != 1 || crossRes.ToMapRows()[0]["mem_id"] != "m1" || crossRes.ToMapRows()[0]["book_title"] != "DDIA" {
		t.Fatalf("unexpected cross-collection result: %+v", crossRes.ToMapRows())
	}

	// 5. Truncation via max_rows
	truncRes, err := execSvc.QueryCollection(ctx, ac1, readable, sqlquery.QueryRequest{
		SQL:     `SELECT external_id FROM records ORDER BY external_id`,
		MaxRows: 1,
	})
	if err != nil || truncRes.RowCount != 1 || !truncRes.Truncated {
		t.Fatalf("expected RowCount=1 Truncated=true, got count=%d trunc=%v err=%v", truncRes.RowCount, truncRes.Truncated, err)
	}

	// 6. Test DeleteCollection drops leaf partitions + collection row cleanly in a transaction!
	if err := store.DeleteCollection(ctx, "secret.vault"); err != nil {
		t.Fatalf("DeleteCollection failed: %v", err)
	}
	var reg *string
	if err := pool.QueryRow(ctx, fmt.Sprintf(`SELECT to_regclass('records_c%d')::text`, c3ID)).Scan(&reg); err != nil || reg != nil {
		t.Fatalf("expected records_c%d dropped, got %v err=%v", c3ID, reg, err)
	}
	if _, err := store.GetCollection(ctx, "secret.vault"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("expected ErrNotFound after DeleteCollection, got %v", err)
	}

	// 7. Test DeleteNamespaceGrant & DeleteGrant
	delOK, err := store.DeleteNamespaceGrant(ctx, db.NamespaceGrant{
		Prefix: "daimyo.", Issuer: "https://daimyo.home.shdr.ch/orgs/acme",
		PrincipalType: "subject", PrincipalValue: "acme-admin", Permission: "admin",
	})
	if err != nil || !delOK {
		t.Fatalf("expected DeleteNamespaceGrant true, got %v err=%v", delOK, err)
	}
	if _, err := authz.RequireCreateCollection(acmeAdminCtx, "daimyo.after_revoke", false); !errors.Is(err, auth.ErrForbidden) {
		t.Fatalf("expected Forbidden after revoking namespace grant, got %v", err)
	}

	// Verify schema helper includes declared fields & examples
	sch := sqlquery.BuildSingleCollectionCatalog(ac1, readable).Schema()
	if sch.Collection != "daimyo.memory" || len(sch.Tables) != 4 || len(sch.Examples) == 0 {
		t.Fatalf("unexpected schema output: %+v", sch)
	}
	foundCustom := false
	for _, col := range sch.Tables[0].Columns {
		if col.Name == "custom_lbl" {
			foundCustom = true
		}
	}
	if !foundCustom || !strings.Contains(sch.Examples[0], "delphi_score") {
		t.Fatalf("expected custom_lbl and delphi_score example in schema: %+v", sch)
	}

	// 8. Verify HA ReadOnly standby fallback + Prometheus metrics when standby endpoint is temporarily unreachable!
	mreg := metrics.NewRegistry(metrics.NewStoreStatsSource(store))
	execSvc.Metrics = mreg

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedAddr := ln.Addr().String()
	_ = ln.Close()

	unreachableRO := fmt.Sprintf("postgres://delphi_readonly@%s/postgres?sslmode=disable&connect_timeout=1", closedAddr)
	if err := store.OpenReadOnly(ctx, unreachableRO, 4); err != nil {
		t.Fatalf("OpenReadOnly should not fail on unreachable standby: %v", err)
	}

	fbRes, err := execSvc.QueryCollection(ctx, ac1, readable, sqlquery.QueryRequest{
		SQL: `SELECT external_id FROM records ORDER BY external_id`,
	})
	if err != nil {
		t.Fatalf("expected transparent RO->RW READ ONLY fallback to succeed, got err=%v", err)
	}
	if fbRes.RowCount != 2 {
		t.Fatalf("expected 2 rows via RO fallback, got %d", fbRes.RowCount)
	}
	if got := mreg.SQLROFallbackCount(); got != 1 {
		t.Fatalf("expected delphi_sql_ro_fallback_total == 1, got %d", got)
	}

	// Cancelled context MUST NOT trigger fallback counter.
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := execSvc.QueryCollection(cancelCtx, ac1, readable, sqlquery.QueryRequest{
		SQL: `SELECT external_id FROM records`,
	}); err == nil {
		t.Fatalf("expected cancelled context error")
	}
	if got := mreg.SQLROFallbackCount(); got != 1 {
		t.Fatalf("cancelled context must not trigger RO fallback (still 1), got %d", got)
	}

	// Rejected SQL increments status="rejected" without touching fallback.
	if _, err := execSvc.QueryCollection(ctx, ac1, readable, sqlquery.QueryRequest{
		SQL: `DELETE FROM records`,
	}); !errors.Is(err, sqlquery.ErrInvalid) {
		t.Fatalf("expected ErrInvalid on DELETE, got %v", err)
	}

	promText := string(mreg.Render(ctx))
	for _, want := range []string{
		"delphi_sql_ro_fallback_total 1",
		`delphi_sql_queries_total{mode="single",status="ok"} 1`,
		`delphi_sql_queries_total{mode="single",status="rejected"} 1`,
		`delphi_db_pool_conns{pool="ro",state="max"} 4`,
	} {
		if !strings.Contains(promText, want) {
			t.Fatalf("missing metric %q in render:\n%s", want, promText)
		}
	}
}
