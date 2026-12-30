package fuzzy_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/fuzzy"
	"github.com/shedrachokonofua/delphi/internal/metrics"
)

func startLocalPG18ForBench(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if os.Geteuid() == 0 { // CI runs as root, and initdb refuses to (same as the db and api helpers)
		t.Skip("skipping local initdb test when running as root")
	}
	initdbBin, err := exec.LookPath("initdb")
	if err != nil {
		t.Skip("initdb not found in PATH")
	}
	pgctlBin, err := exec.LookPath("pg_ctl")
	if err != nil {
		t.Skip("pg_ctl not found in PATH")
	}
	dataDir := t.TempDir()
	sockDir, err := os.MkdirTemp("/tmp", "dfz")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })

	if out, err := exec.Command(initdbBin, "-D", dataDir, "-A", "trust", "--no-locale", "--encoding=UTF8").CombinedOutput(); err != nil {
		t.Fatalf("initdb: %v\n%s", err, out)
	}
	logPath := filepath.Join(dataDir, "pg.log")
	opts := fmt.Sprintf("-k %s -h ''", sockDir)
	if out, err := exec.Command(pgctlBin, "-D", dataDir, "-l", logPath, "-o", opts, "start").CombinedOutput(); err != nil {
		logBytes, _ := os.ReadFile(logPath)
		t.Fatalf("pg_ctl start: %v\n%s\n%s", err, out, logBytes)
	}
	t.Cleanup(func() {
		_ = exec.Command(pgctlBin, "-D", dataDir, "-m", "immediate", "stop").Run()
	})

	dsn := fmt.Sprintf("postgres://localhost/postgres?host=%s&sslmode=disable", url.QueryEscape(sockDir))
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// TestFuzzyBenchmark8308AliasesPG18 benchmarks Delphi's field-scoped pg_trgm + B-tree fuzzy matching
// and canonical entity resolution against 8,308 identity aliases (matching Mnemo's production scale)
// on live PostgreSQL 18, verifying index-backed execution, latency, and recall.
func TestFuzzyBenchmark8308AliasesPG18(t *testing.T) {
	pool := startLocalPG18ForBench(t)
	ctx := context.Background()

	_, err := pool.Exec(ctx, `
CREATE EXTENSION IF NOT EXISTS pg_trgm;
CREATE TABLE collections (
  id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,
  trust_domain TEXT NOT NULL DEFAULT 'personal',
  description TEXT NOT NULL DEFAULT '',
  egress_allowed BOOLEAN NOT NULL DEFAULT false,
  valid_time_default TEXT NOT NULL DEFAULT 'all',
  source_epoch TEXT NOT NULL DEFAULT 'e1',
  epoch_seq BIGINT NOT NULL DEFAULT 1,
  write_seq BIGINT NOT NULL DEFAULT 0,
  last_reconciled_at TIMESTAMPTZ,
  reconcile_floor_version BIGINT,
  managed_by         TEXT,
  field_schema JSONB NOT NULL DEFAULT '{}'::jsonb,
  filter_index_seq BIGINT NOT NULL DEFAULT 0,
  filter_index_ready_at TIMESTAMPTZ,
  profiles JSONB NOT NULL DEFAULT '{}'::jsonb,
  enrichment JSONB NOT NULL DEFAULT '{}'::jsonb,
  synonyms JSONB NOT NULL DEFAULT '{}'::jsonb,
  storage_class TEXT NOT NULL DEFAULT 'full',
  text_config TEXT NOT NULL DEFAULT 'english',
  vector_config JSONB,
  field_terms_fastupdate BOOLEAN NOT NULL DEFAULT false,
  profile_version INT NOT NULL DEFAULT 1,
  active_generation BIGINT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE embedding_generations (
  id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  filter_index_ready_at TIMESTAMPTZ
);
CREATE TABLE records (
  collection_id INT NOT NULL,
  id BIGINT GENERATED ALWAYS AS IDENTITY,
  external_id TEXT NOT NULL,
  deleted BOOLEAN NOT NULL DEFAULT false,
  slot_k1 TEXT,
  slot_k2 TEXT,
  fields JSONB NOT NULL DEFAULT '{}'::jsonb,
  PRIMARY KEY (collection_id, id),
  UNIQUE (collection_id, external_id)
) PARTITION BY LIST (collection_id);
CREATE TABLE record_field_terms (
  collection_id INT NOT NULL,
  id BIGINT GENERATED ALWAYS AS IDENTITY,
  record_id BIGINT NOT NULL,
  field_name TEXT NOT NULL,
  raw_value TEXT NOT NULL,
  norm_value TEXT NOT NULL,
  canonical_id TEXT,
  PRIMARY KEY (collection_id, id)
) PARTITION BY LIST (collection_id);
CREATE TABLE field_entities (
  collection_id INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  field_name TEXT NOT NULL,
  canonical_id TEXT NOT NULL,
  display_value TEXT NOT NULL DEFAULT '',
  aliases TEXT[] NOT NULL DEFAULT '{}',
  norm_aliases TEXT[] NOT NULL DEFAULT '{}',
  metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (collection_id, field_name, canonical_id)
);
CREATE TABLE field_entity_aliases (
  collection_id INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  field_name TEXT NOT NULL,
  canonical_id TEXT NOT NULL,
  raw_alias TEXT NOT NULL,
  norm_alias TEXT NOT NULL,
  PRIMARY KEY (collection_id, field_name, canonical_id, norm_alias),
  FOREIGN KEY (collection_id, field_name, canonical_id)
    REFERENCES field_entities(collection_id, field_name, canonical_id) ON DELETE CASCADE
);
CREATE INDEX field_entity_aliases_trgm_idx ON field_entity_aliases USING gin (norm_alias gin_trgm_ops) WITH (fastupdate = off);
CREATE INDEX field_entity_aliases_prefix_idx ON field_entity_aliases (collection_id, field_name, norm_alias text_pattern_ops);
CREATE INDEX field_entity_aliases_canon_idx ON field_entity_aliases (collection_id, field_name, canonical_id);
`)
	if err != nil {
		t.Fatalf("bootstrap benchmark tables: %v", err)
	}

	schemaRaw, _ := json.Marshal(map[string]db.FieldDef{
		"sender_id": {Type: "keyword", Slot: "slot_k1", Filterable: true},
		"sender_aliases": {
			Type:       "trgm_text[]",
			Filterable: true,
			Fuzzy: &db.FuzzyFieldConfig{
				Enabled:          true,
				DefaultThreshold: 0.35,
				CanonicalField:   "sender_id",
				MaxCandidates:    200,
			},
		},
	})
	var colID int
	if err := pool.QueryRow(ctx, `INSERT INTO collections(name, field_schema, active_generation) VALUES ('mnemo.bench', $1, 1) RETURNING id`, schemaRaw).Scan(&colID); err != nil {
		t.Fatal(err)
	}
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE records_c%d PARTITION OF records FOR VALUES IN (%d)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE INDEX records_c%d_k1_idx ON records_c%d (slot_k1)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE TABLE record_field_terms_c%d PARTITION OF record_field_terms FOR VALUES IN (%d)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_trgm_idx ON record_field_terms_c%d USING gin (norm_value gin_trgm_ops) WITH (fastupdate = off)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_prefix_idx ON record_field_terms_c%d (field_name, norm_value text_pattern_ops)`, colID, colID))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_canon_idx ON record_field_terms_c%d (field_name, canonical_id)`, colID, colID))

	// Generate exactly 8,308 realistic identity aliases across 2,077 canonical entities (4 aliases each)
	firstNames := []string{
		"Jonathan", "José", "François", "Catherine", "Alexander", "Müller", "Łukasz", "Aisha",
		"Benjamin", "Chloé", "Daniel", "Elena", "Gabriel", "Hannah", "Isaac", "Julia",
		"Kenneth", "Laura", "Michael", "Nadia", "Oliver", "Patricia", "Quentin", "Rachel",
		"Samuel", "Tatiana", "Ulrich", "Valerie", "William", "Xavier", "Yasmine", "Zachary",
		"Sebastián", "Søren", "Zoë", "Renée", "Björn", "Céline", "Gérard", "Noël",
	}
	lastNames := []string{
		"Smith", "Álvarez", "Lefèvre", "Kowalski", "Anderson", "Bauer", "Chen", "Delgado",
		"Edwards", "Fischer", "Garcia", "Hernández", "Ivanov", "Johansson", "Kim", "Lindqvist",
		"Martínez", "Nakamura", "Okafor", "Patel", "Quinn", "Rodríguez", "Schmidt", "Takahashi",
		"Ueda", "Vargas", "Wagner", "Xu", "Yamamoto", "Zimmermann", "O'Connor", "Dvořák",
		"Moreau", "Rossi", "Silva", "Dubois", "Müller", "Novák", "Keller", "Bergström",
		"Jensen", "Nielsen", "Hansen", "Petrov", "Sato", "Park", "Singh", "Al-Mansoor",
		"Chakraborty", "Fernández", "Gutiérrez", "Kuznetsov",
	}
	domains := []string{"acme.com", "gmail.com", "proton.me", "work.io", "corp.org"}

	const numEntities = 2077 // 2,077 * 4 = 8,308 aliases!
	store := &db.Store{Pool: pool}
	col, err := store.GetCollection(ctx, "mnemo.bench")
	if err != nil {
		t.Fatal(err)
	}
	reg := metrics.NewRegistry(nil)
	eng := fuzzy.NewEngine(store, reg)

	// Fast bulk seed via single tx
	tSeed := time.Now()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	opts := fuzzy.DefaultNormalizeOptions()
	type benchCase struct {
		category string
		query    string
		wantCID  string
	}
	var cases []benchCase

	for i := 0; i < numEntities; i++ {
		fn := firstNames[i%len(firstNames)]
		ln := lastNames[(i/len(firstNames))%len(lastNames)]
		dom := domains[i%len(domains)]
		cid := fmt.Sprintf("person_%04d", i)
		fullName := fmt.Sprintf("%s %s %04d", fn, ln, i)
		email1 := fmt.Sprintf("%s.%s.%04d@%s", strings.ToLower(fuzzy.Normalize(fn, opts)), strings.ToLower(fuzzy.Normalize(ln, opts)), i, dom)
		handle := fmt.Sprintf("@%s_%s_%04d", fuzzy.Normalize(fn, opts)[:min(4, len(fuzzy.Normalize(fn, opts)))], fuzzy.Normalize(ln, opts), i)
		shortAlias := fmt.Sprintf("%s %s%04d", fn, ln[:min(3, len(ln))], i)
		aliases := []string{fullName, email1, handle, shortAlias}
		normAliases := make([]string, len(aliases))
		for k, a := range aliases {
			normAliases[k] = fuzzy.Normalize(a, opts)
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO field_entities (collection_id, field_name, canonical_id, display_value, aliases, norm_aliases)
			VALUES ($1, 'sender_aliases', $2, $3, $4, $5)`,
			colID, cid, fullName, aliases, normAliases,
		); err != nil {
			t.Fatal(err)
		}
		for k, na := range normAliases {
			if _, err := tx.Exec(ctx, `
				INSERT INTO field_entity_aliases (collection_id, field_name, canonical_id, raw_alias, norm_alias)
				VALUES ($1, 'sender_aliases', $2, $3, $4)`,
				colID, cid, aliases[k], na,
			); err != nil {
				t.Fatal(err)
			}
		}
		// Insert one message record per entity linked via slot_k1 (sender_id) & email alias
		var recID int64
		if err := tx.QueryRow(ctx, fmt.Sprintf(`
			INSERT INTO %s (collection_id, external_id, slot_k1) VALUES ($1, $2, $3) RETURNING id`, col.RecordsTable()),
			colID, fmt.Sprintf("msg_%04d", i), cid,
		).Scan(&recID); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s (collection_id, record_id, field_name, raw_value, norm_value, canonical_id)
			VALUES ($1, $2, 'sender_aliases', $3, $4, $5)`, col.FieldTermsTable()),
			colID, recID, email1, normAliases[1], cid,
		); err != nil {
			t.Fatal(err)
		}

		// Build 100 benchmark queries (25 exact/email, 25 prefix, 25 typo, 25 accent-folded/substring)
		if i < 25 {
			cases = append(cases, benchCase{category: "exact_email", query: email1, wantCID: cid})
		} else if i < 50 {
			cases = append(cases, benchCase{category: "prefix", query: fullName[:len(fullName)-2], wantCID: cid})
		} else if i < 75 {
			// Introduce realistic 1-char typo in the middle of the full name
			n := fuzzy.Normalize(fullName, opts)
			b := []byte(n)
			if len(b) > 4 {
				b[2] = 'z'
			}
			cases = append(cases, benchCase{category: "typo_trigram", query: string(b), wantCID: cid})
		} else if i < 100 {
			// Accent-stripped + case-varied name query
			cases = append(cases, benchCase{category: "accent_folded", query: strings.ToUpper(fuzzy.Normalize(fullName, opts)), wantCID: cid})
		}
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	_, _ = pool.Exec(ctx, `VACUUM ANALYZE field_entity_aliases`)
	_, _ = pool.Exec(ctx, fmt.Sprintf(`VACUUM ANALYZE %s`, col.FieldTermsTable()))
	_, _ = pool.Exec(ctx, fmt.Sprintf(`VACUUM ANALYZE %s`, col.RecordsTable()))

	var aliasCount int
	_ = pool.QueryRow(ctx, `SELECT count(*) FROM field_entity_aliases WHERE collection_id = $1`, colID).Scan(&aliasCount)
	if aliasCount != 8308 {
		t.Fatalf("expected exactly 8308 indexed aliases, got %d", aliasCount)
	}
	t.Logf("Seeded %d identity aliases across %d entities in %s", aliasCount, numEntities, time.Since(tSeed).Round(time.Millisecond))

	// Verify EXPLAIN uses pg_trgm GIN index scan (NOT a seq scan!)
	planTx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = planTx.Exec(ctx, `SELECT set_config('pg_trgm.similarity_threshold', '0.4', true), set_config('random_page_cost', '1.1', true)`)
	planRows, err := planTx.Query(ctx, `EXPLAIN SELECT canonical_id, similarity(norm_alias, 'jonathon smith 0000') AS sim FROM field_entity_aliases WHERE collection_id = $1 AND field_name = 'sender_aliases' AND norm_alias % 'jonathon smith 0000' ORDER BY sim DESC LIMIT 200`, colID)
	if err != nil {
		t.Fatal(err)
	}
	var planLines []string
	for planRows.Next() {
		var line string
		_ = planRows.Scan(&line)
		planLines = append(planLines, line)
	}
	planRows.Close()
	_ = planTx.Rollback(ctx)
	planText := strings.Join(planLines, "\n")
	if !strings.Contains(planText, "Index Scan") && !strings.Contains(planText, "Bitmap Heap Scan") {
		t.Fatalf("expected index-backed pg_trgm plan on 8,308 aliases, got:\n%s", planText)
	}

	// Run all 100 benchmark queries and collect latency + recall@1 + recall@5 + candidate counts
	latencies := make([]float64, 0, len(cases))
	recall1 := 0
	recall5 := 0
	totalCands := 0

	for _, tc := range cases {
		t0 := time.Now()
		res, err := eng.MatchField(ctx, col, fuzzy.MatchRequest{
			Field:         "sender_aliases",
			Query:         tc.query,
			MatchMode:     "auto",
			Threshold:     0.35,
			Deduplicate:   true,
			MaxCandidates: 200,
			Limit:         5,
		})
		durMs := float64(time.Since(t0).Microseconds()) / 1000.0
		if err != nil {
			t.Fatalf("MatchField(%s, %q): %v", tc.category, tc.query, err)
		}
		latencies = append(latencies, durMs)
		totalCands += res.TotalCandidates
		for idx, m := range res.Matches {
			if m.CanonicalID == tc.wantCID {
				if idx == 0 {
					recall1++
				}
				recall5++
				break
			}
		}
	}

	sort.Float64s(latencies)
	p50 := latencies[len(latencies)*50/100]
	p95 := latencies[len(latencies)*95/100]
	p99 := latencies[len(latencies)*99/100]
	r1 := float64(recall1) / float64(len(cases)) * 100.0
	r5 := float64(recall5) / float64(len(cases)) * 100.0
	avgCands := float64(totalCands) / float64(len(cases))

	t.Logf("8,308-alias live PG 18 benchmark (100 queries): Recall@1=%.1f%% Recall@5=%.1f%% | p50=%.2fms p95=%.2fms p99=%.2fms | avg_candidates=%.1f",
		r1, r5, p50, p95, p99, avgCands)

	if r5 < 98.0 {
		t.Fatalf("expected Recall@5 >= 98%% on 8,308 aliases, got %.1f%%", r5)
	}
	if p95 > 100.0 && !raceEnabled { // CI runs this under -race, where the budget is meaningless
		t.Fatalf("expected p95 latency <= 100ms on 8,308 aliases, got %.2fms", p95)
	}
}
