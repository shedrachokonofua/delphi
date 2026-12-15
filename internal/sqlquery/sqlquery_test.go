package sqlquery

import (
	"errors"
	"strings"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

func testSingleCatalog(mandatory *filter.Node) *Catalog {
	col := AuthorizedCollection{
		Collection: &db.Collection{
			ID:   7,
			Name: "orion.notes",
			FieldSchema: map[string]db.FieldDef{
				"source_kind": {Type: "keyword", Slot: "slot_k1", Filterable: true, Facetable: true},
				"is_bulk":     {Type: "bool", Slot: "slot_b1", Filterable: true},
				"priority":    {Type: "int64", Slot: "slot_i1", Filterable: true},
				"occurred_at": {Type: "timestamptz", Slot: "occurred_at", Filterable: true, Sortable: true},
				"custom_num":  {Type: "int64", Filterable: true}, // unslotted JSONB field!
				"custom_str":  {Type: "keyword", Filterable: true},
			},
		},
		MandatoryFilter: mandatory,
	}
	other := AuthorizedCollection{
		Collection: &db.Collection{
			ID:   8,
			Name: "pharos.library",
			FieldSchema: map[string]db.FieldDef{
				"author": {Type: "keyword", Slot: "slot_k1", Filterable: true},
			},
		},
	}
	return BuildSingleCollectionCatalog(col, []AuthorizedCollection{col, other})
}

func testCrossCatalog() *Catalog {
	c1 := AuthorizedCollection{
		Collection: &db.Collection{
			ID:   1,
			Name: "orion.notes",
			FieldSchema: map[string]db.FieldDef{
				"source_kind": {Type: "keyword", Slot: "slot_k1"},
			},
		},
	}
	c2 := AuthorizedCollection{
		Collection: &db.Collection{
			ID:   2,
			Name: "acta",
			FieldSchema: map[string]db.FieldDef{
				"status": {Type: "keyword", Slot: "slot_k1"},
			},
		},
	}
	return BuildCrossCollectionCatalog([]AuthorizedCollection{c1, c2})
}

func TestCompileAllowedSQLFeatures(t *testing.T) {
	orgVal := "acme"
	cat := testSingleCatalog(&filter.Node{
		Field:       "source_kind",
		Op:          "eq",
		StringValue: &orgVal,
	})

	validQueries := []string{
		`SELECT * FROM records LIMIT 10`,
		`SELECT DISTINCT source_kind FROM records ORDER BY 1 ASC NULLS LAST`,
		`SELECT DISTINCT ON (source_kind) external_id, title, occurred_at FROM records ORDER BY source_kind, occurred_at DESC`,
		`SELECT r.external_id, r.title, r.custom_num, r.custom_str FROM records r WHERE r.is_bulk = false AND r.priority >= 5`,
		`SELECT external_id, CASE WHEN is_bulk THEN 'bulk' ELSE 'direct' END AS kind, CAST(priority AS text), priority::float8 FROM records`,
		`SELECT external_id FROM records WHERE occurred_at >= NOW() - INTERVAL '7 days' AND occurred_at BETWEEN '2026-01-01' AND '2026-12-31'`,
		`SELECT DATE_TRUNC('day', occurred_at) AS day, EXTRACT(EPOCH FROM MAX(occurred_at)) AS ts, COUNT(*) FILTER (WHERE NOT is_bulk) AS clean_n FROM records GROUP BY 1 HAVING COUNT(*) > 0`,
		`SELECT external_id, ROW_NUMBER() OVER (PARTITION BY source_kind ORDER BY occurred_at DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rn, LAG(title, 1) OVER (ORDER BY occurred_at) AS prev_t FROM records`,
		`SELECT external_id, LOWER(TRIM(BOTH ' ' FROM title)), SUBSTRING(title FROM 1 FOR 10), POSITION('pg' IN body), ARRAY_LENGTH(tags, 1), CARDINALITY(tags), ARRAY_TO_STRING(tags, ','), JSONB_EXTRACT_PATH_TEXT(derived, 'topic') FROM records`,
		`SELECT external_id FROM records WHERE 'postgres' = ANY(tags) AND tags @> ARRAY['postgres'] AND tags && ARRAY['postgres', 'sql'] AND fields->>'source_kind' = 'note'`,
		`SELECT external_id FROM records WHERE title ILIKE '%postmortem%' AND title NOT LIKE 'spam%' AND body ~* '^pg_textsearch' AND body !~ 'forbidden'`,
		`WITH recent AS (SELECT external_id, title FROM records WHERE occurred_at >= '2026-01-01'), tagged AS (SELECT external_id FROM records WHERE 'go' = ANY(tags)) SELECT r.external_id, r.title FROM recent r INNER JOIN tagged t ON t.external_id = r.external_id LEFT JOIN links l ON l.source_external_id = r.external_id`,
		`SELECT r.external_id FROM records r WHERE EXISTS (SELECT 1 FROM links l WHERE l.source_external_id = r.external_id AND l.relation = 'wikilink')`,
		`(SELECT external_id FROM records WHERE is_bulk = false) UNION ALL (SELECT source_external_id AS external_id FROM links) LIMIT 20 OFFSET 5`,
		`SELECT r.external_id, delphi_score('postgresql storage') AS s1, delphi_score('postgresql storage') AS s1_dup, delphi_score('ceph tuning', 'rag') AS s2, delphi_score(r.external_id, 'mvcc', 'default') AS s3 FROM records r ORDER BY s1 DESC LIMIT 10`,
		`SELECT a.external_id, b.external_id AS other FROM records a CROSS JOIN records b LIMIT 5`,
		`SELECT external_id, STRING_AGG(title, ', ' ORDER BY occurred_at DESC), ARRAY_AGG(DISTINCT source_kind) FROM records GROUP BY external_id`,
		`SELECT 1 + 2 * 3 AS math, COALESCE(NULL, 'fallback'), NULLIF(1, 2), GREATEST(1, 5), LEAST(1, 5), ROUND(AVG(priority)::numeric, 2), ABS(-5), CEIL(1.2), FLOOR(1.8), POWER(2, 3), SQRT(9), LN(2.71), LOG(10) FROM records`,
		`SELECT external_id FROM records WHERE title IS NOT NULL AND is_bulk IS FALSE AND external_id IN ('a', 'b') AND external_id NOT IN (SELECT target_external_id FROM links)`,
	}

	for _, q := range validQueries {
		plan, err := Compile(cat, q)
		if err != nil {
			t.Fatalf("expected query to compile:\n  SQL: %s\n  ERR: %v", q, err)
		}
		macros := make([][]ScoredRecord, len(plan.Macros))
		compiled, err := plan.Finalize(macros, 500)
		if err != nil {
			t.Fatalf("Finalize failed for %s: %v", q, err)
		}
		if strings.Contains(compiled.SQL, "records_c") {
			t.Fatalf("compiled SQL must not expose physical leaf partitions: %s", compiled.SQL)
		}
		// Base CTE must enforce collection_id, deleted = false, and MandatoryFilter!
		if strings.Contains(q, "FROM records") {
			if !strings.Contains(compiled.SQL, "r.collection_id =") || !strings.Contains(compiled.SQL, "r.deleted = false") || !strings.Contains(compiled.SQL, "r.slot_k1 =") {
				t.Fatalf("base CTE missing mandatory scope enforcement:\n%s", compiled.SQL)
			}
		}
	}

	// Verify macro deduplication on the 3-macro query
	plan, err := Compile(cat, `SELECT delphi_score('q1'), delphi_score('q1'), delphi_score('q2', 'rag'), delphi_score('q3') FROM records`)
	if err != nil {
		t.Fatalf("3 distinct macros should succeed: %v", err)
	}
	if len(plan.Macros) != 3 {
		t.Fatalf("expected 3 deduplicated macros, got %d", len(plan.Macros))
	}
}

func TestCrossCollectionAliasesAndMacros(t *testing.T) {
	cat := testCrossCatalog()

	queries := []string{
		`SELECT n.external_id, a.external_id AS act_id FROM "orion.notes" n JOIN acta a ON n.external_id = a.external_id`,
		`SELECT n.external_id, delphi_score('orion.notes', 'pgvector') AS s FROM orion_notes n ORDER BY s DESC LIMIT 10`,
		`SELECT n.external_id, delphi_score(n.external_id, 'orion.notes', 'pgvector', 'rag') AS s FROM orion.notes n`,
		`SELECT source_collection, target_collection, COUNT(*) FROM links GROUP BY 1, 2`,
	}
	for _, q := range queries {
		plan, err := Compile(cat, q)
		if err != nil {
			t.Fatalf("cross-collection query failed:\n  SQL: %s\n  ERR: %v", q, err)
		}
		macros := make([][]ScoredRecord, len(plan.Macros))
		if _, err := plan.Finalize(macros, 100); err != nil {
			t.Fatalf("cross-collection Finalize failed: %v", err)
		}
	}

	// Normalized alias collision guard: when "a.b" and "a_b" both exist, "a_b" must map ONLY to exact "a_b".
	cDot := AuthorizedCollection{Collection: &db.Collection{ID: 10, Name: "a.b"}}
	cUnder := AuthorizedCollection{Collection: &db.Collection{ID: 11, Name: "a_b"}}
	collCat := BuildCrossCollectionCatalog([]AuthorizedCollection{cDot, cUnder})
	if vt := collCat.TablesByLookup["a_b"]; vt == nil || vt.Collection.Collection.ID != 11 {
		t.Fatalf("expected a_b to resolve strictly to exact collection ID 11, got %+v", vt)
	}
	if len(collCat.TablesByLookup["a.b"].Aliases) != 0 {
		t.Fatalf("expected colliding normalized alias on a.b to be omitted, got %v", collCat.TablesByLookup["a.b"].Aliases)
	}
}

func TestSecurityAllowlistRejections(t *testing.T) {
	cat := testSingleCatalog(nil)

	blocked := []struct {
		name string
		sql  string
	}{
		{"empty", "   "},
		{"multi_statement", "SELECT 1; SELECT 2"},
		{"sqli_drop", "SELECT * FROM records; DROP TABLE collections"},
		{"insert", "INSERT INTO records VALUES (1)"},
		{"update", "UPDATE records SET title = 'x'"},
		{"delete", "DELETE FROM records"},
		{"drop", "DROP TABLE records"},
		{"alter", "ALTER TABLE records ADD COLUMN x TEXT"},
		{"create", "CREATE TABLE evil (id INT)"},
		{"copy", "COPY records TO '/tmp/pwn'"},
		{"do_block", "DO $$ BEGIN END $$"},
		{"call", "CALL foo()"},
		{"set", "SET statement_timeout = 0"},
		{"lock", "LOCK TABLE records"},
		{"explain", "EXPLAIN SELECT * FROM records"},
		{"dml_in_cte", "WITH d AS (DELETE FROM records RETURNING *) SELECT * FROM d"},
		{"recursive_cte", "WITH RECURSIVE t(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM t WHERE n < 10) SELECT * FROM t"},
		{"for_update", "SELECT * FROM records FOR UPDATE"},
		{"for_share", "SELECT * FROM records FOR SHARE"},
		{"select_into", "SELECT * INTO evil FROM records"},
		{"lateral", "SELECT * FROM records, LATERAL (SELECT 1) x"},
		{"lateral_join", "SELECT * FROM records JOIN LATERAL (SELECT 1) x ON true"},
		{"comma_from", "SELECT * FROM records a, records b"},
		{"tablesample", "SELECT * FROM records TABLESAMPLE SYSTEM(10)"},
		{"pg_catalog", "SELECT * FROM pg_catalog.pg_tables"},
		{"information_schema", "SELECT * FROM information_schema.tables"},
		{"pg_toast", "SELECT * FROM pg_toast.pg_toast_1"},
		{"physical_leaf", "SELECT * FROM records_c7"},
		{"physical_bits", "SELECT * FROM passage_bits_g1"},
		{"meta_collections", "SELECT * FROM collections"},
		{"meta_grants", "SELECT * FROM collection_grants"},
		{"meta_ns_grants", "SELECT * FROM namespace_grants"},
		{"meta_record_links", "SELECT * FROM record_links"},
		{"internal_cte_spoof", `SELECT * FROM "__delphi_records"`},
		{"internal_cte_name", `WITH __delphi_evil AS (SELECT 1) SELECT * FROM __delphi_evil`},
		{"shadow_virtual_table", `WITH records AS (SELECT 1) SELECT * FROM records`},
		{"fn_set_config", "SELECT set_config('statement_timeout', '0', false)"},
		{"fn_pg_sleep", "SELECT pg_sleep(10)"},
		{"fn_pg_read_file", "SELECT pg_read_file('/etc/passwd')"},
		{"fn_generate_series", "SELECT generate_series(1, 1000000)"},
		{"fn_repeat", "SELECT repeat('a', 10000000)"},
		{"fn_chr", "SELECT chr(65)"},
		{"fn_md5", "SELECT md5('abc')"},
		{"fn_dblink", "SELECT dblink('host=evil', 'select 1')"},
		{"fn_unnest", "SELECT unnest(tags) FROM records"},
		{"fn_schema_qualified", "SELECT pg_catalog.lower('A')"},
		{"placeholder_dollar", "SELECT * FROM records WHERE external_id = $1"},
		{"placeholder_qmark", "SELECT * FROM records WHERE external_id = ?"},
		{"dollar_quoted", "SELECT $$hello$$"},
		{"regex_too_long", "SELECT * FROM records WHERE title ~ '" + strings.Repeat("a", MaxRegexChars+1) + "'"},
		{"regex_non_literal", "SELECT * FROM records WHERE title ~ external_id"},
		{"too_many_macros", "SELECT delphi_score('a'), delphi_score('b'), delphi_score('c'), delphi_score('d') FROM records"},
		{"window_without_over", "SELECT ROW_NUMBER() FROM records"},
		{"scalar_with_over", "SELECT LOWER(title) OVER () FROM records"},
		{"scalar_with_filter", "SELECT LOWER(title) FILTER (WHERE true) FROM records"},
		{"unknown_col", "SELECT r.nonexistent_col FROM records r"},
		{"disallowed_cast", "SELECT '1'::regclass"},
		{"too_many_joins", "SELECT * FROM records a JOIN records b ON a.external_id=b.external_id JOIN records c ON a.external_id=c.external_id JOIN records d ON a.external_id=d.external_id JOIN records e ON a.external_id=e.external_id JOIN records f ON a.external_id=f.external_id JOIN records g ON a.external_id=g.external_id JOIN records h ON a.external_id=h.external_id"},
		{"too_many_ctes", "WITH c1 AS (SELECT 1), c2 AS (SELECT 1), c3 AS (SELECT 1), c4 AS (SELECT 1), c5 AS (SELECT 1), c6 AS (SELECT 1), c7 AS (SELECT 1), c8 AS (SELECT 1), c9 AS (SELECT 1) SELECT * FROM c9"},
		{"max_depth", "SELECT " + strings.Repeat("(", MaxASTDepth+2) + "1" + strings.Repeat(")", MaxASTDepth+2)},
		{"too_big_sql", "SELECT '" + strings.Repeat("x", MaxSQLBytes+10) + "'"},
		{"unterminated_comment", "SELECT 1 /* unclosed"},
	}

	for _, tc := range blocked {
		if _, err := Compile(cat, tc.sql); !errors.Is(err, ErrInvalid) {
			t.Fatalf("case %q: expected ErrInvalid, got err=%v for SQL: %s", tc.name, err, tc.sql)
		}
	}

	// Cross-collection: unauthorized table & unauthorized delphi_score collection must fail
	crossCat := testCrossCatalog()
	if _, err := Compile(crossCat, `SELECT * FROM "secret.vault"`); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected unauthorized collection rejected, got %v", err)
	}
	if _, err := Compile(crossCat, `SELECT delphi_score('secret.vault', 'keys') FROM acta`); !errors.Is(err, ErrInvalid) {
		t.Fatalf("expected unauthorized delphi_score collection rejected, got %v", err)
	}
}

func TestDelphiScoreIndexPushdownAndInitPlan(t *testing.T) {
	cat := testSingleCatalog(nil)

	// 1. Positive threshold pushes down `= ANY(SELECT external_id FROM "__delphi_sem_0")` AND uses NOT MATERIALIZED + _map InitPlan.
	plan, err := Compile(cat, `SELECT source_kind, COUNT(*) AS hits, ROUND(AVG(delphi_score('k8s sandbox'))::numeric, 3) AS avg_sc FROM records WHERE delphi_score('k8s sandbox') > 0.5 GROUP BY source_kind ORDER BY avg_sc DESC LIMIT 8`)
	if err != nil {
		t.Fatalf("compile failed: %v", err)
	}
	compiled, err := plan.Finalize([][]ScoredRecord{{{ExternalID: "r1", Score: 0.9}}}, 500)
	if err != nil {
		t.Fatalf("finalize failed: %v", err)
	}
	if !strings.Contains(compiled.SQL, `AS NOT MATERIALIZED`) {
		t.Fatalf("expected NOT MATERIALIZED base CTE, got:\n%s", compiled.SQL)
	}
	if !strings.Contains(compiled.SQL, `"__delphi_sem_0_map" AS MATERIALIZED`) {
		t.Fatalf("expected JSONB map InitPlan CTE, got:\n%s", compiled.SQL)
	}
	if !strings.Contains(compiled.SQL, `= ANY(SELECT external_id FROM "__delphi_sem_0")`) {
		t.Fatalf("expected index-scan ANY pushdown for delphi_score() > 0.5, got:\n%s", compiled.SQL)
	}

	// 2. Non-positive threshold (`>= 0`) must NOT push down ANY filter (0.0 >= 0 is TRUE for unmatched rows!).
	planZero, err := Compile(cat, `SELECT external_id FROM records WHERE delphi_score('k8s sandbox') >= 0`)
	if err != nil {
		t.Fatalf("compile >= 0 failed: %v", err)
	}
	compiledZero, err := planZero.Finalize([][]ScoredRecord{{{ExternalID: "r1", Score: 0.9}}}, 500)
	if err != nil {
		t.Fatalf("finalize >= 0 failed: %v", err)
	}
	if strings.Contains(compiledZero.SQL, `= ANY(SELECT external_id FROM "__delphi_sem_0")`) {
		t.Fatalf("must NOT push down ANY filter for delphi_score() >= 0, got:\n%s", compiledZero.SQL)
	}

	// 3. Symmetric comparison `0.4 < delphi_score(...)` pushes down cleanly too.
	planSym, err := Compile(cat, `SELECT external_id FROM records WHERE 0.4 < delphi_score('k8s sandbox')`)
	if err != nil {
		t.Fatalf("compile symmetric failed: %v", err)
	}
	compiledSym, err := planSym.Finalize([][]ScoredRecord{{{ExternalID: "r1", Score: 0.9}}}, 500)
	if err != nil {
		t.Fatalf("finalize symmetric failed: %v", err)
	}
	if !strings.Contains(compiledSym.SQL, `= ANY(SELECT external_id FROM "__delphi_sem_0")`) {
		t.Fatalf("expected index-scan ANY pushdown for 0.4 < delphi_score(), got:\n%s", compiledSym.SQL)
	}
}
