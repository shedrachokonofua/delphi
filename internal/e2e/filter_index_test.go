package e2e_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/search"
)

type filterFixture struct {
	t      *testing.T
	ctx    context.Context
	store  *db.Store
	ingest *ingest.Service
	engine *search.Engine
	name   string
}

func newFilterFixture(t *testing.T, name, textConfig string) *filterFixture {
	t.Helper()
	return newFixture(t, name, textConfig, db.StorageClassLexicalOnly)
}

func newFixture(t *testing.T, name, textConfig, storageClass string) *filterFixture {
	t.Helper()
	dsn := os.Getenv("DELPHI_TEST_DSN")
	if dsn == "" {
		t.Skip("set DELPHI_TEST_DSN to run live PostgreSQL integration tests")
	}
	ctx := context.Background()
	store, err := db.Open(ctx, dsn, 6)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	_ = store.DeleteCollection(ctx, name)
	if _, err := store.UpsertCollection(ctx, db.UpsertCollectionParams{
		Name: name, StorageClass: storageClass, TextConfig: textConfig,
		FieldSchema: map[string]db.FieldDef{
			"source": {Type: "keyword"},
			"kind":   {Type: "keyword", Slot: "slot_k1"},
			"code":   {Type: "bool"},
			"line":   {Type: "int64"},
			"labels": {Type: "keyword[]", Slot: "tags"},
		},
	}); err != nil {
		t.Fatal(err)
	}
	return &filterFixture{t: t, ctx: ctx, store: store, ingest: ingest.NewService(store), engine: search.NewEngine(store, nil), name: name}
}

func (f *filterFixture) col() *db.Collection {
	f.t.Helper()
	col, err := f.store.GetCollection(f.ctx, f.name)
	if err != nil {
		f.t.Fatal(err)
	}
	return col
}

func (f *filterFixture) put(id string, version int64, text string, fields map[string]string, tags ...string) {
	f.t.Helper()
	col := f.col()
	if _, err := f.ingest.UpsertRecord(f.ctx, col, ingest.UpsertInput{
		ExternalID: id, SourceEpoch: col.SourceEpoch, Version: version, Text: &text, Fields: fields, Tags: tags,
		ContentHash: text, MetaHash: fmt.Sprint(fields, tags), Chunks: []ingest.ExplicitChunkInput{{Text: text}},
	}); err != nil {
		f.t.Fatal(err)
	}
}

// seed writes records whose field values are awkward on purpose: spellings that only match once parsed,
// quotes, operators and non-ASCII text.
func (f *filterFixture) seed() {
	sources := []string{"github:a/b@1.0", "o'brien & co", `c:\dir | (x)`, "日本語 источник", "", "x0abc"}
	bools := []string{"true", "TRUE", "t", "1", "false", "No", "0"}
	texts := []string{"configure the ignore rules", "hidden files are ignored by default", "deploy a server",
		"o'brien wrote the rules", "nothing relevant here"}
	for i := range 240 {
		fields := map[string]string{"source": sources[i%len(sources)], "code": bools[i%len(bools)], "line": fmt.Sprintf("%03d", i%50)}
		if i%4 != 0 {
			fields["kind"] = []string{"guide", "api"}[i%2]
		}
		var tags []string
		for j, tag := range []string{"red", "Red", "blue sky"} {
			if i%(j+2) == 0 {
				tags = append(tags, tag)
			}
		}
		f.put(fmt.Sprintf("r%03d", i), 1, fmt.Sprintf("%s %d", texts[i%len(texts)], i), fields, tags...)
	}
}

func (f *filterFixture) search(query string, where, scope *filter.Node) []string {
	f.t.Helper()
	resp, err := f.engine.Search(f.ctx, f.col(), search.Request{Query: &query, Mode: "lexical", Where: where, MandatoryFilter: scope, Limit: 250})
	if err != nil {
		f.t.Fatal(err)
	}
	ids := make([]string, 0, len(resp.Hits))
	for _, h := range resp.Hits {
		ids = append(ids, h.RecordExternalID)
	}
	slices.Sort(ids)
	return ids
}

// exact answers the same question without the BM25 index: every live record the filter accepts whose text
// contains a query term.
func (f *filterFixture) exact(query string, where, scope *filter.Node) []string {
	f.t.Helper()
	col := f.col()
	compiled, err := filter.CompileScoped(col, scope, where, nil, "", nil, "r", "r", 2)
	if err != nil {
		f.t.Fatal(err)
	}
	rows, err := f.store.Pool.Query(f.ctx, fmt.Sprintf(`
		SELECT DISTINCT r.external_id FROM %s r JOIN %s p ON p.record_id = r.id
		WHERE NOT r.deleted AND (%s)
		  AND tsvector_to_array(to_tsvector('%s', p.chunk_text)) && tsvector_to_array(to_tsvector('%s', $1))
		ORDER BY 1`, col.RecordsTable(), col.PassagesTable(), compiled.SQL, col.TextConfig, col.TextConfig), append([]any{query}, compiled.Args...)...)
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	ids := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			f.t.Fatal(err)
		}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (f *filterFixture) parse(expr string) *filter.Node {
	f.t.Helper()
	n, err := filter.ParseExpression(expr, f.col().FieldSchema)
	if err != nil {
		f.t.Fatalf("%s: %v", expr, err)
	}
	return n
}

// awkwardFilters covers every operator, alone and combined, over the values that seed writes.
func awkwardFilters() []string {
	longList := make([]string, 60)
	for i := range longList {
		longList[i] = fmt.Sprintf("%q", fmt.Sprintf("missing-%d", i))
	}
	return []string{
		`source = "github:a/b@1.0"`, `source = "o'brien & co"`, `source = "c:\\dir | (x)"`, `source = "日本語 источник"`,
		`source = ""`, `source = "x0abc"`, `source = "absent"`,
		`kind = guide`, `code = true`, `code = false`, `line = 7`, `line IN [7, 8, 9]`,
		`source IN ["github:a/b@1.0", "x0abc"]`, `source IN [` + strings.Join(longList, ",") + `, "x0abc"]`,
		`tags CONTAINS red`, `tags CONTAINS "blue sky"`, `labels CONTAINS Red`,
		`source = "github:a/b@1.0" AND code = true AND line = 0`,
		`source = "x0abc" OR kind = api`, `source = "x0abc" OR line > 45`, `kind = guide AND (line < 10 OR tags CONTAINS red)`,
		`NOT source = "x0abc"`, `source != "x0abc" AND kind = guide`, `source NOT IN ["x0abc"]`,
		`line >= 40`, `source PREFIX "git"`, `kind EXISTS`, `kind = guide AND NOT code = true`,
	}
}

func (f *filterFixture) checkMatchesExact() {
	f.t.Helper()
	filters := awkwardFilters()
	// More terms than one index condition holds, with the words that matter at both ends of the alphabet.
	longQuery := "configure wrote"
	for i := range 150 {
		longQuery += fmt.Sprintf(" m%c%cq", 'a'+i/26, 'a'+i%26)
	}
	queries := []string{"ignore rules", "o'brien", "configure hidden server deploy", longQuery}
	for _, expr := range filters {
		where := f.parse(expr)
		for _, q := range queries {
			got, want := f.search(q, where, nil), f.exact(q, where, nil)
			if !slices.Equal(got, want) {
				f.t.Errorf("%s, query %.30q: got %d records, want %d\n got %v\nwant %v", expr, q, len(got), len(want), got, want)
			}
		}
	}
}

func TestFilteredSearchReturnsExactlyWhatTheFilterAllows(t *testing.T) {
	// Each configuration has its own parser or dictionaries, and the filter tokens must survive all of them.
	for _, textConfig := range []string{"english", "simple", "code", "german"} {
		t.Run(textConfig, func(t *testing.T) {
			f := newFilterFixture(t, "e2e.filter_exact_"+textConfig, textConfig)
			f.seed()
			if !f.col().FilterIndexReady {
				t.Fatal("a new collection must start with the filtered index")
			}
			f.checkMatchesExact()
		})
	}
}

func TestScopeAndStopWordsWithIndexedFilters(t *testing.T) {
	f := newFilterFixture(t, "e2e.filter_scope", "english")
	f.seed()
	if got := f.search("the and of", f.parse(`kind = guide`), nil); len(got) != 0 {
		t.Errorf("a query of stop words returned %v", got)
	}
	scope := f.parse(`source = "x0abc"`)
	if got, want := f.search("rules", nil, scope), f.exact("rules", nil, scope); len(want) == 0 || !slices.Equal(got, want) {
		t.Errorf("scoped search: got %v, want %v", got, want)
	}
	if got := f.search("rules", f.parse(`source = "github:a/b@1.0"`), scope); len(got) != 0 {
		t.Errorf("a caller's filter escaped the scope: %v", got)
	}
}

func TestMetadataEditMovesARecordBetweenFilters(t *testing.T) {
	f := newFilterFixture(t, "e2e.filter_edit", "english")
	f.put("doc", 1, "ignore rules", map[string]string{"source": "old"}, "draft")
	f.put("doc", 2, "ignore rules", map[string]string{"source": "new"}, "final")
	for expr, want := range map[string]int{`source = old`: 0, `tags CONTAINS draft`: 0, `source = new`: 1, `tags CONTAINS final`: 1} {
		if got := f.search("rules", f.parse(expr), nil); len(got) != want {
			t.Errorf("%s: got %v, want %d records", expr, got, want)
		}
	}
}

// A small source must not cost a walk through everyone else's passages.
func TestSmallSourceReadsOnlyItsOwnRecords(t *testing.T) {
	f := newFilterFixture(t, "e2e.filter_cost", "english")
	// Each backend reports its reads up to 10 seconds late, so the inserts of another connection could be
	// counted against the search. Run everything on one, which flushes its own before each reading.
	single, err := db.Open(f.ctx, os.Getenv("DELPHI_TEST_DSN"), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer single.Close()
	f.store, f.ingest, f.engine = single, ingest.NewService(single), search.NewEngine(single, nil)

	for i := range 400 {
		f.put(fmt.Sprintf("big%d", i), 1, "ignore rules", map[string]string{"source": "big"})
	}
	for i := range 3 {
		f.put(fmt.Sprintf("tiny%d", i), 1, "ignore rules", map[string]string{"source": "tiny"})
	}
	if _, err := f.store.Pool.Exec(f.ctx, "ANALYZE "+f.col().RecordsTable()); err != nil {
		t.Fatal(err)
	}

	read := func() (n int64) {
		if _, err := single.Pool.Exec(f.ctx, `SELECT pg_stat_force_next_flush()`); err != nil {
			t.Fatal(err)
		}
		if err := single.Pool.QueryRow(f.ctx, `
			SELECT pg_stat_get_tuples_returned(c.oid) + pg_stat_get_tuples_fetched(c.oid)
			FROM pg_class c WHERE c.oid = $1::regclass`, f.col().RecordsTable()).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := read()
	if got := f.search("ignore rules", f.parse(`source = tiny AND NOT kind = guide`), nil); len(got) != 0 {
		t.Fatalf("records without a kind must not satisfy NOT kind = guide: %v", got)
	}
	if got := f.search("ignore rules", f.parse(`source = tiny`), nil); len(got) != 3 {
		t.Fatalf("got %v", got)
	}
	if n := read() - before; n > 50 {
		t.Errorf("searching a source of 3 read %d records", n)
	}
}

func TestFilterIndexUpgradeAndSelfHealing(t *testing.T) {
	f := newFilterFixture(t, "e2e.filter_upgrade", "english")
	f.seed()
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := f.store.Pool.Exec(f.ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	index := func() {
		t.Helper()
		if err := f.ingest.IndexFilters(f.ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	hasIndex := func(name string) (ok bool) {
		t.Helper()
		if err := f.store.Pool.QueryRow(f.ctx, `SELECT to_regclass('public.' || $1) IS NOT NULL`, name).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}
	col := f.col()

	// Put the collection in the state the previous release leaves behind.
	exec("DROP INDEX " + col.PassagesFilterBM25Idx())
	exec("UPDATE " + col.PassagesTable() + " SET filter_tokens = ''")
	exec(fmt.Sprintf("CREATE INDEX %s ON %s USING bm25 (chunk_text) WITH (text_config='english')", col.PassagesBM25Idx(), col.PassagesTable()))
	exec("UPDATE collections SET filter_index_ready_at = NULL, filter_index_seq = 0 WHERE id = $1", col.ID)
	f.checkMatchesExact()

	index()
	if !f.col().FilterIndexReady {
		t.Fatal("the indexer did not switch the collection over")
	}
	f.checkMatchesExact()

	// A replica on the previous release edits metadata without touching tokens.
	exec("UPDATE " + col.RecordsTable() + " SET fields = fields || '{\"source\": \"moved\"}', write_seq = nextval('delphi_write_seq') WHERE external_id = 'r000'")
	if got := f.search("configure", f.parse(`source = moved`), nil); len(got) != 0 {
		t.Fatalf("expected the edit to be invisible before the next pass, got %v", got)
	}
	index()
	if got := f.search("configure", f.parse(`source = moved`), nil); !slices.Equal(got, []string{"r000"}) {
		t.Fatalf("stale tokens were not corrected: %v", got)
	}

	// A build interrupted halfway leaves an invalid index, which must be replaced and not trusted.
	exec("UPDATE pg_index SET indisvalid = false WHERE indexrelid = $1::regclass", col.PassagesFilterBM25Idx())
	exec("UPDATE collections SET filter_index_ready_at = NULL WHERE id = $1", col.ID)
	index()
	var valid bool
	if err := f.store.Pool.QueryRow(f.ctx, `SELECT indisvalid FROM pg_index WHERE indexrelid = $1::regclass`, col.PassagesFilterBM25Idx()).Scan(&valid); err != nil || !valid {
		t.Fatalf("index valid = %v, err = %v", valid, err)
	}
	f.checkMatchesExact()

	// The superseded index stays through the rollback window, then goes.
	if !hasIndex(col.PassagesBM25Idx()) {
		t.Fatal("the previous index was dropped inside the rollback window")
	}
	exec("UPDATE collections SET filter_index_ready_at = now() - interval '8 days' WHERE id = $1", col.ID)
	index()
	if hasIndex(col.PassagesBM25Idx()) {
		t.Fatal("the previous index outlived the rollback window")
	}
	f.checkMatchesExact()
}

// The NATS control path creates collections without naming a model.
func TestNewCollectionsUseTheConfiguredEmbeddingModel(t *testing.T) {
	f := newFixture(t, "default-model", "english", db.StorageClassFull)
	f.store.EmbedModel, f.store.LiteLLMModel = "configured-id", "gateway/configured"
	const name = "default-model-new"
	_ = f.store.DeleteCollection(f.ctx, name)
	col, err := f.store.UpsertCollection(f.ctx, db.UpsertCollectionParams{Name: name})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.store.DeleteCollection(f.ctx, name) })
	if got := f.store.GetGenerationLiteLLMModel(f.ctx, col.ActiveGeneration); got != "gateway/configured" {
		t.Fatalf("new collection embeds with %q", got)
	}
	gen, err := f.store.CreateGeneration(f.ctx, col, "", "", "")
	if err != nil {
		t.Fatal(err)
	}
	if gen.EmbedModel != "configured-id" || gen.LiteLLMModel != "gateway/configured" {
		t.Fatalf("new generation embeds with %q, %q", gen.EmbedModel, gen.LiteLLMModel)
	}
}
