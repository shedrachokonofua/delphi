package e2e_test

import (
	"context"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/ltr"
	"github.com/shedrachokonofua/delphi/internal/nearest"
	"github.com/shedrachokonofua/delphi/internal/worker"

	"github.com/jackc/pgx/v5"
	pgvector "github.com/pgvector/pgvector-go"
)

// hookEmbedder calls before each embedding whatever a test wants to happen while the model runs.
type hookEmbedder struct {
	deterministicEmbedder
	during func()
}

func (h *hookEmbedder) Embed(ctx context.Context, model string, inputs []string) ([][]float32, error) {
	if h.during != nil {
		h.during()
	}
	return h.deterministicEmbedder.Embed(ctx, model, inputs)
}

type vectorFixture struct {
	*filterFixture
	embedder *hookEmbedder
	worker   *worker.Worker
}

func newVectorFixture(t *testing.T, name string) *vectorFixture {
	t.Helper()
	f := &vectorFixture{filterFixture: newFixture(t, name, "english", db.StorageClassFull), embedder: &hookEmbedder{}}
	f.worker = worker.New(f.store, worker.NewScheduler(f.embedder), 0, nil)
	return f
}

func (f *vectorFixture) embed() {
	f.t.Helper()
	for {
		worked, err := f.worker.ProcessOne(f.ctx)
		if err != nil {
			f.t.Fatal(err)
		}
		if !worked {
			return
		}
	}
}

func (f *vectorFixture) exec(sql string, args ...any) {
	f.t.Helper()
	if _, err := f.store.Pool.Exec(f.ctx, sql, args...); err != nil {
		f.t.Fatalf("%s: %v", sql, err)
	}
}

func (f *vectorFixture) index() {
	f.t.Helper()
	if err := f.ingest.IndexFilters(f.ctx, nil); err != nil {
		f.t.Fatal(err)
	}
}

func (f *vectorFixture) find(col *db.Collection, vec []float32, depth int, nf nearest.Filter) []string {
	f.t.Helper()
	found, err := nearest.Find(f.ctx, f.store, col, vec, ingest.BinaryQuantize(vec), depth, nf)
	if err != nil {
		f.t.Fatal(err)
	}
	ids := make([]string, len(found))
	for i, p := range found {
		ids[i] = fmt.Sprintf("%s/%d", p.ExternalID, p.ID)
	}
	return ids
}

// exactVectors answers the same question by joining every record and applying the filter before ranking.
func (f *vectorFixture) exactVectors(vec []float32, depth int, nf nearest.Filter) []string {
	f.t.Helper()
	col := f.col()
	compiled, err := filter.CompileScoped(col, nf.Mandatory, nf.Where, nf.Refinements, "", nf.AsOf, "r", "r", 8)
	if err != nil {
		f.t.Fatal(err)
	}
	args := append([]any{ingest.BinaryQuantize(vec), pgvector.NewHalfVector(vec), depth, col.ActiveGeneration, nf.Modalities, nf.RecordIDs, nf.ExcludeExternalID}, compiled.Args...)
	rows, err := f.store.Pool.Query(f.ctx, fmt.Sprintf(`
		WITH near AS MATERIALIZED (
			SELECT b.passage_id, r.external_id
			FROM passage_bits b JOIN %s r ON r.id = b.record_id
			WHERE b.generation_id = $4 AND NOT r.deleted AND (%s)
			  AND ($5::text[] IS NULL OR b.modality = ANY($5)) AND ($6::bigint[] IS NULL OR r.id = ANY($6)) AND r.external_id <> $7
			ORDER BY b.bits <~> $1::bit(1024), b.passage_id LIMIT $3)
		SELECT external_id || '/' || n.passage_id FROM near n
		JOIN passage_vectors v ON v.generation_id = $4 AND v.passage_id = n.passage_id
		ORDER BY 1.0 - (v.embedding <=> $2) DESC, n.passage_id`, col.RecordsTable(), compiled.SQL), args...)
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
	if err := rows.Err(); err != nil {
		f.t.Fatal(err)
	}
	return ids
}

func randomVector(rng *rand.Rand) []float32 {
	v := make([]float32, 1024)
	sum := 0.0
	for i := range v {
		v[i] = float32(rng.NormFloat64())
		sum += float64(v[i]) * float64(v[i])
	}
	for i := range v {
		v[i] /= float32(math.Sqrt(sum))
	}
	return v
}

func (f *vectorFixture) checkVectorsMatchExact() {
	f.t.Helper()
	rng := rand.New(rand.NewPCG(1, 2))
	col := f.col()
	filters := []nearest.Filter{{}, {Mandatory: f.parse(`source = "x0abc"`)}, {Mandatory: f.parse(`source = "x0abc"`), Where: f.parse(`kind = api`)},
		{Refinements: map[string][]string{"kind": {"guide"}, "labels": {"red", "Red"}}},
		{Modalities: []string{"text"}}, {Modalities: []string{"image"}}, {ExcludeExternalID: "r007"},
		{Where: f.parse(`code = true`), ExcludeExternalID: "r007"}}
	past, now := time.Now().Add(-24*time.Hour), time.Now().Add(time.Hour)
	filters = append(filters, nearest.Filter{AsOf: &past, Where: f.parse(`kind = guide`)}, nearest.Filter{AsOf: &now})
	var some []int64
	if err := f.store.Pool.QueryRow(f.ctx, `SELECT array_agg(id) FROM (SELECT id FROM `+col.RecordsTable()+` ORDER BY external_id LIMIT 9) x`).Scan(&some); err != nil {
		f.t.Fatal(err)
	}
	filters = append(filters, nearest.Filter{RecordIDs: some}, nearest.Filter{RecordIDs: some, Where: f.parse(`kind = guide`)})
	labels := make([]string, len(filters))
	for i := range filters {
		labels[i] = fmt.Sprintf("filter %d", i)
	}
	for _, expr := range awkwardFilters() {
		filters, labels = append(filters, nearest.Filter{Where: f.parse(expr)}), append(labels, expr)
	}
	for i, nf := range filters {
		// Depths that a filter can meet at once, only after widening, or never.
		for _, depth := range []int{3, 30, 500} {
			vec := randomVector(rng)
			got, want := f.find(col, vec, depth, nf), f.exactVectors(vec, depth, nf)
			if !slices.Equal(got, want) {
				f.t.Errorf("%s, depth %d: got %d, want %d\n got %v\nwant %v", labels[i], depth, len(got), len(want), got, want)
			}
		}
	}
}

func TestFilteredVectorSearchReturnsExactlyTheNearestAllowed(t *testing.T) {
	f := newVectorFixture(t, "e2e.vector_exact")
	f.seed()
	f.embed()
	if !f.col().VectorFilterReady {
		t.Fatal("a new collection must start with the vector filter index")
	}
	f.checkVectorsMatchExact()
}

func TestVectorSearchFollowsMetadataEdits(t *testing.T) {
	f := newVectorFixture(t, "e2e.vector_edit")
	vec := randomVector(rand.New(rand.NewPCG(3, 4)))
	check := func(when string, want map[string]int) {
		t.Helper()
		for expr, n := range want {
			if got := f.find(f.col(), vec, 10, nearest.Filter{Where: f.parse(expr)}); len(got) != n {
				t.Errorf("%s, %s: got %v, want %d", when, expr, got, n)
			}
		}
	}
	f.put("doc", 1, "ignore rules", map[string]string{"source": "old", "kind": "a"}, "draft")
	f.embed()
	f.put("doc", 2, "ignore rules", map[string]string{"source": "new", "kind": "b"}, "final")
	check("after an edit", map[string]int{`source = old`: 0, `kind = a`: 0, `tags CONTAINS draft`: 0, `source = new`: 1, `kind = b`: 1, `tags CONTAINS final`: 1})

	// The model runs outside any transaction, so an edit can land between reading a record and storing its vector.
	f.put("late", 1, "hidden files", map[string]string{"source": "early", "kind": "early"}, "early")
	f.embedder.during = func() {
		f.embedder.during = nil
		f.put("late", 2, "hidden files", map[string]string{"source": "late", "kind": "late"}, "late")
	}
	f.embed()
	check("after an edit during embedding", map[string]int{`source = early`: 0, `kind = early`: 0, `tags CONTAINS early`: 0, `source = late`: 1, `kind = late`: 1, `tags CONTAINS late`: 1})
	f.checkCopiesAreCurrent()
}

// checkCopiesAreCurrent compares everything stored beside each vector with its record.
func (f *vectorFixture) checkCopiesAreCurrent() {
	f.t.Helper()
	col := f.col()
	rows, err := f.store.Pool.Query(f.ctx, fmt.Sprintf(`
		SELECT r.external_id, p.filter_tokens, b.filter_tokens,
		       (b.group_key, b.slot_k1, b.slot_k2, b.slot_b1, b.tags) IS NOT DISTINCT FROM (r.group_key, r.slot_k1, r.slot_k2, r.slot_b1, r.tags)
		FROM %s b JOIN %s p ON p.id = b.passage_id JOIN %s r ON r.id = b.record_id`, col.BitsTable(), col.PassagesTable(), col.RecordsTable()))
	if err != nil {
		f.t.Fatal(err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var id, tokens string
		var ids []int32
		var same bool
		if err := rows.Scan(&id, &tokens, &ids, &same); err != nil {
			f.t.Fatal(err)
		}
		n++
		if !same || !slices.Equal(ids, filter.TokenIDs(tokens)) {
			f.t.Errorf("%s: vector row is stale (columns current: %v, tokens %v for %q)", id, same, ids, tokens)
		}
	}
	if err := rows.Err(); err != nil || n == 0 {
		f.t.Fatalf("checked %d rows, err %v", n, err)
	}
}

// An embedding must not deadlock with a batch of edits that holds its records, and must wait for it.
func TestEmbeddingWaitsForAnOpenEdit(t *testing.T) {
	f := newVectorFixture(t, "e2e.vector_wait")
	f.put("doc", 1, "ignore rules", map[string]string{"source": "old"})
	released := make(chan struct{})
	f.embedder.during = func() {
		f.embedder.during = nil
		tx, err := f.store.Pool.Begin(f.ctx)
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := tx.Exec(f.ctx, `SELECT 1 FROM `+f.col().RecordsTable()+` FOR UPDATE`); err != nil {
			t.Error(err)
		}
		go func() {
			time.Sleep(300 * time.Millisecond)
			close(released)
			_ = tx.Rollback(f.ctx)
		}()
	}
	f.embed()
	select {
	case <-released:
	default:
		t.Fatal("the vector was stored while an edit held the record")
	}
	f.checkCopiesAreCurrent()
}

func TestVectorFilterUpgradeAndSelfHealing(t *testing.T) {
	f := newVectorFixture(t, "e2e.vector_upgrade")
	f.seed()
	f.embed()
	col := f.col()
	idx := db.VectorFilterIndexes(col.ActiveGeneration)

	// Put the generation in the state the previous release leaves behind.
	for _, i := range idx {
		f.exec("DROP INDEX " + i.Name)
	}
	f.exec("UPDATE " + col.BitsTable() + " SET filter_tokens = NULL")
	f.exec("UPDATE embedding_generations SET filter_index_ready_at = NULL, filter_index_seq = NULL WHERE id = $1", col.ActiveGeneration)
	if f.col().VectorFilterReady {
		t.Fatal("the generation still claims to be ready")
	}
	f.checkVectorsMatchExact()

	f.index()
	if !f.col().VectorFilterReady {
		t.Fatal("the indexer did not switch the generation over")
	}
	f.checkVectorsMatchExact()
	f.checkCopiesAreCurrent()

	// A replica on the previous release edits one record and embeds another without knowing the column.
	moved := filter.RecordTokens(map[string]string{"source": "moved"}, nil)
	f.exec(`UPDATE ` + col.RecordsTable() + ` SET fields = '{"source": "moved"}', tags = '{}', slot_k1 = NULL, slot_b1 = NULL, write_seq = nextval('delphi_write_seq') WHERE external_id = 'r000'`)
	f.exec(`UPDATE `+col.PassagesTable()+` SET filter_tokens = $1 WHERE record_id = (SELECT id FROM `+col.RecordsTable()+` WHERE external_id = 'r000')`, moved)
	f.exec(`UPDATE ` + col.BitsTable() + ` SET slot_k1 = NULL, slot_b1 = NULL, tags = '{}' WHERE record_id = (SELECT id FROM ` + col.RecordsTable() + ` WHERE external_id = 'r000')`)
	f.exec(`UPDATE ` + col.BitsTable() + ` SET filter_tokens = NULL WHERE record_id = (SELECT id FROM ` + col.RecordsTable() + ` WHERE external_id = 'r001')`)
	f.index()
	if got := f.find(f.col(), randomVector(rand.New(rand.NewPCG(5, 6))), 10, nearest.Filter{Where: f.parse(`source = moved`)}); len(got) != 1 {
		t.Fatalf("stale tokens were not corrected: %v", got)
	}
	f.checkVectorsMatchExact()
	f.checkCopiesAreCurrent()

	// A build interrupted halfway leaves an invalid index, which must be replaced and not trusted.
	f.exec("UPDATE pg_index SET indisvalid = false WHERE indexrelid = $1::regclass", idx[0].Name)
	f.exec("UPDATE embedding_generations SET filter_index_ready_at = NULL WHERE id = $1", col.ActiveGeneration)
	f.index()
	var valid bool
	if err := f.store.Pool.QueryRow(f.ctx, `SELECT indisvalid FROM pg_index WHERE indexrelid = $1::regclass`, idx[0].Name).Scan(&valid); err != nil || !valid {
		t.Fatalf("index valid = %v, err = %v", valid, err)
	}
	f.checkVectorsMatchExact()

	// A second generation is filled while the first one serves, and is ready before anyone switches to it.
	gen, err := f.store.CreateGeneration(f.ctx, f.col(), "next", "next", "v1")
	if err != nil {
		t.Fatal(err)
	}
	f.embed()
	// Edits after a record was embedded must reach the waiting generation too.
	f.put("r002", 9, "ignore rules rewritten", map[string]string{"source": "second"})
	f.put("late", 1, "ignore rules late", map[string]string{"source": "before", "kind": "guide"}, "red")
	f.embed()
	f.put("late", 2, "ignore rules late", map[string]string{"source": "after", "kind": "api"}, "blue")
	if _, err := f.ingest.DeleteRecord(f.ctx, f.col(), "r004", nil, nil); err != nil {
		t.Fatal(err)
	}
	var orphans int
	if err := f.store.Pool.QueryRow(f.ctx, fmt.Sprintf(`
		SELECT (SELECT count(*) FROM passage_bits_g%[1]d b WHERE NOT EXISTS (SELECT FROM %[2]s p WHERE p.id = b.passage_id))
		     + (SELECT count(*) FROM passage_vectors_g%[1]d v WHERE NOT EXISTS (SELECT FROM %[2]s p WHERE p.id = v.passage_id))`, gen.ID, f.col().PassagesTable())).Scan(&orphans); err != nil || orphans != 0 {
		t.Fatalf("%d vectors outlived their passages, err %v", orphans, err)
	}
	if _, err := f.store.PromoteGeneration(f.ctx, f.col(), gen.ID); err != nil {
		t.Fatal(err)
	}
	if c := f.col(); c.ActiveGeneration != gen.ID || !c.VectorFilterReady {
		t.Fatalf("generation %d, ready %v", c.ActiveGeneration, c.VectorFilterReady)
	}
	f.checkVectorsMatchExact()
	f.checkCopiesAreCurrent()
}

// A filtered vector search must read its own rows, not the whole collection.
func TestFilteredVectorSearchReadsOnlyItsOwnRows(t *testing.T) {
	f := newVectorFixture(t, "e2e.vector_cost")
	single, err := db.Open(f.ctx, os.Getenv("DELPHI_TEST_DSN"), 1) // see TestSmallSourceReadsOnlyItsOwnRecords
	if err != nil {
		t.Fatal(err)
	}
	defer single.Close()
	f.store, f.ingest = single, ingest.NewService(single)
	f.worker = worker.New(single, worker.NewScheduler(f.embedder), 0, nil)
	for i := range 2000 {
		f.put(fmt.Sprintf("big%d", i), 1, fmt.Sprintf("ignore rules %d", i), map[string]string{"source": "big"})
	}
	for i := range 3 {
		f.put(fmt.Sprintf("tiny%d", i), 1, fmt.Sprintf("ignore rules %d", i), map[string]string{"source": "tiny"})
	}
	f.embed()
	col := f.col()
	f.exec("ANALYZE " + col.RecordsTable())
	f.exec("ANALYZE " + col.BitsTable())

	read := func(table string) (n int64) {
		f.exec(`SELECT pg_stat_force_next_flush()`)
		if err := single.Pool.QueryRow(f.ctx, `SELECT pg_stat_get_tuples_returned($1::regclass) + pg_stat_get_tuples_fetched($1::regclass)`, table).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	records, bits := read(col.RecordsTable()), read(col.BitsTable())
	if got := f.find(col, randomVector(rand.New(rand.NewPCG(7, 8))), 160, nearest.Filter{Where: f.parse(`source = tiny`)}); len(got) != 3 {
		t.Fatalf("got %v", got)
	}
	if r, b := read(col.RecordsTable())-records, read(col.BitsTable())-bits; r > 20 || b > 20 {
		t.Errorf("a source of 3 read %d records and %d vectors", r, b)
	}
}

// Counting a large collection takes seconds, so a search must never wait for it.
func TestFreshnessDoesNotWaitForACount(t *testing.T) {
	f := newVectorFixture(t, "e2e.freshness")
	f.seed()
	coverage := func() float64 {
		t.Helper()
		fr, err := f.store.GetFreshness(f.ctx, f.col())
		if err != nil {
			t.Fatal(err)
		}
		return fr.GenerationCoverage
	}
	f.exec("ANALYZE " + f.col().PassagesTable())
	if got := coverage(); got != 0 {
		t.Fatalf("coverage before embedding is %v", got)
	}
	f.embed()
	f.store.InvalidateFreshness(f.col().ID)
	for deadline := time.Now().Add(5 * time.Second); coverage() != 1; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("coverage stays at %v after embedding", coverage())
		}
	}

	// Nothing can count while the table is locked.
	lock, err := f.store.Pool.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Rollback(f.ctx)
	if _, err := lock.Exec(f.ctx, `LOCK TABLE `+f.col().PassagesTable()+` IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	f.store.InvalidateFreshness(f.col().ID)
	for range 5 {
		start := time.Now()
		if got := coverage(); got != 1 {
			t.Errorf("reported coverage %v instead of the last known 1", got)
		}
		if took := time.Since(start); took > time.Second {
			t.Fatalf("waited %v for a count", took)
		}
	}
}

func TestLoggingSearchFeaturesDoesNotHoldUpASearch(t *testing.T) {
	f := newVectorFixture(t, "e2e.feature_logs")
	svc := ltr.NewService(f.store)
	log := func(id string) {
		svc.LogSearchFeatures(f.ctx, id, f.col().ID, "default", "q", []ltr.LoggedCandidate{{RecordExternalID: "a", Position: 1, Features: []float64{1}}, {RecordExternalID: "b", Position: 2, Features: []float64{2}}})
	}
	lock, err := f.store.Pool.Begin(f.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lock.Exec(f.ctx, `LOCK TABLE search_feature_logs IN ACCESS EXCLUSIVE MODE`); err != nil {
		t.Fatal(err)
	}
	id := fmt.Sprintf("logged-%d", time.Now().UnixNano())
	start := time.Now()
	log(id)
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Errorf("a search waited %v for its log", took)
	}
	if err := lock.Rollback(f.ctx); err != nil {
		t.Fatal(err)
	}
	svc.FlushFeatureLogs()
	var n int
	if err := f.store.Pool.QueryRow(f.ctx, `SELECT count(*) FROM search_feature_logs WHERE search_id = $1`, id).Scan(&n); err != nil || n != 2 {
		t.Fatalf("stored %d rows, err %v", n, err)
	}
}

// The planner setting behind QueryByID must hold for its query and must not stay on the pooled connection.
func TestReadAheadSettingStaysInsideItsQuery(t *testing.T) {
	store, err := db.Open(context.Background(), dsn(t), 1)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	for range 2 { // the second round uses prepared statements
		var inside, after string
		if err := store.QueryByID(context.Background(), `SELECT current_setting('enable_indexscan')`, nil, func(rows pgx.Rows) error { return rows.Scan(&inside) }); err != nil {
			t.Fatal(err)
		}
		if err := store.Pool.QueryRow(context.Background(), `SELECT current_setting('enable_indexscan')`).Scan(&after); err != nil {
			t.Fatal(err)
		}
		if inside != "off" || after != "on" {
			t.Fatalf("enable_indexscan was %q inside and %q afterwards", inside, after)
		}
	}
}

func dsn(t *testing.T) string {
	t.Helper()
	v := os.Getenv("DELPHI_TEST_DSN")
	if v == "" {
		t.Skip("set DELPHI_TEST_DSN to run live PostgreSQL integration tests")
	}
	return v
}
