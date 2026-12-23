package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	pgvector "github.com/pgvector/pgvector-go"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/ingest"
)

// probe is one source whose filtered searches are measured. Sizes follow the shape that made
// production slow: one collection holding many sources, from tens of thousands of records to a handful.
type probe struct {
	Key     string
	Records int
}

func probes(total int) []probe {
	scale := float64(total) / 263000
	out := []probe{}
	for _, n := range []int{30741, 14923, 9915, 6384, 3321, 1000, 300, 49, 5} {
		out = append(out, probe{Key: fmt.Sprintf("probe/%05d", n), Records: max(1, int(math.Round(float64(n)*scale)))})
	}
	return out
}

const vocabSize = 40000

// vocabulary builds stable pseudo-words. The first entries are the words the benchmark queries use, so a
// Zipf draw makes them common in every source, as "configure" or "file" are in real documentation.
func vocabulary(rng *rand.Rand) []string {
	head := strings.Fields("file configure rule default option value server run command path list hidden ignore directory " +
		"set build request cluster table index query token deploy worker")
	syl := []string{"ba", "co", "di", "fe", "gu", "ha", "ki", "lo", "mu", "ne", "or", "pa", "qui", "ra", "su", "te", "ul", "vi", "wo", "xe", "ya", "zu", "tra", "ple"}
	seen := map[string]bool{}
	words := append([]string(nil), head...)
	for _, w := range head {
		seen[w] = true
	}
	for len(words) < vocabSize {
		var sb strings.Builder
		for range 2 + rng.IntN(3) {
			sb.WriteString(syl[rng.IntN(len(syl))])
		}
		if w := sb.String(); !seen[w] {
			seen[w] = true
			words = append(words, w)
		}
	}
	return words
}

func seed(ctx context.Context, store *db.Store, name string, total int) error {
	schema := map[string]db.FieldDef{
		"source_key": {Type: "keyword"},
		"doc_kind":   {Type: "keyword"},
		"has_code":   {Type: "bool"},
		"immutable":  {Type: "bool"},
		"start_line": {Type: "int64"},
	}
	col, err := store.UpsertCollection(ctx, db.UpsertCollectionParams{Name: name, FieldSchema: schema})
	if err != nil {
		return err
	}

	rng := rand.New(rand.NewPCG(7, 11))
	words := vocabulary(rng)
	zipf := rand.NewZipf(rng, 1.07, 12, vocabSize-1)

	// Lay sources out one after another, as a crawler ingesting one repository at a time does.
	var keys []string
	ps := probes(total)
	left := total
	for _, p := range ps {
		left -= p.Records
	}
	var sources []probe
	for i := 0; left > 0; i++ {
		n := min(left, 20+int(rng.ExpFloat64()*1400))
		sources = append(sources, probe{Key: fmt.Sprintf("filler/%04d", i), Records: n})
		left -= n
	}
	sources = append(sources, ps...)
	rng.Shuffle(len(sources), func(i, j int) { sources[i], sources[j] = sources[j], sources[i] })
	for _, s := range sources {
		for range s.Records {
			keys = append(keys, s.Key)
		}
	}

	conn, err := store.Pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	// Build the BM25 indexes after the load: the same index, minutes sooner.
	for _, idx := range []string{col.PassagesFilterBM25Idx(), col.RecordsBM25Idx(), col.RecordsTitleBM25Idx()} {
		if _, err := conn.Exec(ctx, "DROP INDEX public."+idx); err != nil {
			return err
		}
	}

	kinds := []string{"guide", "reference", "readme", "changelog"}
	n := len(keys)
	texts := func(i int) string {
		r := 60 + rng.IntN(180)
		var sb strings.Builder
		for j := range r {
			if j > 0 {
				sb.WriteByte(' ')
			}
			sb.WriteString(words[zipf.Uint64()])
		}
		return sb.String()
	}
	copyRows := func(table string, cols []string, row func(i int) ([]any, error)) error {
		t := time.Now()
		_, err := conn.Conn().CopyFrom(ctx, pgx.Identifier{"public", table}, cols, pgx.CopyFromSlice(n, row))
		fmt.Printf("  %-22s %d rows  %v\n", table, n, time.Since(t).Round(time.Millisecond))
		return err
	}

	if err := copyRows(col.RecordsTable(),
		[]string{"collection_id", "id", "external_id", "epoch_seq", "version", "write_seq", "content_hash", "meta_hash", "current_set_id", "fields", "title"},
		func(i int) ([]any, error) {
			f, _ := json.Marshal(map[string]string{
				"source_key": keys[i], "doc_kind": kinds[rng.IntN(len(kinds))],
				"has_code": fmt.Sprint(rng.IntN(3) == 0), "start_line": fmt.Sprint(rng.IntN(4000)),
				"file_path": fmt.Sprintf("docs/%d.md", i/6), "immutable": "true",
			})
			id := int64(i + 1)
			return []any{col.ID, id, fmt.Sprintf("doc-%07d", i), int64(1), int64(1), id, "h", "m", id, f, "t"}, nil
		}); err != nil {
		return err
	}
	if err := copyRows(col.PassageSetsTable(),
		[]string{"collection_id", "id", "record_id", "epoch_seq", "record_version", "chunker_version", "chunk_count"},
		func(i int) ([]any, error) {
			id := int64(i + 1)
			return []any{col.ID, id, id, int64(1), int64(1), "v1", 1}, nil
		}); err != nil {
		return err
	}
	if err := copyRows(col.PassagesTable(),
		[]string{"collection_id", "id", "set_id", "record_id", "chunk_index", "chunk_id", "chunk_input_hash", "token_count", "chunk_text"},
		func(i int) ([]any, error) {
			id := int64(i + 1)
			return []any{col.ID, id, id, id, 0, "c", "h", 150, texts(i)}, nil
		}); err != nil {
		return err
	}
	vec := make([]float32, 1024)
	vecs := rand.New(rand.NewPCG(3, 5))
	fill := func(r *rand.Rand) {
		for j := range vec {
			vec[j] = float32(r.NormFloat64()) / 32
		}
	}
	if err := copyRows(col.VectorsTable(),
		[]string{"generation_id", "passage_id", "chunk_input_hash", "embedding"},
		func(i int) ([]any, error) {
			fill(vecs)
			return []any{col.ActiveGeneration, int64(i + 1), "h", pgvector.NewHalfVector(append([]float32(nil), vec...))}, nil
		}); err != nil {
		return err
	}
	vecs = rand.New(rand.NewPCG(3, 5))
	if _, err := conn.Exec(ctx, `CREATE TEMP TABLE seed_bits (passage_id bigint, bits text)`); err != nil {
		return err
	}
	if _, err := conn.Conn().CopyFrom(ctx, pgx.Identifier{"seed_bits"}, []string{"passage_id", "bits"}, pgx.CopyFromSlice(n, func(i int) ([]any, error) {
		fill(vecs)
		return []any{int64(i + 1), ingest.BinaryQuantize(vec)}, nil
	})); err != nil {
		return err
	}
	for _, stmt := range []string{
		fmt.Sprintf(`SELECT setval('delphi_write_seq', %d)`, n),
		fmt.Sprintf(`INSERT INTO public.%s (generation_id, passage_id, record_id, bits) SELECT %d, passage_id, passage_id, bits::bit(1024) FROM seed_bits`, col.BitsTable(), col.ActiveGeneration),
		`DROP TABLE seed_bits`,
		fmt.Sprintf(`CREATE INDEX %s ON public.%s USING bm25 (chunk_text) WITH (text_config='english')`, col.PassagesBM25Idx(), col.PassagesTable()),
		// Start as a collection from before filter tokens, so a seeded run also exercises the upgrade.
		fmt.Sprintf(`UPDATE collections SET filter_index_ready_at = NULL WHERE id = %d`, col.ID),
		fmt.Sprintf(`UPDATE embedding_generations SET filter_index_ready_at = NULL, filter_index_seq = NULL WHERE id = %d`, col.ActiveGeneration),
		fmt.Sprintf(`CREATE INDEX %s ON public.%s USING bm25 (body) WITH (text_config='english')`, col.RecordsBM25Idx(), col.RecordsTable()),
		fmt.Sprintf(`CREATE INDEX %s ON public.%s USING bm25 (title) WITH (text_config='english')`, col.RecordsTitleBM25Idx(), col.RecordsTable()),
		fmt.Sprintf(`VACUUM ANALYZE public.%s, public.%s, public.%s, public.%s`, col.RecordsTable(), col.PassagesTable(), col.BitsTable(), col.VectorsTable()),
	} {
		t := time.Now()
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("%s: %w", stmt, err)
		}
		fmt.Printf("  %-90.90s %v\n", stmt, time.Since(t).Round(time.Millisecond))
	}
	return nil
}
