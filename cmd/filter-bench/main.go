// Command filter-bench measures search under filters of every selectivity in one large collection.
//
//	filter-bench -seed              load a skewed corpus (one collection, sources from 5 to 30,000+ records)
//	filter-bench                    measure text search with the filtered BM25 index
//	filter-bench -vector            measure vector search with the filtered vector index
//	filter-bench -unfiltered-index  measure the same searches without the filtered index
//
// Point -dsn at a throwaway database: seeding creates a collection and switching indexes edits its row.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"slices"
	"time"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/nearest"
	"github.com/shedrachokonofua/delphi/internal/search"
)

// Each query mixes words common in every source with rarer ones, as real questions do.
var queries = []string{
	"configure ignore rules hidden file",
	"set default server option value",
	"cluster deploy token",
	"query table index build worker request path",
	"run command",
}

func main() {
	dsn := flag.String("dsn", os.Getenv("DELPHI_TEST_DSN"), "PostgreSQL DSN of a throwaway database")
	name := flag.String("collection", "bench.filters", "collection to seed and search")
	records := flag.Int("records", 263000, "records to seed")
	doSeed := flag.Bool("seed", false, "seed the collection")
	plain := flag.Bool("unfiltered-index", false, "search without the filtered index")
	vector := flag.Bool("vector", false, "measure vector search instead of text search")
	perCase := flag.Duration("per-case", 3*time.Second, "time budget per filter")
	flag.Parse()
	if err := run(context.Background(), *dsn, *name, *records, *doSeed, *plain, *vector, *perCase); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, dsn, name string, records int, doSeed, plain, vector bool, perCase time.Duration) error {
	store, err := db.Open(ctx, dsn, 8)
	if err != nil {
		return err
	}
	defer store.Close()
	if doSeed {
		if err := seed(ctx, store, name, records); err != nil {
			return err
		}
	}
	started := time.Now()
	if err := ingest.NewService(store).IndexFilters(ctx, slog.New(slog.NewTextHandler(os.Stdout, nil))); err != nil {
		return err
	}
	fmt.Printf("filter indexer pass: %v\n", time.Since(started).Round(time.Millisecond))

	col, err := store.GetCollection(ctx, name)
	if err != nil {
		return err
	}
	if !col.FilterIndexReady || !col.VectorFilterReady {
		return errors.New("the filtered indexes are not ready")
	}
	col.FilterIndexReady, col.VectorFilterReady = !plain, !plain

	eng := search.NewEngine(store, nil)
	find := func(run int, where *filter.Node) (int, error) {
		resp, err := eng.Search(ctx, col, search.Request{Query: &queries[run%len(queries)], Mode: "lexical", Where: where, Limit: 10})
		if err != nil {
			return 0, err
		}
		return len(resp.Hits), nil
	}
	if vector {
		vecs := queryVectors()
		find = func(run int, where *filter.Node) (int, error) {
			vec := vecs[run%len(vecs)]
			found, err := nearest.Find(ctx, store, col, vec, ingest.BinaryQuantize(vec), 160, nearest.Filter{Where: where})
			return len(found), err
		}
	}
	fmt.Printf("%-34s %9s %9s %9s %6s %6s\n", "filter", "p50", "p95", "max", "runs", "hits")
	for _, c := range cases(records) {
		if err := measure(col, c, perCase, find); err != nil {
			return fmt.Errorf("%s: %w", c.label, err)
		}
	}
	return nil
}

// queryVectors returns as many random vectors as there are text queries. The seeded ones are random too, which is the
// hardest case for a search: every distance is about the same.
func queryVectors() [][]float32 {
	rng := rand.New(rand.NewPCG(11, 13))
	out := make([][]float32, len(queries))
	for i := range out {
		out[i] = make([]float32, 1024)
		for j := range out[i] {
			out[i][j] = float32(rng.NormFloat64()) / 32
		}
	}
	return out
}

type benchCase struct{ label, expr string }

func cases(records int) []benchCase {
	out := []benchCase{{"none", ""}}
	for _, p := range probes(records) {
		out = append(out, benchCase{fmt.Sprintf("source of %d records", p.Records), fmt.Sprintf("source_key = %q", p.Key)})
	}
	small := probes(records)[7].Key
	return append(out,
		benchCase{"every record (immutable = true)", "immutable = true"},
		benchCase{"a third (has_code = true)", "has_code = true"},
		benchCase{"a quarter (doc_kind = guide)", "doc_kind = guide"},
		benchCase{"small source AND doc_kind", fmt.Sprintf("source_key = %q AND doc_kind = guide", small)},
		benchCase{"small source, NOT doc_kind", fmt.Sprintf("source_key = %q AND NOT doc_kind = guide", small)},
		benchCase{"a range no index covers", "start_line > 3900"},
		benchCase{"large source AND a rare range", fmt.Sprintf("source_key = %q AND start_line > 3990", probes(records)[0].Key)},
		benchCase{"source that does not exist", `source_key = "missing"`},
	)
}

func measure(col *db.Collection, c benchCase, budget time.Duration, find func(run int, where *filter.Node) (int, error)) error {
	var where *filter.Node
	if c.expr != "" {
		n, err := filter.ParseExpression(c.expr, col.FieldSchema)
		if err != nil {
			return err
		}
		where = n
	}
	var took []time.Duration
	hits := 0
	for deadline := time.Now().Add(budget); len(took) < len(queries) || (time.Now().Before(deadline) && len(took) < 40*len(queries)); {
		for range queries {
			t := time.Now()
			n, err := find(len(took), where)
			if err != nil {
				return err
			}
			took = append(took, time.Since(t))
			hits = max(hits, n)
		}
	}
	slices.Sort(took)
	at := func(q float64) time.Duration { return took[int(q*float64(len(took)-1))].Round(100 * time.Microsecond) }
	fmt.Printf("%-34s %9v %9v %9v %6d %6d\n", c.label, at(.5), at(.95), at(1), len(took), hits)
	return nil
}
