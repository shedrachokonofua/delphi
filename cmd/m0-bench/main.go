package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	pgvector "github.com/pgvector/pgvector-go"
	pgxvec "github.com/pgvector/pgvector-go/pgx"
)

const (
	dims        = 1024
	numClusters = 64
)

type vecBundle struct {
	fp16 pgvector.HalfVector
	bits string
}

// makeClusteredVectors builds realistic clustered unit-norm 1024d vectors so cosine & binary Hamming
// reflect real embedding geometry (not degenerate uniform white noise).
func makeCentroids(rng *rand.Rand) [][]float32 {
	cs := make([][]float32, numClusters)
	for c := range numClusters {
		v := make([]float32, dims)
		var norm float64
		for d := range dims {
			x := float32(rng.NormFloat64())
			v[d] = x
			norm += float64(x * x)
		}
		inv := float32(1.0 / math.Sqrt(norm))
		for d := range dims {
			v[d] *= inv
		}
		cs[c] = v
	}
	return cs
}

func sampleVec(rng *rand.Rand, centroids [][]float32, cluster int, noise float32) vecBundle {
	c := centroids[cluster]
	v := make([]float32, dims)
	var norm float64
	for d := range dims {
		x := c[d] + noise*float32(rng.NormFloat64())
		v[d] = x
		norm += float64(x * x)
	}
	inv := float32(1.0 / math.Sqrt(norm))
	var b strings.Builder
	b.Grow(dims)
	for d := range dims {
		v[d] *= inv
		if v[d] >= 0 {
			b.WriteByte('1')
		} else {
			b.WriteByte('0')
		}
	}
	return vecBundle{
		fp16: pgvector.NewHalfVector(v),
		bits: b.String(),
	}
}

func percentile(durs []time.Duration, p float64) time.Duration {
	if len(durs) == 0 {
		return 0
	}
	cp := slices.Clone(durs)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(math.Ceil(p/100.0*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func recallAtK(got []int64, truth []int64, k int) float64 {
	if len(truth) == 0 {
		return 1.0
	}
	limit := min(k, len(truth))
	truthSet := make(map[int64]struct{}, limit)
	for i := range limit {
		truthSet[truth[i]] = struct{}{}
	}
	hit := 0
	check := min(k, len(got))
	for i := range check {
		if _, ok := truthSet[got[i]]; ok {
			hit++
		}
	}
	return float64(hit) / float64(limit)
}

func mustExec(ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) {
	if _, err := pool.Exec(ctx, sql, args...); err != nil {
		log.Fatalf("exec failed:\n%s\nerr: %v", sql, err)
	}
}

func main() {
	dsn := flag.String("dsn", "postgres://delphi:delphi@127.0.0.1:55444/delphi?sslmode=disable", "PostgreSQL DSN")
	numRows := flag.Int("rows", 259000, "Number of passages to load into primary benchmark partition")
	numQueries := flag.Int("queries", 12, "Number of test queries per selectivity bucket")
	skipLoad := flag.Bool("skip-load", false, "Skip loading data (use after container restart for cold-cache run)")
	flag.Parse()

	ctx := context.Background()
	rng := rand.New(rand.NewPCG(42, 1337))
	centroids := makeCentroids(rng)

	if !*skipLoad {
		// Bootstrap schema + extensions before registering pgvector OIDs on the main pool
		bootPool, err := pgxpool.New(ctx, *dsn)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("=== M0 Gate 3: Initializing Schema & Loading %d Passages across 10 Partitions ===\n", *numRows)
		initSQL, err := os.ReadFile("sql/0001_init.sql")
		if err != nil {
			log.Fatalf("read sql/0001_init.sql: %v", err)
		}
		mustExec(ctx, bootPool, "DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
		mustExec(ctx, bootPool, string(initSQL))
		bootPool.Close()
	}

	cfg, err := pgxpool.ParseConfig(*dsn)
	if err != nil {
		log.Fatal(err)
	}
	cfg.MaxConns = 10
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		return pgxvec.RegisterTypes(ctx, conn)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()

	if !*skipLoad {

		// Create 10 collections + leaf partitions + leaf-to-leaf FKs to test pg_textsearch memory_limit=64MB across 10+ partitions
		for c := 1; c <= 10; c++ {
			colName := fmt.Sprintf("col_%02d", c)
			mustExec(ctx, pool, `INSERT INTO collections(name, trust_domain, source_epoch) VALUES ($1, 'personal', 'e1')`, colName)
			mustExec(ctx, pool, `INSERT INTO embedding_generations(collection_id, embed_model, litellm_model, status) VALUES ($1, 'qwen3-0.6b-q8-1024d-v1', 'aether/qwen3-embedding:0.6b', 'active')`, c)
			mustExec(ctx, pool, `UPDATE collections SET active_generation = $1 WHERE id = $1`, c)

			mustExec(ctx, pool, fmt.Sprintf(`CREATE TABLE records_c%d PARTITION OF records FOR VALUES IN (%d)`, c, c))
			mustExec(ctx, pool, fmt.Sprintf(`CREATE TABLE passage_sets_c%d PARTITION OF passage_sets FOR VALUES IN (%d)`, c, c))
			mustExec(ctx, pool, fmt.Sprintf(`CREATE TABLE passages_c%d PARTITION OF passages FOR VALUES IN (%d)`, c, c))
			mustExec(ctx, pool, fmt.Sprintf(`CREATE TABLE passage_bits_g%d PARTITION OF passage_bits FOR VALUES IN (%d)`, c, c))
			mustExec(ctx, pool, fmt.Sprintf(`CREATE TABLE passage_vectors_g%d PARTITION OF passage_vectors FOR VALUES IN (%d)`, c, c))

			// Leaf-to-leaf FKs (Astra + Fable fix!)
			mustExec(ctx, pool, fmt.Sprintf(`ALTER TABLE passage_sets_c%d ADD CONSTRAINT fk_ps_rec_c%d FOREIGN KEY (collection_id, record_id) REFERENCES records_c%d(collection_id, id) ON DELETE CASCADE`, c, c, c))
			mustExec(ctx, pool, fmt.Sprintf(`ALTER TABLE passages_c%d ADD CONSTRAINT fk_p_ps_c%d FOREIGN KEY (collection_id, set_id) REFERENCES passage_sets_c%d(collection_id, id) ON DELETE CASCADE`, c, c, c))
			mustExec(ctx, pool, fmt.Sprintf(`CREATE INDEX passages_c%d_bm25_idx ON passages_c%d USING bm25(chunk_text) WITH (text_config='english')`, c, c))
			mustExec(ctx, pool, fmt.Sprintf(`CREATE INDEX records_c%d_bm25_idx ON records_c%d USING bm25(body) WITH (text_config='english')`, c, c))
		}

		// Control table: co-located bits + halfvec(1024) STORAGE PLAIN (to prove why splitting matters!)
		mustExec(ctx, pool, `
			CREATE TABLE bench_coloc (
				generation_id BIGINT NOT NULL,
				passage_id    BIGINT NOT NULL,
				record_id     BIGINT NOT NULL,
				bits          bit(1024) NOT NULL,
				embedding     halfvec(1024) STORAGE PLAIN NOT NULL,
				group_key     TEXT,
				occurred_at   TIMESTAMPTZ,
				slot_k1       TEXT,
				slot_k2       TEXT,
				slot_b1       BOOLEAN,
				tags          TEXT[] NOT NULL DEFAULT '{}',
				PRIMARY KEY (generation_id, passage_id)
			)`)

		// Seed 9 background collections with 1,000 passages each so 20 BM25 indexes are genuinely populated
		vocab := []string{"postgres", "meilisearch", "ceph", "latency", "pgvector", "bm25", "dentist", "appointment", "invoice", "kubernetes", "talos", "keycloak", "oidc", "reranker", "embedding", "graph", "nats", "barman", "backup", "clickhouse", "grafana", "orion", "mnemo", "pharos"}
		tStart := time.Now()
		for c := 2; c <= 10; c++ {
			recRows := make([][]any, 1000)
			setRows := make([][]any, 1000)
			pasRows := make([][]any, 1000)
			for i := 1; i <= 1000; i++ {
				id := int64(i)
				txt := fmt.Sprintf("Collection %d doc %d about %s %s %s %s %s", c, i,
					vocab[(i+c)%len(vocab)], vocab[(i*3+c)%len(vocab)], vocab[(i*7)%len(vocab)], vocab[(i*11)%len(vocab)], vocab[(i*13)%len(vocab)])
				recRows[i-1] = []any{c, id, fmt.Sprintf("ext_%d", i), int64(1), int64(1), id, "h", "m", false, false, id, []string{}, fmt.Sprintf("Title %d", i), txt}
				setRows[i-1] = []any{c, id, id, int64(1), int64(1), "v1", 1}
				pasRows[i-1] = []any{c, id, id, id, 0, "c0", "ch", 20, txt}
			}
			_, err := pool.CopyFrom(ctx, pgx.Identifier{fmt.Sprintf("records_c%d", c)}, []string{"collection_id", "id", "external_id", "epoch_seq", "version", "write_seq", "content_hash", "meta_hash", "deleted", "skip_embedding", "current_set_id", "tags", "title", "body"}, pgx.CopyFromRows(recRows))
			if err != nil {
				log.Fatalf("seed records_c%d: %v", c, err)
			}
			_, err = pool.CopyFrom(ctx, pgx.Identifier{fmt.Sprintf("passage_sets_c%d", c)}, []string{"collection_id", "id", "record_id", "epoch_seq", "record_version", "chunker_version", "chunk_count"}, pgx.CopyFromRows(setRows))
			if err != nil {
				log.Fatalf("seed passage_sets_c%d: %v", c, err)
			}
			_, err = pool.CopyFrom(ctx, pgx.Identifier{fmt.Sprintf("passages_c%d", c)}, []string{"collection_id", "id", "set_id", "record_id", "chunk_index", "chunk_id", "chunk_input_hash", "token_count", "chunk_text"}, pgx.CopyFromRows(pasRows))
			if err != nil {
				log.Fatalf("seed passages_c%d: %v", c, err)
			}
		}
		fmt.Printf("Seeded 9 background partitions (9k rows, 18 BM25 indexes) in %v\n", time.Since(tStart).Round(time.Millisecond))

		// Bulk COPY primary partition (c=1, g=1) with *numRows passages + co-located control
		// Selectivity buckets encoded in slot_k1 / slot_b1 / slot_k2 / records.slot_k3:
		//   sel_0001 (~0.01% = 1 in 10000), sel_001 (~0.1% = 1 in 1000), sel_01 (1% = 1 in 100),
		//   sel_05 (5% = 1 in 20), sel_25 (25% = 1 in 4)
		fmt.Printf("Bulk-loading %d rows into split (passage_bits_g1 + passage_vectors_g1) and control (bench_coloc)...\n", *numRows)
		tLoad := time.Now()
		batchSize := 10000
		baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

		for offset := 0; offset < *numRows; offset += batchSize {
			n := min(batchSize, *numRows-offset)
			recRows := make([][]any, n)
			setRows := make([][]any, n)
			pasRows := make([][]any, n)
			bitRows := make([][]any, n)
			vecRows := make([][]any, n)
			colRows := make([][]any, n)

			for j := range n {
				id := int64(offset + j + 1)
				cluster := int(id % numClusters)
				vb := sampleVec(rng, centroids, cluster, 0.35)

				selBucket := "rest"
				if id%10000 == 0 {
					selBucket = "s0001"
				} else if id%1000 == 0 {
					selBucket = "s001"
				} else if id%100 == 0 {
					selBucket = "s01"
				} else if id%20 == 0 {
					selBucket = "s05"
				} else if id%4 == 0 {
					selBucket = "s25"
				}
				// Cumulative flags in slot_k2 for clean exact percentages:
				// Wait: use tags for exact cumulative buckets AND slot_k1 for exact mutually exclusive buckets!
				// Even simpler: slot_b1 = (id%4 == 0) [25%], tags contains exact bucket labels!
				tags := []string{}
				if id%4 == 0 {
					tags = append(tags, "sel_25")
				}
				if id%20 == 0 {
					tags = append(tags, "sel_05")
				}
				if id%100 == 0 {
					tags = append(tags, "sel_01")
				}
				if id%1000 == 0 {
					tags = append(tags, "sel_001")
				}
				if id%10000 == 0 {
					tags = append(tags, "sel_0001")
				}

				k1 := fmt.Sprintf("kind_%02d", id%20)   // 5% each
				k2 := fmt.Sprintf("sender_%03d", id%100) // 1% each
				k3 := fmt.Sprintf("ext_%02d", id%20)     // non-co-located on records!
				b1 := (id % 4) == 0                      // 25%
				grp := fmt.Sprintf("conv_%05d", id/5)
				occ := baseTime.Add(time.Duration(id) * time.Minute)
				txt := fmt.Sprintf("Message %d %s %s %s %s %s %s bucket=%s", id,
					vocab[id%int64(len(vocab))], vocab[(id*3)%int64(len(vocab))], vocab[(id*7)%int64(len(vocab))],
					vocab[(id*11)%int64(len(vocab))], vocab[(id*17)%int64(len(vocab))], k1, selBucket)

				recRows[j] = []any{1, id, fmt.Sprintf("msg_%07d", id), int64(1), int64(1), id, "ch", "mh", false, false, id, grp, occ, k1, k2, k3, b1, tags, fmt.Sprintf("Subject %d %s", id, vocab[id%int64(len(vocab))]), txt}
				setRows[j] = []any{1, id, id, int64(1), int64(1), "v1", 1}
				pasRows[j] = []any{1, id, id, id, 0, "c0", "cih", 32, txt}
				bitRows[j] = []any{int64(1), id, id, vb.bits, grp, occ, k1, k2, b1, tags}
				vecRows[j] = []any{int64(1), id, "cih", vb.fp16}
				colRows[j] = []any{int64(1), id, id, vb.bits, vb.fp16, grp, occ, k1, k2, b1, tags}
			}

			copyBatch := func(table string, cols []string, rows [][]any) {
				if _, err := pool.CopyFrom(ctx, pgx.Identifier{table}, cols, pgx.CopyFromRows(rows)); err != nil {
					log.Fatalf("copy %s: %v", table, err)
				}
			}
			copyBatch("records_c1", []string{"collection_id", "id", "external_id", "epoch_seq", "version", "write_seq", "content_hash", "meta_hash", "deleted", "skip_embedding", "current_set_id", "group_key", "occurred_at", "slot_k1", "slot_k2", "slot_k3", "slot_b1", "tags", "title", "body"}, recRows)
			copyBatch("passage_sets_c1", []string{"collection_id", "id", "record_id", "epoch_seq", "record_version", "chunker_version", "chunk_count"}, setRows)
			copyBatch("passages_c1", []string{"collection_id", "id", "set_id", "record_id", "chunk_index", "chunk_id", "chunk_input_hash", "token_count", "chunk_text"}, pasRows)
			copyBatch("passage_bits_g1", []string{"generation_id", "passage_id", "record_id", "bits", "group_key", "occurred_at", "slot_k1", "slot_k2", "slot_b1", "tags"}, bitRows)
			copyBatch("passage_vectors_g1", []string{"generation_id", "passage_id", "chunk_input_hash", "embedding"}, vecRows)
			copyBatch("bench_coloc", []string{"generation_id", "passage_id", "record_id", "bits", "embedding", "group_key", "occurred_at", "slot_k1", "slot_k2", "slot_b1", "tags"}, colRows)
		}
		fmt.Printf("Bulk-loaded %d rows in %v\n", *numRows, time.Since(tLoad).Round(time.Millisecond))

		fmt.Println("Building indexes (B-tree, GIN, and Binary HNSW on passage_bits_g1)...")
		tIdx := time.Now()
		mustExec(ctx, pool, `CREATE INDEX passage_bits_g1_k1_idx ON passage_bits_g1 (slot_k1)`)
		mustExec(ctx, pool, `CREATE INDEX passage_bits_g1_k2_idx ON passage_bits_g1 (slot_k2)`)
		mustExec(ctx, pool, `CREATE INDEX passage_bits_g1_b1_idx ON passage_bits_g1 (slot_b1)`)
		mustExec(ctx, pool, `CREATE INDEX passage_bits_g1_tags_idx ON passage_bits_g1 USING gin (tags)`)
		mustExec(ctx, pool, `CREATE INDEX records_c1_k3_idx ON records_c1 (slot_k3)`)
		mustExec(ctx, pool, `CREATE INDEX records_c1_k1_idx ON records_c1 (slot_k1)`)
		mustExec(ctx, pool, `CREATE INDEX records_c1_occ_idx ON records_c1 (occurred_at DESC)`)
		mustExec(ctx, pool, `CREATE INDEX bench_coloc_tags_idx ON bench_coloc USING gin (tags)`)
		tHNSW := time.Now()
		mustExec(ctx, pool, `CREATE INDEX passage_bits_g1_bhnsw_idx ON passage_bits_g1 USING hnsw (bits bit_hamming_ops) WITH (m = 16, ef_construction = 64)`)
		fmt.Printf("Binary HNSW built in %v (all indexes in %v)\n", time.Since(tHNSW).Round(time.Millisecond), time.Since(tIdx).Round(time.Millisecond))
		mustExec(ctx, pool, `VACUUM ANALYZE`)
	}

	// 1. Report exact storage sizes & TOAST verification!
	fmt.Println("\n=== 1. Storage Sizes & TOAST Check ===")
	rows, err := pool.Query(ctx, `
		SELECT relname,
		       pg_size_pretty(pg_relation_size(oid)) AS heap,
		       pg_size_pretty(pg_indexes_size(oid)) AS indexes,
		       pg_size_pretty(pg_total_relation_size(oid) - pg_relation_size(oid) - pg_indexes_size(oid)) AS toast,
		       pg_size_pretty(pg_total_relation_size(oid)) AS total
		FROM pg_class
		WHERE relname IN ('passage_bits_g1','passage_vectors_g1','bench_coloc','passages_c1','records_c1','passage_bits_g1_bhnsw_idx','passages_c1_bm25_idx')
		ORDER BY pg_total_relation_size(oid) DESC`)
	if err != nil {
		log.Fatal(err)
	}
	for rows.Next() {
		var name, heap, idxs, toast, total string
		_ = rows.Scan(&name, &heap, &idxs, &toast, &total)
		fmt.Printf("  %-26s heap=%-9s idx=%-9s toast=%-9s total=%s\n", name, heap, idxs, toast, total)
	}
	rows.Close()

	// Prepare query vectors
	qVecs := make([]vecBundle, *numQueries)
	for i := range *numQueries {
		qVecs[i] = sampleVec(rng, centroids, i%numClusters, 0.25)
	}

	// 2. Binary Candidate Depth Recall Curve (unfiltered, exact Hamming -> FP16 rescore vs exact FP16)
	fmt.Println("\n=== 2. Binary Candidate Depth Recall Curve (Exact Hamming -> FP16 vs Exact FP16 Ground Truth) ===")
	truthUnfiltered := make([][]int64, *numQueries)
	for qi, q := range qVecs {
		r, err := pool.Query(ctx, `SELECT passage_id FROM passage_vectors_g1 ORDER BY embedding <=> $1 LIMIT 120`, q.fp16)
		if err != nil {
			log.Fatal(err)
		}
		for r.Next() {
			var id int64
			_ = r.Scan(&id)
			truthUnfiltered[qi] = append(truthUnfiltered[qi], id)
		}
		r.Close()
	}
	for _, depth := range []int{120, 240, 480, 960, 1920} {
		var r10Sum, r120Sum float64
		durs := make([]time.Duration, 0, *numQueries)
		for qi, q := range qVecs {
			t0 := time.Now()
			// Force sequential scan (no HNSW) to measure pure Arm 2: split exact Hamming -> PK FP16 rescore
			tx, err := pool.Begin(ctx)
			if err != nil {
				log.Fatal(err)
			}
			_, _ = tx.Exec(ctx, `SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off;`)
			r, err := tx.Query(ctx, `
				WITH cand AS MATERIALIZED (
					SELECT passage_id
					FROM passage_bits_g1
					ORDER BY bits <~> $1::bit(1024)
					LIMIT $3
				)
				SELECT v.passage_id
				FROM cand c
				JOIN passage_vectors_g1 v ON v.generation_id = 1 AND v.passage_id = c.passage_id
				ORDER BY v.embedding <=> $2
				LIMIT 120`, q.bits, q.fp16, depth)
			if err != nil {
				log.Fatal(err)
			}
			var got []int64
			for r.Next() {
				var id int64
				_ = r.Scan(&id)
				got = append(got, id)
			}
			r.Close()
			_ = tx.Commit(ctx)
			durs = append(durs, time.Since(t0))
			r10Sum += recallAtK(got, truthUnfiltered[qi], 10)
			r120Sum += recallAtK(got, truthUnfiltered[qi], 120)
		}
		fmt.Printf("  depth=%-4d | Recall@10=%.2f%% Recall@120=%.2f%% | p50=%5.1fms p95=%5.1fms\n",
			depth, 100*r10Sum/float64(*numQueries), 100*r120Sum/float64(*numQueries),
			float64(percentile(durs, 50).Microseconds())/1000.0, float64(percentile(durs, 95).Microseconds())/1000.0)
	}

	// 3. 3-Way Showdown Across Selectivity Buckets (depth=480)
	fmt.Println("\n=== 3. 3-Way Vector Showdown Across Selectivity (depth=480, pinned HNSW iterative_scan) ===")
	type selCase struct {
		name      string
		whereBits string
		whereRec  string // if non-empty, requires join to records_c1 (non-co-located slot_k3)
	}
	cases := []selCase{
		{"100% (unfiltered)", "TRUE", ""},
		{"25% (slot_b1)", "slot_b1 = true", ""},
		{"5% (slot_k1)", "slot_k1 = 'kind_00'", ""},
		{"1% (slot_k2)", "slot_k2 = 'sender_000'", ""},
		{"0.1% (tags sel_001)", "tags @> ARRAY['sel_001']", ""},
		{"0.01% (tags sel_0001)", "tags @> ARRAY['sel_0001']", ""},
		{"5% non-coloc (rec.slot_k3)", "TRUE", "r.slot_k3 = 'ext_00'"},
		{"0% (zero-result)", "slot_k1 = 'nonexistent'", ""},
	}

	for _, sc := range cases {
		// Exact FP16 ground truth for this filter
		truths := make([][]int64, *numQueries)
		for qi, q := range qVecs {
			var sql string
			if sc.whereRec == "" {
				sql = fmt.Sprintf(`
					SELECT v.passage_id
					FROM passage_bits_g1 b
					JOIN passage_vectors_g1 v ON v.generation_id = 1 AND v.passage_id = b.passage_id
					WHERE %s
					ORDER BY v.embedding <=> $1
					LIMIT 120`, sc.whereBits)
			} else {
				sql = fmt.Sprintf(`
					SELECT v.passage_id
					FROM records_c1 r
					JOIN passage_bits_g1 b ON b.record_id = r.id
					JOIN passage_vectors_g1 v ON v.generation_id = 1 AND v.passage_id = b.passage_id
					WHERE %s
					ORDER BY v.embedding <=> $1
					LIMIT 120`, sc.whereRec)
			}
			r, err := pool.Query(ctx, sql, q.fp16)
			if err != nil {
				log.Fatalf("truth %s: %v", sc.name, err)
			}
			for r.Next() {
				var id int64
				_ = r.Scan(&id)
				truths[qi] = append(truths[qi], id)
			}
			r.Close()
		}

		// Arm 1: Control co-located heap (skip non-coloc)
		var arm1Durs []time.Duration
		if sc.whereRec == "" {
			for _, q := range qVecs {
				t0 := time.Now()
				tx, _ := pool.Begin(ctx)
				_, _ = tx.Exec(ctx, `SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off;`)
				r, err := tx.Query(ctx, fmt.Sprintf(`
					WITH cand AS MATERIALIZED (
						SELECT passage_id, embedding FROM bench_coloc WHERE %s ORDER BY bits <~> $1::bit(1024) LIMIT 480
					)
					SELECT passage_id FROM cand ORDER BY embedding <=> $2 LIMIT 120`, sc.whereBits), q.bits, q.fp16)
				if err != nil {
					log.Fatal(err)
				}
				for r.Next() {
				}
				r.Close()
				_ = tx.Commit(ctx)
				arm1Durs = append(arm1Durs, time.Since(t0))
			}
		}

		// Arm 2: Physically split exact Hamming (NO HNSW — uses B-tree/GIN if selective, else seq scan on 60MB bits table) -> PK FP16 rescore
		var arm2Durs []time.Duration
		var arm2R10, arm2R120 float64
		for qi, q := range qVecs {
			t0 := time.Now()
			tx, _ := pool.Begin(ctx)
			// Disable ONLY HNSW by ordering inside expression or dropping HNSW usage; actually test with HNSW hidden via + 0!
			var sql string
			if sc.whereRec == "" {
				sql = fmt.Sprintf(`
					WITH cand AS MATERIALIZED (
						SELECT passage_id FROM passage_bits_g1 WHERE %s ORDER BY (bits <~> $1::bit(1024)) + 0 LIMIT 480
					)
					SELECT v.passage_id FROM cand c JOIN passage_vectors_g1 v ON v.generation_id = 1 AND v.passage_id = c.passage_id
					ORDER BY v.embedding <=> $2 LIMIT 120`, sc.whereBits)
			} else {
				sql = fmt.Sprintf(`
					WITH cand AS MATERIALIZED (
						SELECT b.passage_id FROM records_c1 r JOIN passage_bits_g1 b ON b.record_id = r.id
						WHERE %s ORDER BY (b.bits <~> $1::bit(1024)) + 0 LIMIT 480
					)
					SELECT v.passage_id FROM cand c JOIN passage_vectors_g1 v ON v.generation_id = 1 AND v.passage_id = c.passage_id
					ORDER BY v.embedding <=> $2 LIMIT 120`, sc.whereRec)
			}
			r, err := tx.Query(ctx, sql, q.bits, q.fp16)
			if err != nil {
				log.Fatalf("arm2 %s: %v", sc.name, err)
			}
			var got []int64
			for r.Next() {
				var id int64
				_ = r.Scan(&id)
				got = append(got, id)
			}
			r.Close()
			_ = tx.Commit(ctx)
			arm2Durs = append(arm2Durs, time.Since(t0))
			arm2R10 += recallAtK(got, truths[qi], 10)
			arm2R120 += recallAtK(got, truths[qi], 120)
		}

		// Arm 3: Split + Pinned Binary HNSW (ef_search=480, iterative_scan=relaxed_order, max_scan_tuples=20000)
		var arm3Durs []time.Duration
		var arm3R10, arm3R120 float64
		var arm3Underfilled int
		if sc.whereRec == "" {
			for qi, q := range qVecs {
				t0 := time.Now()
				tx, _ := pool.Begin(ctx)
				_, _ = tx.Exec(ctx, `SET LOCAL hnsw.ef_search = 480; SET LOCAL hnsw.iterative_scan = relaxed_order; SET LOCAL hnsw.max_scan_tuples = 20000;`)
				r, err := tx.Query(ctx, fmt.Sprintf(`
					WITH cand AS MATERIALIZED (
						SELECT passage_id FROM passage_bits_g1 WHERE %s ORDER BY bits <~> $1::bit(1024) LIMIT 480
					)
					SELECT v.passage_id FROM cand c JOIN passage_vectors_g1 v ON v.generation_id = 1 AND v.passage_id = c.passage_id
					ORDER BY v.embedding <=> $2 LIMIT 120`, sc.whereBits), q.bits, q.fp16)
				if err != nil {
					log.Fatalf("arm3 %s: %v", sc.name, err)
				}
				var got []int64
				for r.Next() {
					var id int64
					_ = r.Scan(&id)
					got = append(got, id)
				}
				r.Close()
				_ = tx.Commit(ctx)
				arm3Durs = append(arm3Durs, time.Since(t0))
				if len(got) < len(truths[qi]) {
					arm3Underfilled++
				}
				arm3R10 += recallAtK(got, truths[qi], 10)
				arm3R120 += recallAtK(got, truths[qi], 120)
			}
		}

		arm1Str := "n/a"
		if len(arm1Durs) > 0 {
			arm1Str = fmt.Sprintf("%5.1fms", float64(percentile(arm1Durs, 95).Microseconds())/1000.0)
		}
		arm3Str := "n/a"
		if len(arm3Durs) > 0 {
			arm3Str = fmt.Sprintf("p95=%5.1fms R@10=%5.1f%% R@120=%5.1f%% underfill=%d/%d",
				float64(percentile(arm3Durs, 95).Microseconds())/1000.0,
				100*arm3R10/float64(*numQueries), 100*arm3R120/float64(*numQueries), arm3Underfilled, *numQueries)
		}
		fmt.Printf("  %-26s | Arm1(coloc) p95=%s | Arm2(split-exact) p95=%5.1fms R@10=%5.1f%% R@120=%5.1f%% | Arm3(HNSW) %s\n",
			sc.name, arm1Str,
			float64(percentile(arm2Durs, 95).Microseconds())/1000.0,
			100*arm2R10/float64(*numQueries), 100*arm2R120/float64(*numQueries),
			arm3Str)
	}

	// 4. Concurrency test: 4 parallel unfiltered queries on Arm 2 (Split Exact) vs Arm 3 (Binary HNSW)
	fmt.Println("\n=== 4. Concurrency Test (4 Parallel Queries on 2 vCPUs, parallel_workers=0) ===")
	for _, arm := range []string{"Arm2-SplitExact", "Arm3-SplitHNSW"} {
		var wg sync.WaitGroup
		durs := make([]time.Duration, 16)
		tWall := time.Now()
		sem := make(chan struct{}, 4)
		for i := range 16 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				q := qVecs[idx%len(qVecs)]
				t0 := time.Now()
				tx, _ := pool.Begin(ctx)
				var sql string
				if arm == "Arm2-SplitExact" {
					sql = `WITH cand AS MATERIALIZED (SELECT passage_id FROM passage_bits_g1 ORDER BY (bits <~> $1::bit(1024)) + 0 LIMIT 480)
					       SELECT v.passage_id FROM cand c JOIN passage_vectors_g1 v ON v.generation_id=1 AND v.passage_id=c.passage_id ORDER BY v.embedding <=> $2 LIMIT 120`
				} else {
					_, _ = tx.Exec(ctx, `SET LOCAL hnsw.ef_search = 480; SET LOCAL hnsw.iterative_scan = relaxed_order;`)
					sql = `WITH cand AS MATERIALIZED (SELECT passage_id FROM passage_bits_g1 ORDER BY bits <~> $1::bit(1024) LIMIT 480)
					       SELECT v.passage_id FROM cand c JOIN passage_vectors_g1 v ON v.generation_id=1 AND v.passage_id=c.passage_id ORDER BY v.embedding <=> $2 LIMIT 120`
				}
				r, err := tx.Query(ctx, sql, q.bits, q.fp16)
				if err != nil {
					log.Fatal(err)
				}
				for r.Next() {
				}
				r.Close()
				_ = tx.Commit(ctx)
				durs[idx] = time.Since(t0)
			}(i)
		}
		wg.Wait()
		fmt.Printf("  %-18s | 16 queries (4 concurrent) wall=%v | p50=%5.1fms p95=%5.1fms\n",
			arm, time.Since(tWall).Round(time.Millisecond),
			float64(percentile(durs, 50).Microseconds())/1000.0, float64(percentile(durs, 95).Microseconds())/1000.0)
	}

	// 5. pg_textsearch 1.6.1 BM25 + Facets + Repeated pgx Prepared Statements (auto vs force_custom_plan)
	fmt.Println("\n=== 5. pg_textsearch 1.6.1 BM25 & Facets across 10 Populated Partitions ===")
	bm25Queries := []string{"postgres ceph latency", "meilisearch backup", "dentist appointment", "keycloak oidc", "pgvector bm25"}
	for _, pcm := range []string{"auto", "force_custom_plan"} {
		var durs []time.Duration
		// Run 10 rounds so pgx prepared statement cache hits generic plan threshold (>5 executions)
		for round := range 10 {
			for _, q := range bm25Queries {
				t0 := time.Now()
				tx, _ := pool.Begin(ctx)
				_, _ = tx.Exec(ctx, "SET LOCAL plan_cache_mode = "+pcm)
				r, err := tx.Query(ctx, `SELECT id, chunk_text <@> to_bm25query($1, 'passages_c1_bm25_idx') AS score FROM passages_c1 ORDER BY score LIMIT 20`, q)
				if err != nil {
					log.Fatalf("bm25 %s: %v", pcm, err)
				}
				for r.Next() {
				}
				r.Close()
				_ = tx.Commit(ctx)
				if round >= 2 {
					durs = append(durs, time.Since(t0))
				}
			}
		}
		fmt.Printf("  BM25 (plan_cache_mode=%-17s) | p50=%5.1fms p95=%5.1fms\n",
			pcm, float64(percentile(durs, 50).Microseconds())/1000.0, float64(percentile(durs, 95).Microseconds())/1000.0)
	}

	// Disjunctive facets on 259k rows (filter-eligible)
	tFac := time.Now()
	rFac, err := pool.Query(ctx, `SELECT slot_k1, count(*) FROM records_c1 WHERE slot_b1 = true GROUP BY slot_k1 ORDER BY count(*) DESC LIMIT 10`)
	if err != nil {
		log.Fatal(err)
	}
	facBuckets := 0
	for rFac.Next() {
		facBuckets++
	}
	rFac.Close()
	fmt.Printf("  Filter-eligible facet (slot_k1 WHERE slot_b1=true, 64.7k rows): %v (%d buckets)\n", time.Since(tFac).Round(time.Millisecond), facBuckets)

	// Leaf-to-leaf partition DETACH CONCURRENTLY + DROP TABLE test on col_10
	tDrop := time.Now()
	mustExec(ctx, pool, `ALTER TABLE passage_bits DETACH PARTITION passage_bits_g10 CONCURRENTLY`)
	mustExec(ctx, pool, `ALTER TABLE passage_vectors DETACH PARTITION passage_vectors_g10 CONCURRENTLY`)
	mustExec(ctx, pool, `DROP TABLE passage_bits_g10, passage_vectors_g10`)
	fmt.Printf("  Generation partition DETACH CONCURRENTLY + DROP TABLE (col_10): %v\n", time.Since(tDrop).Round(time.Millisecond))
}
