package e2e_test

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/worker"
)

// recordingEmbedder keeps every text the model was asked for.
type recordingEmbedder struct {
	deterministicEmbedder
	texts []string
}

func (r *recordingEmbedder) Embed(ctx context.Context, model string, inputs []string) ([][]float32, error) {
	r.texts = append(r.texts, inputs...)
	return r.deterministicEmbedder.Embed(ctx, model, inputs)
}

type reuseFixture struct {
	*vectorFixture
	model *recordingEmbedder
}

func newReuseFixture(t *testing.T, name string) *reuseFixture {
	t.Helper()
	f := &reuseFixture{vectorFixture: newVectorFixture(t, name), model: &recordingEmbedder{}}
	f.worker = worker.New(f.store, worker.NewScheduler(f.model), 0, nil)
	return f
}

func (f *reuseFixture) putTitled(id, title, text string) {
	f.t.Helper()
	col := f.col()
	if _, err := f.ingest.UpsertRecord(f.ctx, col, ingest.UpsertInput{
		ExternalID: id, SourceEpoch: col.SourceEpoch, Version: 1, Title: &title, Text: &text,
		ContentHash: title + text, MetaHash: id, Chunks: []ingest.ExplicitChunkInput{{Text: text}},
	}); err != nil {
		f.t.Fatal(err)
	}
}

// embedded runs the worker and returns, sorted, what the model was asked for.
func (f *reuseFixture) embedded() []string {
	f.t.Helper()
	f.model.texts = nil
	f.embed()
	slices.Sort(f.model.texts)
	return f.model.texts
}

func (f *reuseFixture) expect(what string, got []string, want ...string) {
	f.t.Helper()
	if !slices.Equal(got, want) {
		f.t.Fatalf("%s: the model was asked for %q, want %q", what, got, want)
	}
}

// checkEveryVectorIsItsOwn compares each stored embedding with what the model gives for that passage.
func (f *reuseFixture) checkEveryVectorIsItsOwn(passages int) {
	f.t.Helper()
	col := f.col()
	rows, err := f.store.Pool.Query(f.ctx, fmt.Sprintf(`
		SELECT coalesce(r.title, ''), p.chunk_text, v.embedding::text, b.bits::text, v.chunk_input_hash = p.chunk_input_hash
		FROM %s p JOIN %s r ON r.id = p.record_id
		LEFT JOIN %s v ON v.passage_id = p.id LEFT JOIN %s b ON b.passage_id = p.id`,
		col.PassagesTable(), col.RecordsTable(), col.VectorsTable(), col.BitsTable()))
	if err != nil {
		f.t.Fatal(err)
	}
	type stored struct{ title, text, vec, bits string }
	var all []stored
	for rows.Next() {
		var s stored
		var vec, bits *string
		var hashed *bool
		if err := rows.Scan(&s.title, &s.text, &vec, &bits, &hashed); err != nil {
			f.t.Fatal(err)
		}
		if vec == nil || bits == nil || !*hashed {
			f.t.Fatalf("%q has no embedding of its own", s.text)
		}
		s.vec, s.bits = *vec, *bits
		all = append(all, s)
	}
	if err := rows.Err(); err != nil || len(all) != passages {
		f.t.Fatalf("%d passages, want %d, err %v", len(all), passages, err)
	}
	for _, s := range all {
		vecs, err := (&deterministicEmbedder{}).Embed(f.ctx, "", []string{ingest.FormatEmbedInput(s.title, s.text)})
		if err != nil {
			f.t.Fatal(err)
		}
		var same bool
		if err := f.store.Pool.QueryRow(f.ctx, `SELECT $1::halfvec = $2::real[]::halfvec`, s.vec, vecs[0]).Scan(&same); err != nil {
			f.t.Fatal(err)
		}
		if !same || s.bits != ingest.BinaryQuantize(vecs[0]) {
			f.t.Errorf("%q in %q has the embedding of another text", s.text, s.title)
		}
	}
}

func TestIdenticalTextIsEmbeddedOnce(t *testing.T) {
	f := newReuseFixture(t, "e2e.reuse")
	f.putTitled("v1/a", "Setup", "install it")
	f.putTitled("v1/b", "Setup", "configure it")
	f.expect("first version", f.embedded(), "Title: Setup\n\nconfigure it", "Title: Setup\n\ninstall it")

	// The next version repeats one chunk, changes one, and has a chunk twice.
	f.putTitled("v2/a", "Setup", "install it")
	f.putTitled("v2/b", "Setup", "configure it well")
	f.putTitled("v2/c", "Notes", "new text")
	f.putTitled("v2/d", "Notes", "new text")
	f.expect("second version", f.embedded(), "Title: Notes\n\nnew text", "Title: Setup\n\nconfigure it well")

	// The title is part of what the model reads.
	f.putTitled("v3/a", "Upgrade", "install it")
	f.expect("same text under another title", f.embedded(), "Title: Upgrade\n\ninstall it")
	f.checkEveryVectorIsItsOwn(7)

	// Embeddings outlive the version they were made for as long as another one uses them.
	if _, err := f.ingest.DeleteRecord(f.ctx, f.col(), "v1/a", nil, nil); err != nil {
		t.Fatal(err)
	}
	f.putTitled("v4/a", "Setup", "install it")
	f.expect("after the first version is gone", f.embedded())
	f.checkEveryVectorIsItsOwn(7)
}

func TestEmbeddingsAreNotSharedBetweenModels(t *testing.T) {
	f := newReuseFixture(t, "e2e.reuse_models")
	f.putTitled("a", "Setup", "install it")
	f.expect("first model", f.embedded(), "Title: Setup\n\ninstall it")
	if _, err := f.store.CreateGeneration(f.ctx, f.col(), "next", "next", "v1"); err != nil {
		t.Fatal(err)
	}
	f.expect("second model", f.embedded(), "Title: Setup\n\ninstall it")
}

// Collections from an earlier release have no index at first. They must work as before until the indexer built it.
func TestEmbeddingReuseUpgrade(t *testing.T) {
	f := newReuseFixture(t, "e2e.reuse_upgrade")
	idx := db.EmbeddingHashIndex(f.col().ActiveGeneration).Name
	f.exec("DROP INDEX " + idx)
	f.putTitled("v1", "Setup", "install it")
	f.embedded()
	f.putTitled("v2", "Setup", "install it")
	f.expect("without the index", f.embedded(), "Title: Setup\n\ninstall it")

	f.index()
	f.putTitled("v3", "Setup", "install it")
	f.expect("with the index", f.embedded())

	// A build that was interrupted leaves an invalid index, which must be replaced and not trusted.
	f.exec("UPDATE pg_index SET indisvalid = false WHERE indexrelid = $1::regclass", idx)
	f.putTitled("v4", "Setup", "install it")
	f.expect("with an invalid index", f.embedded(), "Title: Setup\n\ninstall it")
	f.index()
	f.putTitled("v5", "Setup", "install it")
	f.expect("with the index rebuilt", f.embedded())
	f.checkEveryVectorIsItsOwn(5)
}
