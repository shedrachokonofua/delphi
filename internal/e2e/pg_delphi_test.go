package e2e_test

// End-to-end test for extensions/pg_delphi: a PostgreSQL 19 source database (pg_jetstream + pg_delphi)
// publishes through NATS JetStream 2.15 into an in-process Delphi (ingest + control consumers, worker,
// HTTP API) backed by its own PostgreSQL. Run with `task pg-delphi:e2e`, which starts the containers
// and sets:
//
//	DELPHI_TEST_DSN              Delphi's database (bm25 image)
//	PG_DELPHI_SOURCE_DSN         source database; pg_delphi and pg_jetstream must be installable
//	DELPHI_TEST_NATS_URL         NATS user allowed to publish delphi.> (the Delphi service + source)
//	DELPHI_TEST_NATS_LIMITED_URL optional: NATS user that may only publish delphi.ingest.other.>
//	PG_DELPHI_NATS_CONTAINER     optional: docker container name, enables the NATS restart scenario
//
// When the source database runs the pg_jetstream test stub (jetstream.stub_outbox exists), this test
// relays the outbox to JetStream itself with the same Nats-Msg-Id and header rules as pg_jetstream.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/shedrachokonofua/delphi/internal/api"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/eval"
	"github.com/shedrachokonofua/delphi/internal/events"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/judge"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/recommend"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/worker"
)

const pgdAdminTok = "dev:https://auth.example.com/realms/main|admin-sub|admin"

type pgdHarness struct {
	t        *testing.T
	ctx      context.Context
	store    *db.Store
	src      *pgxpool.Pool
	nc       *nats.Conn
	js       jetstream.JetStream
	ts       *httptest.Server
	emb      *deterministicEmbedder
	reg      *metrics.Registry
	logger   *slog.Logger
	stub     bool
	sysid    string
	natsURL  string
	relayed  atomic.Int64
	stopSvc  context.CancelFunc
	svcDone  sync.WaitGroup
	stopRly  context.CancelFunc
	rlyDone  sync.WaitGroup
	ingestOn func()
}

// natsIdentity returns the client-certificate options for one of e2e.sh's SPIFFE identities
// (delphi, pgsource, other). NATS maps the certificate's URI to the user: there is no secret.
func natsIdentity(name string) []nats.Option {
	dir := os.Getenv("PG_DELPHI_NATS_TLS_DIR")
	if dir == "" {
		return nil
	}
	return []nats.Option{
		nats.RootCAs(filepath.Join(dir, "ca.crt")),
		nats.ClientCert(filepath.Join(dir, name+".crt"), filepath.Join(dir, name+".key")),
	}
}

func newPGDHarness(t *testing.T) *pgdHarness {
	t.Helper()
	dsn, srcDSN, natsURL := os.Getenv("DELPHI_TEST_DSN"), os.Getenv("PG_DELPHI_SOURCE_DSN"), os.Getenv("DELPHI_TEST_NATS_URL")
	if dsn == "" || srcDSN == "" || natsURL == "" {
		t.Skip("set DELPHI_TEST_DSN, PG_DELPHI_SOURCE_DSN and DELPHI_TEST_NATS_URL (task pg-delphi:e2e)")
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h := &pgdHarness{t: t, ctx: ctx, natsURL: natsURL, emb: &deterministicEmbedder{}, reg: metrics.NewRegistry(nil)}
	h.logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	if os.Getenv("PG_DELPHI_E2E_VERBOSE") != "" {
		h.logger = slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}

	// Delphi database: clean slate.
	store, err := db.Open(ctx, dsn, 12)
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	if _, err := store.Pool.Exec(ctx, `DROP SCHEMA public CASCADE; CREATE SCHEMA public;`); err != nil {
		t.Fatalf("reset delphi schema: %v", err)
	}
	store.Close()
	if h.store, err = db.Open(ctx, dsn, 12); err != nil {
		t.Fatalf("re-open delphi db: %v", err)
	}
	t.Cleanup(h.store.Close)

	// Source database: fresh pg_jetstream + pg_delphi.
	if h.src, err = pgxpool.New(ctx, srcDSN); err != nil {
		t.Fatalf("source pool: %v", err)
	}
	t.Cleanup(h.src.Close)
	h.mustExec(`DROP EXTENSION IF EXISTS pg_delphi CASCADE`)
	h.mustExec(`DROP SCHEMA IF EXISTS pilot CASCADE`)
	h.mustExec(`DROP TABLE IF EXISTS public.notes, public.vault_file, public.crashy CASCADE`)
	h.mustExec(`CREATE EXTENSION IF NOT EXISTS pg_jetstream`)
	h.mustExec(`CREATE EXTENSION pg_delphi`)
	_ = h.src.QueryRow(ctx, `SELECT to_regclass('jetstream.stub_outbox') IS NOT NULL`).Scan(&h.stub)
	_ = h.src.QueryRow(ctx, `SELECT system_identifier::text FROM pg_control_system()`).Scan(&h.sysid)
	if h.stub {
		h.mustExec(`TRUNCATE jetstream.stub_outbox`)
	}

	// NATS: purge Delphi's streams so every run starts from an empty log.
	if h.nc, err = nats.Connect(natsURL, append(natsIdentity("delphi"), nats.Name("pg-delphi-e2e"))...); err != nil {
		t.Fatalf("nats connect: %v", err)
	}
	t.Cleanup(h.nc.Close)
	if h.js, err = jetstream.New(h.nc); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{ingest.NATSIngestStream, ingest.NATSIngestDLQStream, ingest.NATSControlStream} {
		_ = h.js.DeleteStream(ctx, s)
	}

	verifier, err := auth.NewMultiIssuerVerifier(ctx, nil, map[string]bool{"https://auth.example.com/realms/main|admin-sub": true}, true)
	if err != nil {
		t.Fatal(err)
	}
	authz := &auth.Authorizer{Store: h.store, Verifier: verifier}
	sched := worker.NewScheduler(h.emb)
	ing := ingest.NewService(h.store, events.Noop())
	mj := &mockJudge{}
	eng := search.NewEngine(h.store, sched, mj, mj)
	srv := &api.Server{
		Store: h.store, Auth: authz, Ingest: ing, Search: eng, Context: contextasm.New(h.store),
		Eval: eval.NewService(h.store, eng), Recommend: recommend.NewEngine(h.store, mj, mj),
		EmbedModel: "wemm-omni-9b-q8-1024d-v1", LiteLLMMod: "aether/wemm-embedding-omni-9b", Metrics: h.reg,
	}
	hd, _ := srv.Handler()
	h.ts = httptest.NewServer(hd)
	t.Cleanup(h.ts.Close)

	h.ingestOn = func() {
		svcCtx, stop := context.WithCancel(ctx)
		h.stopSvc = stop
		w := worker.New(h.store, sched, 0, nil)
		w.Judges = map[string]judge.Judge{mj.Name(): mj}
		ic := ingest.NewNATSConsumer(h.nc, h.store, ing, 8, h.logger)
		ic.Metrics = h.reg
		cc := ingest.NewControlConsumer(h.nc, h.store, ing, h.logger)
		cc.Metrics = h.reg
		for _, run := range []func(context.Context){w.Run, ic.Run, cc.Run} {
			h.svcDone.Add(1)
			go func() { defer h.svcDone.Done(); run(svcCtx) }()
		}
	}
	h.ingestOn()
	t.Cleanup(h.stopDelphi)
	if h.stub {
		h.startRelay()
		t.Cleanup(h.stopRelay)
	}
	return h
}

func (h *pgdHarness) stopDelphi() {
	if h.stopSvc != nil {
		h.stopSvc()
		h.svcDone.Wait()
		h.stopSvc = nil
	}
}

func (h *pgdHarness) mustExec(sql string, args ...any) {
	h.t.Helper()
	if _, err := h.src.Exec(h.ctx, sql, args...); err != nil {
		h.t.Fatalf("source exec %q: %v", sql, err)
	}
}

// ---- stub relay: committed outbox rows -> JetStream, in id order, deleted only after PubAck ----------

func (h *pgdHarness) startRelay() {
	ctx, stop := context.WithCancel(h.ctx)
	h.stopRly = stop
	h.rlyDone.Add(1)
	go func() {
		defer h.rlyDone.Done()
		for ctx.Err() == nil {
			n, err := h.relayOnce(ctx, 200)
			if err != nil && ctx.Err() == nil {
				h.logger.Warn("relay", "err", err)
				time.Sleep(200 * time.Millisecond)
			}
			if n == 0 {
				time.Sleep(10 * time.Millisecond)
			}
		}
	}()
}

func (h *pgdHarness) stopRelay() {
	if h.stopRly != nil {
		h.stopRly()
		h.rlyDone.Wait()
		h.stopRly = nil
	}
}

func (h *pgdHarness) relayOnce(ctx context.Context, limit int) (int, error) {
	tx, err := h.src.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	rows, err := tx.Query(ctx, `SELECT id, subject, payload, headers, COALESCE(traceparent, '') FROM jetstream.stub_outbox ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, err
	}
	type item struct {
		id               int64
		subject, payload string
		headers          map[string]string
		traceparent      string
	}
	var items []item
	for rows.Next() {
		var it item
		if err := rows.Scan(&it.id, &it.subject, &it.payload, &it.headers, &it.traceparent); err != nil {
			rows.Close()
			return 0, err
		}
		items = append(items, it)
	}
	rows.Close()
	ids := make([]int64, 0, len(items))
	for _, it := range items {
		msg := nats.NewMsg(it.subject)
		msg.Data = []byte(it.payload)
		for k, v := range it.headers {
			msg.Header.Set(k, v)
		}
		if it.traceparent != "" {
			msg.Header.Set("traceparent", it.traceparent)
		}
		msg.Header.Set(nats.MsgIdHdr, fmt.Sprintf("%s:stub:%d", h.sysid, it.id))
		if _, err := h.js.PublishMsg(ctx, msg); err != nil {
			return 0, fmt.Errorf("publish %s: %w", it.subject, err)
		}
		ids = append(ids, it.id)
		h.relayed.Add(1)
	}
	if len(ids) == 0 {
		return 0, nil
	}
	if _, err := tx.Exec(ctx, `DELETE FROM jetstream.stub_outbox WHERE id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	return len(ids), tx.Commit(ctx)
}

// ---- convergence checks ---------------------------------------------------------------------------

type pgdRec struct {
	Version     int64
	ContentHash string
	MetaHash    string
	Deleted     bool
}

func (h *pgdHarness) delphiRecords(collection string) map[string]pgdRec {
	h.t.Helper()
	rows, err := h.store.Pool.Query(h.ctx, `SELECT r.external_id, r.version, r.content_hash, r.meta_hash, r.deleted
	    FROM records r JOIN collections c ON c.id = r.collection_id WHERE c.name = $1`, collection)
	if err != nil {
		h.t.Fatalf("delphi records: %v", err)
	}
	out := map[string]pgdRec{}
	for rows.Next() {
		var ext string
		var r pgdRec
		if err := rows.Scan(&ext, &r.Version, &r.ContentHash, &r.MetaHash, &r.Deleted); err != nil {
			h.t.Fatal(err)
		}
		out[ext] = r
	}
	rows.Close()
	return out
}

// sourceExpected maps every in-scope row the way the trigger would and returns its hashes.
func (h *pgdHarness) sourceExpected(table string) map[string][2]string {
	h.t.Helper()
	var schema, prefix string
	if err := h.src.QueryRow(h.ctx, `SELECT fn_schema, fn_prefix FROM delphi.syncs WHERE relid = $1::regclass`, table).Scan(&schema, &prefix); err != nil {
		h.t.Fatalf("sync row for %s: %v", table, err)
	}
	q := fmt.Sprintf(`SELECT r->>'external_id', r->>'content_hash', r->>'meta_hash'
	  FROM (SELECT delphi.record(s.cfg, m, 0) AS r
	          FROM delphi.syncs s, LATERAL (SELECT (%s.%s(delphi_row)).* FROM %s delphi_row) m
	         WHERE s.relid = $1::regclass AND m.in_scope AND m.external_id IS NOT NULL) x`,
		pgx.Identifier{schema}.Sanitize(), pgx.Identifier{prefix + "_map"}.Sanitize(), table)
	rows, err := h.src.Query(h.ctx, q, table)
	if err != nil {
		h.t.Fatalf("expected records: %v", err)
	}
	out := map[string][2]string{}
	for rows.Next() {
		var ext, ch, mh string
		if err := rows.Scan(&ext, &ch, &mh); err != nil {
			h.t.Fatal(err)
		}
		out[ext] = [2]string{ch, mh}
	}
	rows.Close()
	return out
}

// diff returns a description of every difference between source and Delphi (empty = converged).
func (h *pgdHarness) diff(table, collection string) []string {
	want := h.sourceExpected(table)
	got := h.delphiRecords(collection)
	var d []string
	for ext, hs := range want {
		r, ok := got[ext]
		switch {
		case !ok:
			d = append(d, "missing "+ext)
		case r.Deleted:
			d = append(d, "deleted-but-live "+ext)
		case r.ContentHash != hs[0] || r.MetaHash != hs[1]:
			d = append(d, "stale "+ext)
		}
	}
	for ext, r := range got {
		if _, ok := want[ext]; !ok && !r.Deleted {
			d = append(d, "orphan "+ext)
		}
	}
	sort.Strings(d)
	return d
}

func (h *pgdHarness) waitConverged(table, collection string, timeout time.Duration) time.Duration {
	h.t.Helper()
	start := time.Now()
	var d []string
	for time.Since(start) < timeout {
		if d = h.diff(table, collection); len(d) == 0 {
			return time.Since(start)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if len(d) > 10 {
		d = append(d[:10], fmt.Sprintf("... %d more", len(d)-10))
	}
	h.t.Fatalf("%s did not converge with %s within %s: %v", table, collection, timeout, d)
	return 0
}

func (h *pgdHarness) waitFor(what string, timeout time.Duration, cond func() bool) time.Duration {
	h.t.Helper()
	start := time.Now()
	for time.Since(start) < timeout {
		if cond() {
			return time.Since(start)
		}
		time.Sleep(25 * time.Millisecond)
	}
	h.t.Fatalf("timed out after %s waiting for %s", timeout, what)
	return 0
}

func (h *pgdHarness) search(collection, query string) []string {
	h.t.Helper()
	resp, body := doJSON(h.t, h.ts, http.MethodPost, "/v1/collections/"+collection+"/search", pgdAdminTok, map[string]any{"query": query, "limit": 10})
	if resp.StatusCode != http.StatusOK {
		return nil
	}
	hits, _ := body["hits"].([]any)
	var ids []string
	for _, x := range hits {
		if m, ok := x.(map[string]any); ok {
			ids = append(ids, fmt.Sprint(m["record_external_id"]))
		}
	}
	return ids
}

func (h *pgdHarness) dlqCount() uint64 {
	s, err := h.js.Stream(h.ctx, ingest.NATSIngestDLQStream)
	if err != nil {
		return 0
	}
	info, err := s.Info(h.ctx)
	if err != nil {
		return 0
	}
	return info.State.Msgs
}

func pctl(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	s := slices.Clone(ds)
	slices.Sort(s)
	return s[int(float64(len(s)-1)*p)]
}

// ---- the scenarios --------------------------------------------------------------------------------

const notesDDL = `CREATE TABLE public.notes (
    id bigint PRIMARY KEY, title text NOT NULL, body text NOT NULL, category text, archived boolean NOT NULL DEFAULT false,
    owner_id text NOT NULL, parent_id bigint, deleted boolean NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT now(), tags text[] NOT NULL DEFAULT '{}')`

const notesSync = `SELECT delphi.sync('public.notes', collection => 'e2e.notes', title => 'title', text => 'body',
    fields => '{category, archived, updated_at}', links => '{parent_id -> e2e.notes as parent weight 0.5}',
    parent => 'parent_id::text', scope => 'owner := owner_id', "where" => 'NOT deleted', tags => 'tags',
    inline_backfill_max => 0)`

func TestPGDelphiEndToEnd(t *testing.T) {
	h := newPGDHarness(t)
	ctx := h.ctx
	// Subtests report through h.t so harness helpers fail the right test.
	run := func(name string, fn func(t *testing.T)) {
		t.Run(name, func(st *testing.T) {
			prev := h.t
			h.t = st
			defer func() { h.t = prev }()
			fn(st)
		})
	}
	const tbl, col = "public.notes", "e2e.notes"
	report := map[string]any{"relay": map[bool]string{true: "pg_jetstream test stub + Go relay", false: "pg_jetstream"}[h.stub]}
	defer func() {
		b, _ := json.MarshalIndent(report, "", "  ")
		t.Logf("pg_delphi e2e report:\n%s", b)
		if p := os.Getenv("PG_DELPHI_E2E_REPORT"); p != "" {
			_ = os.WriteFile(p, b, 0o644)
		}
	}()

	h.mustExec(notesDDL)
	h.mustExec(`INSERT INTO public.notes (id, title, body, category, owner_id, parent_id, tags)
	    SELECT g, 'note ' || g, 'seed body ' || g || ' lorem ipsum ' || md5(g::text), CASE WHEN g % 2 = 0 THEN 'even' ELSE 'odd' END,
	           'u' || (g % 5), CASE WHEN g > 1 THEN g - 1 END, ARRAY['Seed', 'n' || (g % 7)]
	      FROM generate_series(1, 3000) g`)
	h.mustExec(`ANALYZE public.notes`)

	run("backfill_under_concurrent_writes", func(t *testing.T) {
		h.mustExec(notesSync)
		var state string
		_ = h.src.QueryRow(ctx, `SELECT state FROM delphi.syncs`).Scan(&state)
		if state != "backfill" {
			t.Fatalf("expected deferred backfill, got %s", state)
		}
		stop := make(chan struct{})
		var writes atomic.Int64
		var wg sync.WaitGroup
		for w := range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := rand.New(rand.NewPCG(uint64(w), 7))
				for {
					select {
					case <-stop:
						return
					default:
					}
					id := r.IntN(3400) + 1
					var err error
					switch r.IntN(6) {
					case 0, 1, 2:
						_, err = h.src.Exec(ctx, `UPDATE public.notes SET body = body || ' w' || $2, updated_at = now() WHERE id = $1`, id, fmt.Sprint(w))
					case 3:
						_, err = h.src.Exec(ctx, `INSERT INTO public.notes (id, title, body, owner_id) VALUES ($1::bigint, 'late ' || $1::bigint, 'inserted during backfill', 'u1')
						    ON CONFLICT (id) DO UPDATE SET deleted = NOT notes.deleted`, id)
					case 4:
						_, err = h.src.Exec(ctx, `DELETE FROM public.notes WHERE id = $1`, id)
					case 5:
						_, err = h.src.Exec(ctx, `UPDATE public.notes SET archived = NOT archived WHERE id = $1`, id)
					}
					if err != nil {
						t.Errorf("writer: %v", err)
						return
					}
					writes.Add(1)
				}
			}()
		}
		start := time.Now()
		h.mustExec(`CALL delphi.backfill('public.notes', batch_size => 250)`)
		backfillDur := time.Since(start)
		close(stop)
		wg.Wait()
		conv := h.waitConverged(tbl, col, 90*time.Second)
		var rows int64
		_ = h.src.QueryRow(ctx, `SELECT backfill_rows FROM delphi.syncs`).Scan(&rows)
		report["backfill"] = map[string]any{"rows": rows, "concurrent_writes": writes.Load(), "backfill_sql_ms": backfillDur.Milliseconds(), "converged_after_ms": conv.Milliseconds()}
		if writes.Load() == 0 {
			t.Fatal("no concurrent writes happened during backfill")
		}
		// Restore a known baseline (every id 1..3000 present and in scope) for the scenarios below;
		// rows the writers left untouched produce no message at all.
		h.mustExec(`INSERT INTO public.notes (id, title, body, owner_id)
		    SELECT g, 'note ' || g, 'restored body ' || g, 'u' || (g % 5) FROM generate_series(1, 3000) g
		    ON CONFLICT (id) DO UPDATE SET deleted = false`)
		h.waitConverged(tbl, col, 60*time.Second)
	})

	run("edit_searchable_within_seconds", func(t *testing.T) {
		var samples []time.Duration
		for i := range 10 {
			token := fmt.Sprintf("zebracorn%dq%d", i, time.Now().UnixNano()%100000)
			id := 10 + i*37
			h.mustExec(`UPDATE public.notes SET body = 'fresh edit mentions ' || $2, deleted = false WHERE id = $1`, id, token)
			committed := time.Now()
			h.waitFor("search hit for "+token, 20*time.Second, func() bool {
				return slices.Contains(h.search(col, token), fmt.Sprint(id))
			})
			samples = append(samples, time.Since(committed))
		}
		report["commit_to_searchable"] = map[string]any{"samples": len(samples), "p50_ms": pctl(samples, .5).Milliseconds(), "p95_ms": pctl(samples, .95).Milliseconds(), "max_ms": pctl(samples, 1).Milliseconds()}
		if p := pctl(samples, .95); p > 5*time.Second {
			t.Fatalf("p95 commit->searchable %s exceeds 5s", p)
		}
	})

	run("metadata_only_edit_does_not_reembed", func(t *testing.T) {
		h.waitConverged(tbl, col, 30*time.Second)
		time.Sleep(500 * time.Millisecond) // drain in-flight embed jobs from earlier subtests
		before := h.emb.calls.Load()
		prev := h.delphiRecords(col)["42"]
		h.mustExec(`UPDATE public.notes SET category = 'recategorized', tags = array_append(tags, 'Extra'), archived = true, deleted = false WHERE id = 42`)
		h.waitFor("metadata edit applied", 15*time.Second, func() bool { r := h.delphiRecords(col)["42"]; return r.Version > prev.Version })
		now := h.delphiRecords(col)["42"]
		if now.ContentHash != prev.ContentHash || now.MetaHash == prev.MetaHash {
			t.Fatalf("expected meta-only change: content %s->%s meta %s->%s", prev.ContentHash, now.ContentHash, prev.MetaHash, now.MetaHash)
		}
		time.Sleep(1500 * time.Millisecond)
		if d := h.emb.calls.Load() - before; d != 0 {
			t.Fatalf("metadata-only edit triggered %d embedding calls", d)
		}
		// An unrelated column update emits nothing at all.
		var outBefore int64
		if h.stub {
			outBefore = h.relayed.Load()
			h.mustExec(`ALTER TABLE public.notes ADD COLUMN IF NOT EXISTS scratch int`)
			h.mustExec(`UPDATE public.notes SET scratch = 1 WHERE id = 43`)
			time.Sleep(300 * time.Millisecond)
			if h.relayed.Load() != outBefore {
				t.Fatalf("update of an unmapped column published %d messages", h.relayed.Load()-outBefore)
			}
		}
		report["metadata_only_edit_embed_calls"] = 0
	})

	run("delete_and_filter_tombstones", func(t *testing.T) {
		h.mustExec(`UPDATE public.notes SET deleted = false WHERE id IN (100, 101)`)
		h.waitConverged(tbl, col, 30*time.Second)
		h.mustExec(`DELETE FROM public.notes WHERE id = 100`)
		h.mustExec(`UPDATE public.notes SET deleted = true WHERE id = 101`)
		h.waitFor("tombstones", 15*time.Second, func() bool {
			r := h.delphiRecords(col)
			return r["100"].Deleted && r["101"].Deleted
		})
		if hits := h.search(col, "seed body 100"); slices.Contains(hits, "100") {
			t.Fatalf("deleted record still searchable: %v", hits)
		}
		h.mustExec(`UPDATE public.notes SET deleted = false WHERE id = 101`)
		h.waitFor("filter-in resurrects", 15*time.Second, func() bool { return !h.delphiRecords(col)["101"].Deleted })
		h.waitConverged(tbl, col, 30*time.Second)
	})

	run("replay_shuffled_history_is_idempotent", func(t *testing.T) {
		// Re-deliver the whole ingest history (old versions, upserts and tombstones) in random order with
		// fresh message ids, so JetStream dedupe cannot help: version fencing alone must keep the state.
		h.waitConverged(tbl, col, 30*time.Second)
		before := h.delphiRecords(col)
		stream, err := h.js.Stream(ctx, ingest.NATSIngestStream)
		if err != nil {
			t.Fatal(err)
		}
		info, _ := stream.Info(ctx)
		cons, err := stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{FilterSubjects: []string{"delphi.ingest." + col + ".>"}})
		if err != nil {
			t.Fatal(err)
		}
		var msgs []jetstream.Msg
		for uint64(len(msgs)) < info.State.Msgs {
			batch, err := cons.FetchNoWait(500)
			if err != nil {
				t.Fatal(err)
			}
			n := 0
			for m := range batch.Messages() {
				msgs = append(msgs, m)
				n++
			}
			if n == 0 {
				break
			}
		}
		rand.Shuffle(len(msgs), func(i, j int) { msgs[i], msgs[j] = msgs[j], msgs[i] })
		for i, m := range msgs {
			out := nats.NewMsg(m.Subject())
			out.Data = m.Data()
			out.Header.Set(nats.MsgIdHdr, fmt.Sprintf("replay-%d-%d", time.Now().UnixNano(), i))
			out.Header.Set(ingest.HeaderSource, m.Headers().Get(ingest.HeaderSource))
			if _, err := h.js.PublishMsg(ctx, out); err != nil {
				t.Fatal(err)
			}
		}
		h.waitFor("replay drained", 60*time.Second, func() bool {
			ci, err := h.js.Consumer(ctx, ingest.NATSIngestStream, ingest.NATSIngestDurable)
			if err != nil {
				return false
			}
			i, err := ci.Info(ctx)
			return err == nil && i.NumPending == 0 && i.NumAckPending == 0
		})
		after := h.delphiRecords(col)
		changed := 0
		for ext, r := range before {
			if after[ext] != r {
				changed++
			}
		}
		if changed != 0 || len(after) != len(before) {
			t.Fatalf("replay of %d historical messages changed %d records (%d -> %d)", len(msgs), changed, len(before), len(after))
		}
		if d := h.diff(tbl, col); len(d) != 0 {
			t.Fatalf("diverged after replay: %v", d[:min(len(d), 10)])
		}
		report["replayed_messages"] = len(msgs)
	})

	run("publisher_without_permission_is_rejected", func(t *testing.T) {
		// Postgres side: a role without a jetstream.role_subjects grant cannot publish (42501).
		h.mustExec(`DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'pgd_intruder') THEN CREATE ROLE pgd_intruder; END IF; END $$`)
		h.mustExec(`GRANT jetstream_publisher TO pgd_intruder`)
		h.mustExec(`DELETE FROM jetstream.role_subjects WHERE role_name = 'pgd_intruder'`)
		h.mustExec(`INSERT INTO jetstream.role_subjects (role_name, subject_prefix) VALUES ('pgd_intruder', 'delphi.ingest.other')`)
		tx, _ := h.src.Begin(ctx)
		_, _ = tx.Exec(ctx, `SET LOCAL ROLE pgd_intruder`)
		_, err := tx.Exec(ctx, `SELECT jetstream.publish('delphi.ingest.e2e.notes.delete', '{"external_id":"1","version":1}', raw => true)`)
		_ = tx.Rollback(ctx)
		if err == nil || !strings.Contains(err.Error(), "42501") && !strings.Contains(strings.ToLower(err.Error()), "permission") {
			t.Fatalf("expected subject ACL rejection, got %v", err)
		}
		// NATS side: a user whose permissions only allow delphi.ingest.other.> gets a permissions violation.
		limited := os.Getenv("DELPHI_TEST_NATS_LIMITED_URL")
		if limited == "" {
			t.Log("DELPHI_TEST_NATS_LIMITED_URL unset: NATS permission rejection not exercised")
			return
		}
		perm := make(chan error, 1)
		lc, err := nats.Connect(limited, append(natsIdentity("other"), nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, e error) {
			select {
			case perm <- e:
			default:
			}
		}))...)
		if err != nil {
			t.Fatal(err)
		}
		defer lc.Close()
		ljs, _ := jetstream.New(lc)
		pctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		_, perr := ljs.Publish(pctx, "delphi.ingest.e2e.notes.delete", []byte(`{"external_id":"1","version":99999999999999999}`))
		select {
		case e := <-perm:
			if !strings.Contains(strings.ToLower(e.Error()), "permissions violation") {
				t.Fatalf("unexpected async error: %v", e)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("no permissions violation for limited publisher (publish err=%v)", perr)
		}
		if h.delphiRecords(col)["1"].Deleted {
			t.Fatal("unauthorized delete was applied")
		}
	})

	run("reconcile_repairs_injected_drift", func(t *testing.T) {
		h.waitConverged(tbl, col, 30*time.Second)
		// Drift Delphi behind pg_delphi's back: lose a record, corrupt a hash, tombstone a live one,
		// and plant an orphan that the source never had.
		q := func(sql string, args ...any) {
			if _, err := h.store.Pool.Exec(ctx, sql, args...); err != nil {
				t.Fatalf("inject drift: %v", err)
			}
		}
		cid := `(SELECT id FROM collections WHERE name = 'e2e.notes')`
		q(`DELETE FROM records WHERE collection_id = ` + cid + ` AND external_id = '7'`)
		q(`UPDATE records SET content_hash = 'corrupt' WHERE collection_id = ` + cid + ` AND external_id = '8'`)
		q(`UPDATE records SET deleted = true WHERE collection_id = ` + cid + ` AND external_id = '9'`)
		q(`INSERT INTO records (collection_id, external_id, epoch_seq, version, write_seq, content_hash, meta_hash)
		   SELECT collection_id, 'orphan-1', epoch_seq, 1, write_seq, 'x', 'y' FROM records WHERE collection_id = ` + cid + ` AND external_id = '10'`)
		if d := h.diff(tbl, col); len(d) < 4 {
			t.Fatalf("drift injection not visible: %v", d)
		}
		start := time.Now()
		h.mustExec(`CALL delphi.reconcile('public.notes')`)
		conv := h.waitConverged(tbl, col, 60*time.Second)
		if !h.delphiRecords(col)["orphan-1"].Deleted {
			t.Fatal("orphan not tombstoned")
		}
		report["reconcile"] = map[string]any{"repaired": 4, "sql_plus_apply_ms": (time.Since(start)).Milliseconds(), "apply_ms": conv.Milliseconds()}
	})

	run("crash_and_restart_each_component", func(t *testing.T) {
		// Delphi down: writes keep committing (only lag grows), then catch up.
		h.stopDelphi()
		h.mustExec(`UPDATE public.notes SET body = body || ' while-delphi-down' WHERE id BETWEEN 200 AND 260`)
		h.mustExec(`INSERT INTO public.notes (id, title, body, owner_id) VALUES (9001, 'offline', 'written while delphi was down', 'u2')`)
		time.Sleep(500 * time.Millisecond)
		h.ingestOn()
		h.waitConverged(tbl, col, 60*time.Second)

		if h.stub {
			// Relay crash after publish, before its outbox delete commits: the same Nats-Msg-Id is
			// re-sent and JetStream dedupes it.
			h.stopRelay()
			h.mustExec(`UPDATE public.notes SET body = body || ' relay-crash' WHERE id BETWEEN 300 AND 320`)
			tx, _ := h.src.Begin(ctx)
			rows, _ := tx.Query(ctx, `SELECT id, subject, payload, headers FROM jetstream.stub_outbox ORDER BY id`)
			type m struct {
				id   int64
				s, p string
				hdr  map[string]string
			}
			var ms []m
			for rows.Next() {
				var x m
				_ = rows.Scan(&x.id, &x.s, &x.p, &x.hdr)
				ms = append(ms, x)
			}
			rows.Close()
			_ = tx.Rollback(ctx)
			for _, x := range ms {
				msg := nats.NewMsg(x.s)
				msg.Data = []byte(x.p)
				for k, v := range x.hdr {
					msg.Header.Set(k, v)
				}
				msg.Header.Set(nats.MsgIdHdr, fmt.Sprintf("%s:stub:%d", h.sysid, x.id))
				ack, err := h.js.PublishMsg(ctx, msg)
				if err != nil || ack.Duplicate {
					t.Fatalf("pre-crash publish: %v dup=%v", err, ack != nil && ack.Duplicate)
				}
			}
			h.startRelay() // republishes the same ids
			h.waitFor("outbox drained", 20*time.Second, func() bool {
				var n int
				_ = h.src.QueryRow(ctx, `SELECT count(*) FROM jetstream.stub_outbox`).Scan(&n)
				return n == 0
			})
			h.waitConverged(tbl, col, 30*time.Second)
		} else {
			// pg_jetstream worker crash mid-stream: it restarts from the slot's confirmed LSN, re-sends
			// what was in flight with the same Nats-Msg-Id, and JetStream drops the duplicates.
			var pid int
			if err := h.src.QueryRow(ctx, `SELECT worker_pid FROM jetstream.status WHERE database = current_database()`).Scan(&pid); err != nil || pid == 0 {
				t.Fatalf("pg_jetstream worker pid: %d %v", pid, err)
			}
			h.mustExec(`UPDATE public.notes SET body = body || ' worker-crash' WHERE id BETWEEN 300 AND 320`)
			h.mustExec(`SELECT pg_terminate_backend($1)`, pid)
			h.mustExec(`UPDATE public.notes SET body = body || ' after-worker-crash' WHERE id BETWEEN 321 AND 340`)
			h.waitFor("pg_jetstream worker restarted", 60*time.Second, func() bool {
				var np int
				_ = h.src.QueryRow(ctx, `SELECT COALESCE(worker_pid, 0) FROM jetstream.status WHERE database = current_database() AND connected`).Scan(&np)
				return np != 0 && np != pid
			})
			h.waitConverged(tbl, col, 60*time.Second)
		}

		if c := os.Getenv("PG_DELPHI_NATS_CONTAINER"); c != "" {
			out, err := exec.Command("docker", "restart", c).CombinedOutput()
			if err != nil {
				t.Fatalf("restart nats: %v %s", err, out)
			}
			h.mustExec(`UPDATE public.notes SET body = body || ' after-nats-restart' WHERE id BETWEEN 400 AND 420`)
			h.waitConverged(tbl, col, 90*time.Second)
		}

		// Backfill crash: kill the session mid-backfill; the next CALL resumes from the checkpoint.
		h.mustExec(`CREATE TABLE public.crashy (id int PRIMARY KEY, t text NOT NULL)`)
		h.mustExec(`INSERT INTO public.crashy SELECT g, 'crashy row ' || g FROM generate_series(1, 4000) g`)
		h.mustExec(`SELECT delphi.sync('public.crashy', 'e2e.crashy', text => 't', inline_backfill_max => 0)`)
		// Deterministic crash point: a writer holds row 1500, so the backfill blocks (FOR SHARE) inside
		// the batch that contains it, after committing every earlier batch.
		blocker, err := h.src.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = blocker.Rollback(context.Background()) })
		if _, err := blocker.Exec(ctx, `SELECT 1 FROM public.crashy WHERE id = 1500 FOR UPDATE`); err != nil {
			t.Fatal(err)
		}
		var st string
		_ = h.src.QueryRow(ctx, `SELECT state FROM delphi.syncs WHERE relid = 'public.crashy'::regclass`).Scan(&st)
		if st != "backfill" {
			t.Fatalf("crashy should need a deferred backfill, state=%s", st)
		}
		conn, err := h.src.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var pid int
		_ = conn.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid)
		done := make(chan error, 1)
		go func() {
			_, err := conn.Exec(ctx, `CALL delphi.backfill('public.crashy', batch_size => 100)`)
			done <- err
		}()
		t.Cleanup(func() { _, _ = h.src.Exec(context.Background(), `SELECT pg_terminate_backend($1)`, pid) })
		h.waitFor("backfill blocked on row 1500", 20*time.Second, func() bool {
			var waiting bool
			_ = h.src.QueryRow(ctx, `SELECT COALESCE(wait_event_type = 'Lock', false) FROM pg_stat_activity WHERE pid = $1`, pid).Scan(&waiting)
			return waiting
		})
		h.mustExec(`SELECT pg_terminate_backend($1)`, pid)
		<-done
		_ = conn.Conn().Close(ctx) // never hand the killed session back to the pool
		conn.Release()
		_ = blocker.Rollback(ctx)
		var cp int64
		var cpState string
		if err := h.src.QueryRow(ctx, `SELECT backfill_rows, state FROM delphi.syncs WHERE relid = 'public.crashy'::regclass`).Scan(&cp, &cpState); err != nil {
			t.Fatalf("read checkpoint: %v", err)
		}
		if cp != 1400 || cpState != "backfill" {
			t.Fatalf("checkpoint lost by the crash: rows=%d state=%s", cp, cpState)
		}
		if cp >= 4000 {
			t.Fatalf("backfill finished before the crash (%d rows); test proves nothing", cp)
		}
		h.mustExec(`CALL delphi.backfill('public.crashy')`)
		h.waitConverged("public.crashy", "e2e.crashy", 60*time.Second)
		report["backfill_crash_checkpoint_rows"] = cp
	})

	run("full_stream_pushes_back_without_loss", func(t *testing.T) {
		// DELPHI_INGEST is interest-retention + DiscardNew: when it is full the publisher is refused,
		// keeps its position (slot / outbox) and retries, so nothing is dropped. With DiscardOld the
		// evicted updates would only come back through a reconcile; this test runs none.
		s, err := h.js.Stream(ctx, ingest.NATSIngestStream)
		if err != nil {
			t.Fatal(err)
		}
		info, err := s.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		orig := info.Config
		if orig.Retention != jetstream.InterestPolicy || orig.Discard != jetstream.DiscardNew {
			t.Fatalf("ingest stream policy = %v/%v, want interest/new", orig.Retention, orig.Discard)
		}
		report["ingest_stream_replicas"] = orig.Replicas
		dlq0 := h.dlqCount()

		if _, err := h.js.PauseConsumer(ctx, ingest.NATSIngestStream, ingest.NATSIngestDurable, time.Now().Add(10*time.Minute)); err != nil {
			t.Fatalf("pause consumer: %v", err)
		}
		full := orig
		full.MaxMsgs = int64(info.State.Msgs) + 5
		if _, err := h.js.UpdateStream(ctx, full); err != nil {
			t.Fatalf("shrink stream: %v", err)
		}
		restored := false
		restore := func() {
			if restored {
				return
			}
			restored = true
			if _, err := h.js.UpdateStream(ctx, orig); err != nil {
				t.Errorf("restore stream: %v", err)
			}
			if _, err := h.js.ResumeConsumer(ctx, ingest.NATSIngestStream, ingest.NATSIngestDurable); err != nil {
				t.Errorf("resume consumer: %v", err)
			}
		}
		t.Cleanup(restore)

		for i := 0; i < 40; i++ { // 40 transactions, 8x what the stream will accept
			h.mustExec(`UPDATE public.notes SET body = body || ' backpressure' WHERE id = $1`, 500+i)
		}
		h.waitFor("stream full", 30*time.Second, func() bool {
			i, err := s.Info(ctx)
			return err == nil && int64(i.State.Msgs) >= full.MaxMsgs
		})
		if !h.stub {
			var lastErr string
			h.waitFor("pg_jetstream reports the refusal", 30*time.Second, func() bool {
				_ = h.src.QueryRow(ctx, `SELECT COALESCE(last_error, '') FROM jetstream.status WHERE database = current_database()`).Scan(&lastErr)
				return strings.Contains(lastErr, "maximum")
			})
			report["backpressure_publisher_error"] = lastErr
		}
		if i, _ := s.Info(ctx); int64(i.State.Msgs) > full.MaxMsgs {
			t.Fatalf("stream holds %d > MaxMsgs %d", i.State.Msgs, full.MaxMsgs)
		}

		restore()
		took := h.waitConverged(tbl, col, 90*time.Second)
		report["backpressure_recovery_ms"] = took.Milliseconds()
		if d := h.dlqCount(); d != dlq0 {
			t.Fatalf("DLQ grew %d -> %d during backpressure", dlq0, d)
		}
	})

	run("truncate_is_guarded_then_explicit", func(t *testing.T) {
		live := func() int {
			n := 0
			for _, r := range h.delphiRecords("e2e.crashy") {
				if !r.Deleted {
					n++
				}
			}
			return n
		}
		before := live()
		dlqBefore := h.dlqCount()
		h.mustExec(`TRUNCATE public.crashy`)
		h.waitFor("guarded reconcile commit dead-lettered", 60*time.Second, func() bool { return h.dlqCount() > dlqBefore })
		if live() != before {
			t.Fatalf("TRUNCATE mass-deleted without allow_mass_delete: %d -> %d", before, live())
		}
		h.mustExec(`CALL delphi.reconcile('public.crashy', allow_mass_delete => true)`)
		h.waitFor("explicit mass delete", 30*time.Second, func() bool { return live() == 0 })
	})

	run("unsync_drops_triggers_and_collection", func(t *testing.T) {
		h.mustExec(`SELECT delphi.unsync('public.crashy', drop_collection => true, allow_mass_delete => true)`)
		h.waitFor("collection dropped", 30*time.Second, func() bool {
			var n int
			_ = h.store.Pool.QueryRow(ctx, `SELECT count(*) FROM collections WHERE name = 'e2e.crashy'`).Scan(&n)
			return n == 0
		})
		var trg int
		_ = h.src.QueryRow(ctx, `SELECT count(*) FROM pg_trigger WHERE tgrelid = 'public.crashy'::regclass AND NOT tgisinternal`).Scan(&trg)
		if trg != 0 {
			t.Fatalf("%d triggers left after unsync", trg)
		}
		before := h.relayed.Load()
		h.mustExec(`INSERT INTO public.crashy VALUES (1, 'after unsync')`)
		time.Sleep(300 * time.Millisecond)
		if h.stub && h.relayed.Load() != before {
			t.Fatal("unsynced table still publishes")
		}
	})

	run("orion_notes_pilot_parity", func(t *testing.T) { testOrionParity(t, h) })

	if n := h.dlqCount(); n > 1 { // exactly one: the guarded TRUNCATE commit
		t.Errorf("unexpected dead letters: %d", n)
	}
	report["dlq_messages"] = h.dlqCount()
	report["relayed_messages"] = h.relayed.Load()
	if body := string(h.reg.Render(h.ctx)); !strings.Contains(body, `delphi_nats_ingest_lag_seconds_count{collection="e2e.notes",source="`) {
		t.Errorf("per-collection/per-source lag metric missing")
	}
}

// ---- Orion pilot parity ----------------------------------------------------------------------------

// orionNoteToRecord ports the hashing of Orion's noteToRecord (src/lib/server/notes/delphi.ts).
func orionNoteToRecord(path, content, updatedISO string, tags, outgoing []string, collection string) (contentHash, metaHash string) {
	title := path[strings.LastIndex(path, "/")+1 : len(path)-3]
	folder := ""
	if i := strings.LastIndex(path, "/"); i >= 0 {
		folder = path[:i]
	}
	ts := map[string]bool{}
	var tg []string
	for _, t := range tags {
		t = strings.ToLower(strings.TrimSpace(t))
		if t != "" && !ts[t] {
			ts[t] = true
			tg = append(tg, t)
		}
	}
	sort.Strings(tg)
	os := map[string]bool{}
	var og []string
	for _, p := range outgoing {
		p = strings.TrimSpace(p)
		if p != "" && p != path && !os[p] {
			os[p] = true
			og = append(og, p)
		}
	}
	sort.Strings(og)
	jstr := func(s string) string { b, _ := json.Marshal(s); return jsEscape(string(b)) }
	var links []string
	for _, p := range og {
		links = append(links, `{"target_collection":`+jstr(collection)+`,"target_external_id":`+jstr(p)+`,"relation":"wikilink","weight":0.9}`)
	}
	text := content
	if strings.TrimSpace(content) == "" {
		text = title
	}
	content2 := `{"title":` + jstr(title) + `,"text":` + jstr(text) + `,"links":[` + strings.Join(links, ",") + `]}`
	fields := `{"folder":` + jstr(folder)
	if updatedISO != "" {
		fields += `,"updated_at":` + jstr(updatedISO)
	}
	fields += "}"
	tj := make([]string, len(tg))
	for i, t := range tg {
		tj[i] = jstr(t)
	}
	meta := `{"fields":` + fields + `,"tags":[` + strings.Join(tj, ",") + `]}`
	s1, s2 := sha256.Sum256([]byte(content2)), sha256.Sum256([]byte(meta))
	return hex.EncodeToString(s1[:]), hex.EncodeToString(s2[:])
}

// Go's json.Marshal escapes <, >, & and U+2028/9 for HTML; JSON.stringify does not.
func jsEscape(s string) string {
	r := strings.NewReplacer(`\u003c`, "<", `\u003e`, ">", `\u0026`, "&", `\u2028`, "\u2028", `\u2029`, "\u2029")
	return r.Replace(s)
}

// The pilot mapping, as Orion's cutover would install it (docs/onboarding.md). The two helper
// functions re-implement Orion's collectTags and outgoingLinks (wikilinks + relative markdown links,
// resolved exact/.md/relative/unique-basename against the vault) in SQL.
const orionPilotSQL = `
CREATE SCHEMA pilot;
CREATE TABLE pilot.vault_file (
    path text PRIMARY KEY, content text NOT NULL DEFAULT '', epoch bigint NOT NULL DEFAULT 0, yjs_state bytea,
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now());

CREATE FUNCTION pilot.note_tags(content text) RETURNS text[] LANGUAGE sql STABLE AS $$
  WITH fm AS (SELECT (regexp_match(content, '^---\r?\n([\s\S]*?)\r?\n---(?:\r?\n|$)'))[1] AS y),
  body AS (SELECT regexp_replace(regexp_replace(content, '^---\r?\n[\s\S]*?\r?\n---(?:\r?\n|$)', ''), '` + "```" + `[\s\S]*?` + "```" + `', '', 'g') AS b),
  fm_inline AS (SELECT btrim(x, ' "''') AS t FROM fm, regexp_split_to_table((regexp_match(y, '(?n)^tags:[ \t]*\[([^\]]*)\]'))[1], ',') x),
  fm_list AS (SELECT btrim(m[1], ' "''') AS t FROM fm, regexp_matches(COALESCE((regexp_match(y, '(?n)^tags:[ \t]*\n((?:[ \t]*-[ \t]*[^\n]*\n?)*)'))[1], ''), '-[ \t]*([^\n]+)', 'gn') m),
  fm_scalar AS (SELECT btrim(m[1], ' "''') AS t FROM fm, regexp_match(y, '(?n)^tags:[ \t]*([^ \t\[\n][^\n]*)$') m),
  inline AS (SELECT m[1] AS t FROM body, regexp_matches(b, '(?:^|\s)#([A-Za-z0-9][A-Za-z0-9/_-]*)', 'g') m)
  SELECT ARRAY(SELECT DISTINCT lower(btrim(t)) FROM (SELECT t FROM fm_inline UNION ALL SELECT t FROM fm_list
               UNION ALL SELECT t FROM fm_scalar UNION ALL SELECT t FROM inline) a WHERE btrim(t) <> '')
$$;

CREATE FUNCTION pilot.resolve(target text, from_path text) RETURNS text LANGUAGE plpgsql STABLE AS $$
DECLARE clean text; with_ext text; rel text; parts text[] := '{}'; p text; base text; hit text; n int;
BEGIN
  IF target <> '' AND EXISTS (SELECT 1 FROM pilot.vault_file WHERE path = target) THEN RETURN target; END IF;
  IF target <> '' AND EXISTS (SELECT 1 FROM pilot.vault_file WHERE path = target || '.md') THEN RETURN target || '.md'; END IF;
  clean := btrim(split_part(target, '#', 1));
  IF clean = '' THEN RETURN NULL; END IF;
  with_ext := CASE WHEN clean LIKE '%.md' THEN clean ELSE clean || '.md' END;
  IF EXISTS (SELECT 1 FROM pilot.vault_file WHERE path = with_ext) THEN RETURN with_ext; END IF;
  IF position('/' IN from_path) > 0 THEN
    rel := regexp_replace(from_path, '/[^/]*$', '') || '/' || with_ext;
    FOREACH p IN ARRAY string_to_array(rel, '/') LOOP
      IF p = '..' THEN parts := parts[1:array_length(parts, 1) - 1]; ELSIF p <> '.' THEN parts := parts || p; END IF;
    END LOOP;
    IF EXISTS (SELECT 1 FROM pilot.vault_file WHERE path = array_to_string(parts, '/')) THEN RETURN array_to_string(parts, '/'); END IF;
  END IF;
  base := regexp_replace(with_ext, '^.*/', '');
  SELECT min(path), count(*) INTO hit, n FROM pilot.vault_file WHERE regexp_replace(path, '^.*/', '') = base;
  RETURN CASE WHEN n = 1 THEN hit END;
END $$;

CREATE FUNCTION pilot.url_decode(s text) RETURNS text LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE b bytea := ''::bytea; i int := 1; c text;
BEGIN
  WHILE i <= length(s) LOOP
    c := substr(s, i, 1);
    IF c = '%' AND substr(s, i + 1, 2) ~ '^[0-9A-Fa-f]{2}$' THEN
      b := b || decode(substr(s, i + 1, 2), 'hex'); i := i + 3;
    ELSE
      b := b || convert_to(c, 'UTF8'); i := i + 1;
    END IF;
  END LOOP;
  RETURN convert_from(b, 'UTF8');
EXCEPTION WHEN OTHERS THEN RETURN s;  -- decodeURIComponent failure keeps the raw href
END $$;

CREATE FUNCTION pilot.outgoing(content text, from_path text) RETURNS text[] LANGUAGE sql STABLE AS $$
  SELECT ARRAY(SELECT DISTINCT r FROM (
      SELECT pilot.resolve(m[1], from_path) AS r FROM regexp_matches(content, '\[\[([^\]|#]+)(?:#[^\]|]*)?(?:\|[^\]]*)?\]\]', 'g') m
      UNION ALL
      SELECT pilot.resolve(pilot.url_decode(m[1]), from_path) FROM regexp_matches(content, '!?\[[^\]\n]*\]\(([^)\s]+)(?:#[^)]*)?\)', 'g') m
       WHERE m[1] !~* '^(?:[a-z]+:)?//' AND m[1] NOT LIKE '/%' AND m[1] LIKE '%.md'
  ) x WHERE r IS NOT NULL AND r <> from_path)
$$;
`

const orionPilotSync = `SELECT delphi.sync('pilot.vault_file', collection => 'orion-notes',
    external_id => 'path',
    title       => 'regexp_replace(regexp_replace(path, ''^.*/'', ''''), ''\.md$'', '''')',
    text        => 'CASE WHEN btrim(content) <> '''' THEN content ELSE regexp_replace(regexp_replace(path, ''^.*/'', ''''), ''\.md$'', '''') END',
    fields      => ARRAY['folder := CASE WHEN position(''/'' IN path) > 0 THEN regexp_replace(path, ''/[^/]*$'', '''') ELSE '''' END',
                         'updated_at timestamptz := to_char(updated_at AT TIME ZONE ''UTC'', ''YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'')'],
    tags        => 'pilot.note_tags(content)',
    links       => ARRAY['pilot.outgoing(content, path) -> orion-notes as wikilink weight 0.9'],
    "where"     => 'path LIKE ''%.md''')`

func testOrionParity(t *testing.T, h *pgdHarness) {
	ctx := h.ctx
	h.mustExec(orionPilotSQL)
	// Synthetic vault (no real data): frontmatter tags in three YAML forms, inline tags, code-fenced
	// tags, wikilinks with headings/aliases, relative/../ links, unique and ambiguous basenames,
	// self-links, an empty note, a non-markdown file and non-ASCII text.
	notes := map[string]string{
		"index.md":               "---\ntags: [Home, MOC]\n---\n# Index\nSee [[projects/alpha]] and [[Beta Plan|beta]] and [[index]].\n#Inbox",
		"projects/alpha.md":      "---\ntags:\n  - Project\n  - alpha\n---\nAlpha links [[../index.md]] and [notes](./beta%20notes.md) #work\n```\n#notatag\n```",
		"projects/Beta Plan.md":  "Beta plan mentions [[alpha#Goals]] and [[missing note]]. Unicode: café — 東京 <tag> & \"quotes\"",
		"projects/beta notes.md": "tags: in body only #Beta #beta",
		"archive/alpha.md":       "Archived alpha, ambiguous basename with projects/alpha.md",
		"empty.md":               "   ",
		"attachments/data.csv":   "a,b\n1,2",
		"deep/a/b/c.md":          "---\ntags: solo\n---\n[[c]] self link and [[x/../../../index]]",
	}
	paths := make([]string, 0, len(notes))
	for p := range notes {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		h.mustExec(`INSERT INTO pilot.vault_file (path, content, updated_at) VALUES ($1, $2, '2026-12-01T10:00:00.123456Z')`, p, notes[p])
	}
	h.mustExec(orionPilotSync)
	h.waitConverged("pilot.vault_file", "orion-notes", 30*time.Second)

	// Expected tags/links for this fixture, derived by hand from Orion's collectTags/outgoingLinks.
	expect := map[string]struct{ tags, out []string }{
		"index.md":               {[]string{"home", "moc", "inbox"}, []string{"projects/alpha.md", "projects/Beta Plan.md"}},
		"projects/alpha.md":      {[]string{"project", "alpha", "work"}, []string{"index.md", "projects/beta notes.md"}},
		"projects/Beta Plan.md":  {nil, []string{"projects/alpha.md"}},
		"projects/beta notes.md": {[]string{"beta"}, nil},
		"archive/alpha.md":       {nil, nil},
		"empty.md":               {nil, nil},
		"deep/a/b/c.md":          {[]string{"solo"}, []string{"index.md"}}, // unique-basename fallback
	}
	got := h.delphiRecords("orion-notes")
	if len(got) != len(expect) {
		t.Fatalf("expected %d notes (csv filtered out), got %d", len(expect), len(got))
	}
	for p, e := range expect {
		// Orion's toISOString has millisecond precision, so the pilot mapping renders updated_at the same way.
		upd := "2026-12-01T10:00:00.123Z"
		ch, mh := orionNoteToRecord(p, notes[p], upd, e.tags, e.out, "orion-notes")
		r := got[p]
		if r.ContentHash != ch {
			var links string
			_ = h.src.QueryRow(ctx, `SELECT array_to_string(pilot.outgoing(content, path), ' | ') FROM pilot.vault_file WHERE path = $1`, p).Scan(&links)
			t.Errorf("%s: content_hash differs from Orion's noteToRecord (sql links: %s)", p, links)
		}
		if r.MetaHash != mh {
			var tags string
			_ = h.src.QueryRow(ctx, `SELECT array_to_string(pilot.note_tags(content), ' | ') FROM pilot.vault_file WHERE path = $1`, p).Scan(&tags)
			t.Errorf("%s: meta_hash differs from Orion's noteToRecord (sql tags: %s)", p, tags)
		}
	}

	// Cross-row dependency: creating "missing note.md" changes Beta Plan's resolved links although its
	// row did not change. The trigger cannot see that; reconcile repairs it.
	h.mustExec(`INSERT INTO pilot.vault_file (path, content) VALUES ('missing note.md', 'now it exists')`)
	h.waitFor("new note indexed", 15*time.Second, func() bool { _, ok := h.delphiRecords("orion-notes")["missing note.md"]; return ok })
	if d := h.diff("pilot.vault_file", "orion-notes"); len(d) != 1 || d[0] != "stale projects/Beta Plan.md" {
		t.Fatalf("expected exactly Beta Plan to be stale after a link target appeared, got %v", d)
	}
	h.mustExec(`CALL delphi.reconcile('pilot.vault_file')`)
	h.waitConverged("pilot.vault_file", "orion-notes", 30*time.Second)
}
