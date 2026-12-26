package worker

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shedrachokonofua/delphi/internal/db"
)

func TestLiteLLMEmbedderSubBatchingAndTruncation(t *testing.T) {
	var callSizes []int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Model string   `json:"model"`
			Input []string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode: %v", err)
		}
		callSizes = append(callSizes, len(req.Input))
		totalChars := 0
		data := make([]map[string]any, len(req.Input))
		for i, s := range req.Input {
			if len(s) > embedSingleMaxChars {
				t.Errorf("input %d exceeded single char cap: %d > %d", i, len(s), embedSingleMaxChars)
			}
			totalChars += len(s)
			data[i] = map[string]any{"index": i, "embedding": []float32{float32(len(s)), 1.0}}
		}
		if len(req.Input) > 1 && totalChars > embedSubBatchMaxChars {
			t.Errorf("sub-batch exceeded char budget: %d > %d", totalChars, embedSubBatchMaxChars)
		}
		if len(req.Input) > embedSubBatchMaxItems {
			t.Errorf("sub-batch exceeded item cap: %d > %d", len(req.Input), embedSubBatchMaxItems)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer srv.Close()

	emb := NewLiteLLMEmbedder(srv.URL, "test-key")
	inputs := make([]string, 25)
	for i := range inputs {
		if i == 0 {
			inputs[i] = strings.Repeat("x", 30000) // triggers truncation to 24000
		} else {
			inputs[i] = strings.Repeat("a", 5000)
		}
	}

	vecs, err := emb.Embed(context.Background(), "aether/qwen3-embedding:0.6b", inputs)
	if err != nil {
		t.Fatalf("Embed failed: %v", err)
	}
	if len(vecs) != len(inputs) {
		t.Fatalf("expected %d vectors, got %d", len(inputs), len(vecs))
	}
	if vecs[0][0] != float32(embedSingleMaxChars) {
		t.Fatalf("expected first input truncated to %d, got %v", embedSingleMaxChars, vecs[0][0])
	}
	if len(callSizes) < 4 {
		t.Fatalf("expected sub-batching into >=4 calls, got %v", callSizes)
	}
}

func TestLiteLLMEmbedderContextWindowSplitAndTruncateFallback(t *testing.T) {
	// Simulate llama-server rejecting any batch whose total token proxy (chars) > 6000.
	const mockCtxChars = 6000
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var req struct {
			Model string   `json:"model"`
			Input []string `json:"input"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode: %v", err)
		}
		total := 0
		for _, s := range req.Input {
			total += len(s)
		}
		if total > mockCtxChars {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"code":400,"message":"request exceeds the available context size (8192 tokens)","type":"exceed_context_size_error"}}`))
			return
		}
		data := make([]map[string]any, len(req.Input))
		for i, s := range req.Input {
			data[i] = map[string]any{"index": i, "embedding": []float32{float32(len(s)), 1.0}}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer srv.Close()

	emb := NewLiteLLMEmbedder(srv.URL, "test-key")
	// 3 normal items (3000 chars each: sum > 6000 -> forces split) + 1 giant item (14000 chars -> forces halving to 3500)
	inputs := []string{
		strings.Repeat("a", 3000),
		strings.Repeat("b", 3000),
		strings.Repeat("c", 3000),
		strings.Repeat("z", 14000),
	}
	vecs, err := emb.Embed(context.Background(), "aether/wemm-embedding-omni-9b", inputs)
	if err != nil {
		t.Fatalf("expected fallback to succeed, got: %v", err)
	}
	if len(vecs) != len(inputs) {
		t.Fatalf("expected %d vectors, got %d", len(inputs), len(vecs))
	}
	for i := 0; i < 3; i++ {
		if vecs[i][0] != 3000 {
			t.Fatalf("expected normal item %d length 3000 preserved, got %v", i, vecs[i][0])
		}
	}
	if vecs[3][0] > mockCtxChars || vecs[3][0] < embedMinTruncateChars {
		t.Fatalf("expected giant item truncated into [%d, %d], got %v", embedMinTruncateChars, mockCtxChars, vecs[3][0])
	}
	if calls < 5 {
		t.Fatalf("expected recursive split+truncate retries, got only %d calls", calls)
	}
}

func TestLiteLLMEmbedderDirectBypassAndBase64(t *testing.T) {
	var litellmCalls, directCalls int
	var gotModel, gotFormat, gotAuth string
	var gotBatch int

	encodeF32 := func(vals ...float32) string {
		buf := make([]byte, len(vals)*4)
		for i, v := range vals {
			binary.LittleEndian.PutUint32(buf[i*4:], math.Float32bits(v))
		}
		return base64.StdEncoding.EncodeToString(buf)
	}

	litellmSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		litellmCalls++
		var req struct {
			Input []any `json:"input"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		data := make([]map[string]any, len(req.Input))
		for i := range req.Input {
			data[i] = map[string]any{"index": i, "embedding": []float32{9, 9}}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer litellmSrv.Close()

	directSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		directCalls++
		gotAuth = r.Header.Get("Authorization")
		var req struct {
			Model          string   `json:"model"`
			Input          []string `json:"input"`
			EncodingFormat string   `json:"encoding_format"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode: %v", err)
		}
		gotModel = req.Model
		gotFormat = req.EncodingFormat
		gotBatch = len(req.Input)
		data := make([]map[string]any, len(req.Input))
		for i := range req.Input {
			data[i] = map[string]any{"index": i, "embedding": encodeF32(float32(i+1), 0.5)}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	}))
	defer directSrv.Close()

	emb := NewLiteLLMEmbedder(litellmSrv.URL, "secret-key")
	emb.DirectBaseURL = directSrv.URL
	emb.DirectModels = map[string]string{"aether/qwen3-embedding-0.6b": "qwen3-embedding-0.6b"}
	emb.EncodingFormat = "base64"

	inputs := make([]string, 24)
	for i := range inputs {
		inputs[i] = "short doc chunk"
	}
	vecs, err := emb.Embed(context.Background(), "aether/qwen3-embedding-0.6b", inputs)
	if err != nil {
		t.Fatalf("direct Embed failed: %v", err)
	}
	if directCalls != 1 || litellmCalls != 0 {
		t.Fatalf("expected 1 direct call & 0 litellm calls, got direct=%d litellm=%d", directCalls, litellmCalls)
	}
	if gotModel != "qwen3-embedding-0.6b" || gotFormat != "base64" || gotAuth != "" || gotBatch != 24 {
		t.Fatalf("unexpected direct req: model=%q fmt=%q auth=%q batch=%d", gotModel, gotFormat, gotAuth, gotBatch)
	}
	if len(vecs) != 24 || vecs[0][0] != 1.0 || vecs[23][0] != 24.0 || vecs[0][1] != 0.5 {
		t.Fatalf("unexpected decoded vectors: len=%d v0=%v v23=%v", len(vecs), vecs[0], vecs[23])
	}

	// Multimodal MUST stay on LiteLLM even if model matches DirectModels.
	mmVecs, err := emb.EmbedMultimodal(context.Background(), "aether/qwen3-embedding-0.6b", []EmbedInput{{Text: "hi", ImageDataURI: "data:image/png;base64,AA=="}})
	if err != nil {
		t.Fatalf("mm Embed failed: %v", err)
	}
	if litellmCalls != 1 || directCalls != 1 || mmVecs[0][0] != 9 {
		t.Fatalf("expected multimodal routed to LiteLLM, got litellm=%d direct=%d vec=%v", litellmCalls, directCalls, mmVecs[0])
	}
}

type stubEvalExec struct {
	fn func(ctx context.Context, runID uuid.UUID) error
}

func (s stubEvalExec) ExecuteEvalRun(ctx context.Context, runID uuid.UUID) error {
	return s.fn(ctx, runID)
}

func startLocalPG18(t *testing.T) string {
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
	sockDir, err := os.MkdirTemp("/tmp", "delphi-pg-")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(sockDir, 0o700); err != nil {
		_ = os.RemoveAll(sockDir)
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	if out, err := exec.Command(initdbBin, "-D", dataDir, "-A", "trust", "-U", "delphi", "--no-locale", "-E", "UTF8").CombinedOutput(); err != nil {
		t.Fatalf("initdb: %v\n%s", err, string(out))
	}
	pgCmd := exec.Command(pgBin, "-D", dataDir, "-k", sockDir, "-h", "", "-c", "fsync=off", "-c", "synchronous_commit=off", "-c", "max_connections=32")
	logPath := filepath.Join(tmpDir, "postgres.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	pgCmd.Stdout, pgCmd.Stderr = logFile, logFile
	if err := pgCmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- pgCmd.Wait(); _ = logFile.Close() }()
	t.Cleanup(func() {
		_ = pgCmd.Process.Signal(os.Interrupt)
		select {
		case <-exited:
		case <-time.After(5 * time.Second):
			_ = pgCmd.Process.Kill()
			<-exited
		}
	})
	dsn := fmt.Sprintf("postgres://delphi@localhost/postgres?host=%s&sslmode=disable", url.QueryEscape(sockDir))
	ctx := context.Background()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-exited:
			exited <- err
			out, _ := os.ReadFile(logPath)
			t.Fatalf("ephemeral postgres exited during startup: %v\n%s", err, out)
		default:
		}
		p, err := pgxpool.New(ctx, dsn)
		if err == nil {
			if p.Ping(ctx) == nil {
				p.Close()
				return dsn
			}
			p.Close()
		}
		time.Sleep(100 * time.Millisecond)
	}
	out, _ := os.ReadFile(logPath)
	t.Fatalf("ephemeral postgres did not start within 60s\n%s", out)
	return ""
}

func readRollbackCount(t *testing.T, ctx context.Context, pool *pgxpool.Pool) int64 {
	t.Helper()
	if _, err := pool.Exec(ctx, `SELECT pg_stat_force_next_flush()`); err != nil {
		t.Fatalf("pg_stat_force_next_flush: %v", err)
	}
	if _, err := pool.Exec(ctx, `SELECT pg_stat_clear_snapshot()`); err != nil {
		t.Fatalf("pg_stat_clear_snapshot: %v", err)
	}
	var rb int64
	if err := pool.QueryRow(ctx, `SELECT xact_rollback FROM pg_stat_database WHERE datname = current_database()`).Scan(&rb); err != nil {
		t.Fatalf("query xact_rollback: %v", err)
	}
	return rb
}

func TestProcessOneIdlePollNoRollbackAndLeaseLifecycle(t *testing.T) {
	dsn := startLocalPG18(t)
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.MaxConns = 1
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("open pool: %v", err)
	}
	t.Cleanup(pool.Close)

	if _, err := pool.Exec(ctx, `
		CREATE TABLE collections (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, name TEXT NOT NULL UNIQUE);
		CREATE TABLE embedding_generations (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, litellm_model TEXT NOT NULL);
		CREATE TABLE jobs (
			id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
			priority       SMALLINT NOT NULL DEFAULT 1,
			job_kind       TEXT NOT NULL CHECK (job_kind IN ('embed', 'tag', 'eval', 'enrich', 'ltr_train', 'reindex_fields')),
			dedupe_key     TEXT NOT NULL UNIQUE,
			collection_id  INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
			generation_id  BIGINT,
			record_id      BIGINT,
			epoch_seq      BIGINT,
			record_version BIGINT,
			payload        JSONB NOT NULL DEFAULT '{}'::jsonb,
			status         TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'processing', 'failed')),
			lease_token    UUID,
			lease_until    TIMESTAMPTZ,
			attempts       INT NOT NULL DEFAULT 0,
			last_error     TEXT NOT NULL DEFAULT '',
			available_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
			created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
		);
		INSERT INTO collections (name) VALUES ('test.col');
	`); err != nil {
		t.Fatalf("bootstrap schema: %v", err)
	}

	var colID int
	if err := pool.QueryRow(ctx, `SELECT id FROM collections WHERE name = 'test.col'`).Scan(&colID); err != nil {
		t.Fatalf("lookup colID: %v", err)
	}

	runID := uuid.New()
	var evalSawStatus string
	var evalSawAttempts int
	var evalSawToken *uuid.UUID
	w := New(&db.Store{Pool: pool}, NewScheduler(nil), 500*time.Millisecond, nil)
	w.EvalExec = stubEvalExec{fn: func(ctx context.Context, got uuid.UUID) error {
		if got != runID {
			t.Errorf("unexpected runID: %s != %s", got, runID)
		}
		// Verify the claim autocommitted and released the DB connection before running the job.
		return pool.QueryRow(ctx, `SELECT status, attempts, lease_token FROM jobs WHERE job_kind = 'eval'`).
			Scan(&evalSawStatus, &evalSawAttempts, &evalSawToken)
	}}

	// 1. Idle polls must never trigger PostgreSQL rollbacks.
	beforeRB := readRollbackCount(t, ctx, pool)
	for i := 0; i < 25; i++ {
		worked, err := w.ProcessOne(ctx)
		if err != nil {
			t.Fatalf("idle poll %d err: %v", i, err)
		}
		if worked {
			t.Fatalf("idle poll %d unexpectedly claimed work", i)
		}
	}
	afterRB := readRollbackCount(t, ctx, pool)
	if afterRB != beforeRB {
		t.Fatalf("expected 0 rollbacks across 25 idle polls, got delta=%d (before=%d after=%d)", afterRB-beforeRB, beforeRB, afterRB)
	}

	// 2. Non-embed job claim commits atomically before executor runs (even with MaxConns=1).
	payload, _ := json.Marshal(map[string]string{"run_id": runID.String()})
	if _, err := pool.Exec(ctx, `
		INSERT INTO jobs (job_kind, dedupe_key, collection_id, payload)
		VALUES ('eval', 'eval:1', $1, $2::jsonb)`, colID, payload); err != nil {
		t.Fatalf("insert eval job: %v", err)
	}
	worked, err := w.ProcessOne(ctx)
	if err != nil || !worked {
		t.Fatalf("eval ProcessOne worked=%v err=%v", worked, err)
	}
	if evalSawStatus != "processing" || evalSawAttempts != 1 || evalSawToken == nil {
		t.Fatalf("eval job not committed before execution: status=%q attempts=%d token=%v", evalSawStatus, evalSawAttempts, evalSawToken)
	}
	var remaining int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs`).Scan(&remaining); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if remaining != 0 {
		t.Fatalf("expected eval job deleted, got %d rows", remaining)
	}

	// 3. Malformed embed job (nil generation_id/record_id) is deleted cleanly.
	if _, err := pool.Exec(ctx, `
		INSERT INTO jobs (job_kind, dedupe_key, collection_id)
		VALUES ('embed', 'embed:malformed', $1)`, colID); err != nil {
		t.Fatalf("insert malformed embed job: %v", err)
	}
	worked, err = w.ProcessOne(ctx)
	if err != nil || !worked {
		t.Fatalf("malformed embed ProcessOne worked=%v err=%v", worked, err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM jobs`).Scan(&remaining); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if remaining != 0 {
		t.Fatalf("expected malformed embed job deleted, got %d rows", remaining)
	}

	// 4. Phase 1b error after claiming an embed job must release the lease with backoff instead of stranding it.
	if _, err := pool.Exec(ctx, `
		INSERT INTO jobs (job_kind, dedupe_key, collection_id, generation_id, record_id)
		VALUES ('embed', 'embed:missing-gen', $1, 999999, 1)`, colID); err != nil {
		t.Fatalf("insert embed job: %v", err)
	}
	worked, err = w.ProcessOne(ctx)
	if !worked || err == nil {
		t.Fatalf("expected worked=true and error for missing generation, got worked=%v err=%v", worked, err)
	}
	var status, lastErr string
	var attempts int
	var leaseTok *uuid.UUID
	var leaseUntil *time.Time
	var backedOff bool
	if err := pool.QueryRow(ctx, `
		SELECT status, attempts, lease_token, lease_until, last_error, available_at > now()
		FROM jobs WHERE dedupe_key = 'embed:missing-gen'`).
		Scan(&status, &attempts, &leaseTok, &leaseUntil, &lastErr, &backedOff); err != nil {
		t.Fatalf("inspect failed embed job: %v", err)
	}
	if status != "pending" || attempts != 1 || leaseTok != nil || leaseUntil != nil || lastErr == "" || !backedOff {
		t.Fatalf("unexpected released job state: status=%q attempts=%d token=%v until=%v lastErr=%q backedOff=%v",
			status, attempts, leaseTok, leaseUntil, lastErr, backedOff)
	}
}
