package config

import "testing"

func TestLoadWorkerConcurrencyAndBatchDefaultsAndClamping(t *testing.T) {
	t.Setenv("DELPHI_WORKER_CONCURRENCY", "")
	t.Setenv("DELPHI_WORKER_EMBED_BATCH_JOBS", "")
	cfg := LoadFromEnv()
	if cfg.WorkerConcurrency != 2 {
		t.Fatalf("expected default WorkerConcurrency=2, got %d", cfg.WorkerConcurrency)
	}
	if cfg.WorkerEmbedBatchJobs != 16 {
		t.Fatalf("expected default WorkerEmbedBatchJobs=16, got %d", cfg.WorkerEmbedBatchJobs)
	}

	t.Setenv("DELPHI_WORKER_CONCURRENCY", "0")
	t.Setenv("DELPHI_WORKER_EMBED_BATCH_JOBS", "999")
	cfg = LoadFromEnv()
	if cfg.WorkerConcurrency != 1 {
		t.Fatalf("expected clamped min WorkerConcurrency=1, got %d", cfg.WorkerConcurrency)
	}
	if cfg.WorkerEmbedBatchJobs != 64 {
		t.Fatalf("expected clamped max WorkerEmbedBatchJobs=64, got %d", cfg.WorkerEmbedBatchJobs)
	}

	t.Setenv("DELPHI_WORKER_CONCURRENCY", "4")
	t.Setenv("DELPHI_WORKER_EMBED_BATCH_JOBS", "24")
	cfg = LoadFromEnv()
	if cfg.WorkerConcurrency != 4 || cfg.WorkerEmbedBatchJobs != 24 {
		t.Fatalf("unexpected parsed values: concurrency=%d batch=%d", cfg.WorkerConcurrency, cfg.WorkerEmbedBatchJobs)
	}
}
