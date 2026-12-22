package config

import (
	"testing"
	"time"
)

func TestLoadTTLSweeperDefaultsAndOverrides(t *testing.T) {
	t.Setenv("DELPHI_TTL_SWEEP_INTERVAL", "")
	t.Setenv("DELPHI_TTL_SWEEP_BATCH_SIZE", "")
	cfg := LoadFromEnv()
	if cfg.TTLSweepInterval != 15*time.Minute {
		t.Fatalf("expected default TTLSweepInterval=15m, got %v", cfg.TTLSweepInterval)
	}
	if cfg.TTLSweepBatchSize != 500 {
		t.Fatalf("expected default TTLSweepBatchSize=500, got %d", cfg.TTLSweepBatchSize)
	}

	t.Setenv("DELPHI_TTL_SWEEP_INTERVAL", "0")
	t.Setenv("DELPHI_TTL_SWEEP_BATCH_SIZE", "999999")
	cfg = LoadFromEnv()
	if cfg.TTLSweepInterval != 0 {
		t.Fatalf("expected disabled TTLSweepInterval=0, got %v", cfg.TTLSweepInterval)
	}
	if cfg.TTLSweepBatchSize != 10000 {
		t.Fatalf("expected clamped max TTLSweepBatchSize=10000, got %d", cfg.TTLSweepBatchSize)
	}

	t.Setenv("DELPHI_TTL_SWEEP_INTERVAL", "5m")
	t.Setenv("DELPHI_TTL_SWEEP_BATCH_SIZE", "250")
	cfg = LoadFromEnv()
	if cfg.TTLSweepInterval != 5*time.Minute || cfg.TTLSweepBatchSize != 250 {
		t.Fatalf("unexpected parsed TTL config: interval=%v batch=%d", cfg.TTLSweepInterval, cfg.TTLSweepBatchSize)
	}
}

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
