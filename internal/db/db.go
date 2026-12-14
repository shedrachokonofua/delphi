package db

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	pgxvec "github.com/pgvector/pgvector-go/pgx"
	sqlschema "github.com/shedrachokonofua/delphi/sql"
)

type freshnessCacheEntry struct {
	pendingEmbedJobs   int
	generationCoverage float64
	expiresAt          time.Time
}

// Store wraps pgxpool and serializes partition DDL lifecycle operations cleanly.
type Store struct {
	Pool          *pgxpool.Pool
	ddlMu         sync.Mutex
	freshMu       sync.RWMutex
	freshCache    map[string]freshnessCacheEntry
	genModelMu    sync.RWMutex
	genModelCache map[int64]string
}

// Open bootstraps extensions/schema if needed and returns a pgxpool with pgvector types registered.
func Open(ctx context.Context, dsn string, maxConns int32) (*Store, error) {
	if maxConns <= 0 {
		maxConns = 8
	}
	// First ensure extensions and initial schema exist so pgvector OIDs can be registered on connect.
	bootCfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	bootCfg.MaxConns = 2
	bootPool, err := pgxpool.NewWithConfig(ctx, bootCfg)
	if err != nil {
		return nil, fmt.Errorf("open bootstrap pool: %w", err)
	}
	if err := applyMigrations(ctx, bootPool); err != nil {
		bootPool.Close()
		return nil, fmt.Errorf("apply migrations: %w", err)
	}
	bootPool.Close()

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	cfg.MaxConns = maxConns
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		return pgxvec.RegisterTypes(ctx, conn)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping db: %w", err)
	}
	return &Store{
		Pool:          pool,
		freshCache:    map[string]freshnessCacheEntry{},
		genModelCache: map[int64]string{},
	}, nil
}

func (s *Store) Close() {
	if s != nil && s.Pool != nil {
		s.Pool.Close()
	}
}

func applyMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	var exists bool
	if err := pool.QueryRow(ctx, `SELECT to_regclass('public.collections') IS NOT NULL`).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		if _, err := pool.Exec(ctx, sqlschema.InitSQL); err != nil {
			return fmt.Errorf("0001_init.sql: %w", err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0001_init') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m2 bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0002_full_platform')`).Scan(&m2); err != nil {
		return err
	}
	if !m2 {
		if _, err := pool.Exec(ctx, sqlschema.Migration0002SQL); err != nil {
			return fmt.Errorf("0002_full_platform.sql: %w", err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0002_full_platform') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m3 bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0003_parallel_writes')`).Scan(&m3); err != nil {
		return err
	}
	if !m3 {
		if _, err := pool.Exec(ctx, sqlschema.Migration0003SQL); err != nil {
			return fmt.Errorf("0003_parallel_writes.sql: %w", err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0003_parallel_writes') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	return nil
}
