package db

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	pgxvec "github.com/pgvector/pgvector-go/pgx"
	sqlschema "github.com/shedrachokonofua/delphi/sql"
)

// Store wraps pgxpool and serializes partition DDL lifecycle operations cleanly.
type Store struct {
	Pool *pgxpool.Pool
	// EmbedModel and LiteLLMModel embed every new collection and generation that names no model,
	// whichever path creates it (HTTP or NATS control). Set them once, before use.
	EmbedModel   string
	LiteLLMModel string

	roPool        *pgxpool.Pool
	ddlMu         sync.Mutex
	freshMu       sync.RWMutex
	freshCache    map[string]freshnessCacheEntry
	genModelMu    sync.RWMutex
	genModelCache map[int64]string
	writeSeqMu    sync.RWMutex
	writeSeqCache map[int]*atomic.Int64
}

// ensureDefaultSearchPath pins search_path=public when not explicitly configured in the DSN,
// preventing collisions when extensions such as pg_delphi create a "delphi" schema.
func ensureDefaultSearchPath(cfg *pgxpool.Config) {
	if cfg == nil {
		return
	}
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	if strings.TrimSpace(cfg.ConnConfig.RuntimeParams["search_path"]) == "" {
		cfg.ConnConfig.RuntimeParams["search_path"] = "public"
	}
}

// ensureForceCustomPlan sets plan_cache_mode=force_custom_plan on pool connections so BM25
// pg_textsearch queries avoid generic-plan fallbacks without wrapping every read in a
// BEGIN / SET LOCAL / ROLLBACK transaction.
func ensureForceCustomPlan(cfg *pgxpool.Config) {
	if cfg == nil {
		return
	}
	if cfg.ConnConfig.RuntimeParams == nil {
		cfg.ConnConfig.RuntimeParams = map[string]string{}
	}
	if strings.TrimSpace(cfg.ConnConfig.RuntimeParams["plan_cache_mode"]) == "" {
		cfg.ConnConfig.RuntimeParams["plan_cache_mode"] = "force_custom_plan"
	}
}

// ObserveCollectionWriteSeq monotonically advances the in-memory high-watermark for colID.
func (s *Store) ObserveCollectionWriteSeq(colID int, seq int64) {
	if s == nil || colID <= 0 || seq <= 0 {
		return
	}
	s.writeSeqMu.RLock()
	wm := s.writeSeqCache[colID]
	s.writeSeqMu.RUnlock()
	if wm == nil {
		s.writeSeqMu.Lock()
		if s.writeSeqCache == nil {
			s.writeSeqCache = map[int]*atomic.Int64{}
		}
		wm = s.writeSeqCache[colID]
		if wm == nil {
			wm = &atomic.Int64{}
			s.writeSeqCache[colID] = wm
		}
		s.writeSeqMu.Unlock()
	}
	for {
		cur := wm.Load()
		if seq <= cur {
			return
		}
		if wm.CompareAndSwap(cur, seq) {
			return
		}
	}
}

// CachedCollectionWriteSeq returns the highest write_seq observed locally for colID.
func (s *Store) CachedCollectionWriteSeq(colID int) int64 {
	if s == nil || colID <= 0 {
		return 0
	}
	s.writeSeqMu.RLock()
	wm := s.writeSeqCache[colID]
	s.writeSeqMu.RUnlock()
	if wm == nil {
		return 0
	}
	return wm.Load()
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
	ensureDefaultSearchPath(bootCfg)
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
	ensureDefaultSearchPath(cfg)
	ensureForceCustomPlan(cfg)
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
		writeSeqCache: map[int]*atomic.Int64{},
	}, nil
}

func (s *Store) Close() {
	if s == nil {
		return
	}
	if s.roPool != nil {
		s.roPool.Close()
	}
	if s.Pool != nil {
		s.Pool.Close()
	}
}

// OpenReadOnly configures a dedicated read-only pgxpool (e.g. from DELPHI_READONLY_DATABASE_URL)
// used for analytical SQL queries. Safe to skip when no separate read-only DSN is set.
//
// In HA deployments (e.g. CloudNativePG scaling 1->2 or standby maintenance/switchover),
// the read-only service may temporarily have 0 ready endpoints at pod startup. OpenReadOnly
// only fails on invalid DSN/pool configuration; if the initial ping fails it logs a warning
// and still attaches the pool so pgx connects automatically once the standby is ready.
func (s *Store) OpenReadOnly(ctx context.Context, dsn string, maxConns int32) error {
	if dsn == "" {
		return nil
	}
	if maxConns <= 0 {
		maxConns = 8
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("parse readonly dsn: %w", err)
	}
	cfg.MaxConns = maxConns
	ensureDefaultSearchPath(cfg)
	ensureForceCustomPlan(cfg)
	if cfg.ConnConfig.ConnectTimeout == 0 {
		cfg.ConnConfig.ConnectTimeout = 2 * time.Second
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return fmt.Errorf("open readonly pool: %w", err)
	}
	if s.roPool != nil {
		s.roPool.Close()
	}
	s.roPool = pool

	pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := pool.Ping(pingCtx); err != nil {
		slog.Warn("readonly postgres pool initial ping failed; keeping pool attached for automatic reconnect when standby is ready", "err", err)
	}
	return nil
}

// ReadOnlyPool returns the dedicated read-only pool when configured, otherwise the primary pool.
func (s *Store) ReadOnlyPool() *pgxpool.Pool {
	if s == nil {
		return nil
	}
	if s.roPool != nil {
		return s.roPool
	}
	return s.Pool
}

// DedicatedReadOnlyPool returns the dedicated read-only pool when configured, or nil if using the primary pool.
func (s *Store) DedicatedReadOnlyPool() *pgxpool.Pool {
	if s == nil {
		return nil
	}
	return s.roPool
}

// EnsureReadOnlyRoleGrants idempotently configures least-privilege SELECT grants for delphi_readonly
// when that PostgreSQL role exists, serialized under the cluster migration advisory lock.
func (s *Store) EnsureReadOnlyRoleGrants(ctx context.Context) error {
	conn, err := s.Pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire grant conn: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(hashtext('delphi_migrations'))`); err != nil {
		return fmt.Errorf("acquire migration advisory lock: %w", err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, _ = conn.Exec(unlockCtx, `SELECT pg_advisory_unlock(hashtext('delphi_migrations'))`)
	}()
	return ensureReadOnlyRoleGrants(ctx, conn)
}

func applyMigrations(ctx context.Context, pool *pgxpool.Pool) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire migration conn: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(hashtext('delphi_migrations'))`); err != nil {
		return fmt.Errorf("acquire migration advisory lock: %w", err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, _ = conn.Exec(unlockCtx, `SELECT pg_advisory_unlock(hashtext('delphi_migrations'))`)
	}()

	var exists bool
	if err := conn.QueryRow(ctx, `SELECT to_regclass('public.collections') IS NOT NULL`).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		if _, err := conn.Exec(ctx, sqlschema.InitSQL); err != nil {
			return fmt.Errorf("0001_init.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0001_init') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m2 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0002_full_platform')`).Scan(&m2); err != nil {
		return err
	}
	if !m2 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0002SQL); err != nil {
			return fmt.Errorf("0002_full_platform.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0002_full_platform') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m3 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0003_parallel_writes')`).Scan(&m3); err != nil {
		return err
	}
	if !m3 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0003SQL); err != nil {
			return fmt.Errorf("0003_parallel_writes.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0003_parallel_writes') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m4 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0004_authz_and_sql')`).Scan(&m4); err != nil {
		return err
	}
	if !m4 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0004SQL); err != nil {
			return fmt.Errorf("0004_authz_and_sql.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0004_authz_and_sql') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m5 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0005_five_pillars')`).Scan(&m5); err != nil {
		return err
	}
	if !m5 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0005SQL); err != nil {
			return fmt.Errorf("0005_five_pillars.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0005_five_pillars') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m6 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0006_fuzzy_field_terms')`).Scan(&m6); err != nil {
		return err
	}
	if !m6 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0006SQL); err != nil {
			return fmt.Errorf("0006_fuzzy_field_terms.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0006_fuzzy_field_terms') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m7 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0007_pg_delphi')`).Scan(&m7); err != nil {
		return err
	}
	if !m7 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0007SQL); err != nil {
			return fmt.Errorf("0007_pg_delphi.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0007_pg_delphi') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m8 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0008_improvements')`).Scan(&m8); err != nil {
		return err
	}
	if !m8 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0008SQL); err != nil {
			return fmt.Errorf("0008_improvements.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0008_improvements') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m9 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0009_context_facets_analytics_reindex')`).Scan(&m9); err != nil {
		return err
	}
	if !m9 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0009SQL); err != nil {
			return fmt.Errorf("0009_context_facets_analytics_reindex.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0009_context_facets_analytics_reindex') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m10 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0010_filter_tokens')`).Scan(&m10); err != nil {
		return err
	}
	if !m10 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0010SQL); err != nil {
			return fmt.Errorf("0010_filter_tokens.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0010_filter_tokens') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m11 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0011_vector_filter_tokens')`).Scan(&m11); err != nil {
		return err
	}
	if !m11 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0011SQL); err != nil {
			return fmt.Errorf("0011_vector_filter_tokens.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0011_vector_filter_tokens') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m12 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0012_record_vectors')`).Scan(&m12); err != nil {
		return err
	}
	if !m12 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0012SQL); err != nil {
			return fmt.Errorf("0012_record_vectors.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0012_record_vectors') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m13 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0013_passage_chunk_id_unique')`).Scan(&m13); err != nil {
		return err
	}
	if !m13 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0013SQL); err != nil {
			return fmt.Errorf("0013_passage_chunk_id_unique.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0013_passage_chunk_id_unique') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m14 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0014_feedback_dimensions')`).Scan(&m14); err != nil {
		return err
	}
	if !m14 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0014SQL); err != nil {
			return fmt.Errorf("0014_feedback_dimensions.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0014_feedback_dimensions') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m15 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0015_change_feed')`).Scan(&m15); err != nil {
		return err
	}
	if !m15 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0015SQL); err != nil {
			return fmt.Errorf("0015_change_feed.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0015_change_feed') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m16 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0016_graph_evidence')`).Scan(&m16); err != nil {
		return err
	}
	if !m16 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0016SQL); err != nil {
			return fmt.Errorf("0016_graph_evidence.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0016_graph_evidence') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m17 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0017_tagger_backfill')`).Scan(&m17); err != nil {
		return err
	}
	if !m17 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0017SQL); err != nil {
			return fmt.Errorf("0017_tagger_backfill.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0017_tagger_backfill') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m18 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0018_change_feed_txid')`).Scan(&m18); err != nil {
		return err
	}
	if !m18 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0018SQL); err != nil {
			return fmt.Errorf("0018_change_feed_txid.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0018_change_feed_txid') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m19 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0019_final_fixes')`).Scan(&m19); err != nil {
		return err
	}
	if !m19 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0019SQL); err != nil {
			return fmt.Errorf("0019_final_fixes.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0019_final_fixes') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	var m20 bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = '0020_graph_weight_indexes')`).Scan(&m20); err != nil {
		return err
	}
	if !m20 {
		if _, err := conn.Exec(ctx, sqlschema.Migration0020SQL); err != nil {
			return fmt.Errorf("0020_graph_weight_indexes.sql: %w", err)
		}
		if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations(version) VALUES ('0020_graph_weight_indexes') ON CONFLICT DO NOTHING`); err != nil {
			return err
		}
	}
	if err := ensureReadOnlyRoleGrants(ctx, conn); err != nil {
		return fmt.Errorf("ensure delphi_readonly grants: %w", err)
	}
	return nil
}

func ensureReadOnlyRoleGrants(ctx context.Context, conn *pgxpool.Conn) error {
	var roleExists bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'delphi_readonly')`).Scan(&roleExists); err != nil {
		return err
	}
	if !roleExists {
		return nil
	}
	var curUser string
	if err := conn.QueryRow(ctx, `SELECT current_user`).Scan(&curUser); err != nil {
		return fmt.Errorf("query current_user: %w", err)
	}
	stmts := []string{
		`GRANT USAGE ON SCHEMA public TO delphi_readonly`,
		// Grant SELECT only on public tables owned by current_user so shared
		// superuser extension tables in public (e.g. pg_track_settings_*,
		// lock_tree_*, ttl_index_table) do not fail startup with SQLSTATE 42501.
		`DO $$
DECLARE r record;
BEGIN
  FOR r IN
    SELECT tablename
    FROM pg_tables
    WHERE schemaname = 'public'
      AND tableowner = current_user
      AND tablename NOT IN ('collection_grants', 'namespace_grants', 'jobs', 'search_feature_logs', 'collection_ingest_status', 'search_query_logs', 'field_reindex_runs', 'change_events', 'tagger_backfill_runs')
  LOOP
    EXECUTE format('GRANT SELECT ON TABLE public.%I TO delphi_readonly', r.tablename);
  END LOOP;
END $$`,
		`REVOKE SELECT ON collection_grants, namespace_grants, jobs, search_feature_logs, collection_ingest_status, search_query_logs, field_reindex_runs, change_events, tagger_backfill_runs FROM delphi_readonly`,
		fmt.Sprintf(`ALTER DEFAULT PRIVILEGES FOR ROLE %s IN SCHEMA public GRANT SELECT ON TABLES TO delphi_readonly`, pgx.Identifier{curUser}.Sanitize()),
	}
	for _, stmt := range stmts {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("readonly grant [%s]: %w", stmt, err)
		}
	}
	return nil
}

func grantReadOnlyOnTablesTx(ctx context.Context, tx pgx.Tx, tables ...string) error {
	if len(tables) == 0 {
		return nil
	}
	var roleExists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'delphi_readonly')`).Scan(&roleExists); err != nil {
		return err
	}
	if !roleExists {
		return nil
	}
	sanitized := make([]string, 0, len(tables))
	for _, tbl := range tables {
		var exists bool
		qual := "public." + tbl
		if err := tx.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, qual).Scan(&exists); err != nil {
			return err
		}
		if exists {
			sanitized = append(sanitized, pgx.Identifier{"public", tbl}.Sanitize())
		}
	}
	if len(sanitized) == 0 {
		return nil
	}
	stmt := fmt.Sprintf(`GRANT SELECT ON %s TO delphi_readonly`, strings.Join(sanitized, ", "))
	if _, err := tx.Exec(ctx, stmt); err != nil {
		return fmt.Errorf("grant readonly on partitions: %w", err)
	}
	return nil
}
