package db

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func startLocalPG18(t *testing.T) (string, string) {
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
	sockDir := filepath.Join(tmpDir, "sock")
	if err := os.MkdirAll(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(initdbBin, "-D", dataDir, "-A", "trust", "-U", "delphi", "--no-locale", "-E", "UTF8").CombinedOutput(); err != nil {
		t.Fatalf("initdb: %v\n%s", err, string(out))
	}
	pgCmd := exec.Command(pgBin, "-D", dataDir, "-k", sockDir, "-h", "", "-c", "fsync=off", "-c", "synchronous_commit=off", "-c", "max_connections=64")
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
	// Under -race, with every package's tests starting at once, a CI runner can take well over 10 s.
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-exited:
			exited <- err // for the cleanup
			out, _ := os.ReadFile(logPath)
			t.Fatalf("ephemeral postgres exited during startup: %v\n%s", err, out)
		default:
		}
		p, err := pgxpool.New(ctx, dsn)
		if err == nil {
			if p.Ping(ctx) == nil {
				p.Close()
				return dsn, sockDir
			}
			p.Close()
		}
		time.Sleep(100 * time.Millisecond)
	}
	out, _ := os.ReadFile(logPath)
	t.Fatalf("ephemeral postgres did not start within 60s\n%s", out)
	return "", ""
}

func bootstrapCoreSchemaNoExtensions(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	_, err := pool.Exec(ctx, `
CREATE TABLE schema_migrations (
  version TEXT PRIMARY KEY,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO schema_migrations(version) VALUES ('0001_init') ON CONFLICT DO NOTHING;

CREATE TABLE collections (
  id                 INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  name               TEXT NOT NULL UNIQUE,
  trust_domain       TEXT NOT NULL DEFAULT 'personal',
  description        TEXT NOT NULL DEFAULT '',
  egress_allowed     BOOLEAN NOT NULL DEFAULT false,
  valid_time_default TEXT NOT NULL DEFAULT 'all',
  source_epoch       TEXT NOT NULL DEFAULT 'epoch-1',
  epoch_seq          BIGINT NOT NULL DEFAULT 1,
  write_seq          BIGINT NOT NULL DEFAULT 0,
  last_reconciled_at TIMESTAMPTZ,
  field_schema       JSONB NOT NULL DEFAULT '{}'::jsonb,
  profiles           JSONB NOT NULL DEFAULT '{}'::jsonb,
  profile_version    INT NOT NULL DEFAULT 1,
  active_generation  BIGINT,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE reconcile_sessions (
  id                 UUID PRIMARY KEY,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  epoch_seq          BIGINT NOT NULL,
  start_write_seq    BIGINT NOT NULL,
  last_external_id   TEXT,
  last_page_seq      INT NOT NULL DEFAULT 0,
  max_delete_pct     SMALLINT NOT NULL DEFAULT 20,
  status             TEXT NOT NULL CHECK (status IN ('open', 'committed', 'aborted', 'expired')),
  received_count     BIGINT NOT NULL DEFAULT 0,
  pending_deletes    BIGINT NOT NULL DEFAULT 0,
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  expires_at         TIMESTAMPTZ NOT NULL
);

CREATE TABLE collection_grants (
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  issuer             TEXT NOT NULL,
  principal_type     TEXT NOT NULL CHECK (principal_type IN ('subject', 'role')),
  principal_value    TEXT NOT NULL,
  permission         TEXT NOT NULL CHECK (permission IN ('read', 'write', 'admin')),
  PRIMARY KEY (collection_id, issuer, principal_type, principal_value, permission)
);

CREATE TABLE embedding_generations (
  id                 BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  collection_id      INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  embed_model        TEXT NOT NULL,
  litellm_model      TEXT NOT NULL,
  dimensions         INT NOT NULL DEFAULT 1024,
  chunker_version    TEXT NOT NULL DEFAULT 'v1',
  status             TEXT NOT NULL DEFAULT 'active',
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE records (
  collection_id      INT NOT NULL,
  id                 BIGINT GENERATED ALWAYS AS IDENTITY,
  external_id        TEXT NOT NULL,
  parent_external_id TEXT,
  epoch_seq          BIGINT NOT NULL DEFAULT 1,
  version            BIGINT NOT NULL DEFAULT 1,
  write_seq          BIGINT NOT NULL DEFAULT 1,
  content_hash       TEXT NOT NULL DEFAULT 'h',
  meta_hash          TEXT NOT NULL DEFAULT 'm',
  deleted            BOOLEAN NOT NULL DEFAULT false,
  skip_embedding     BOOLEAN NOT NULL DEFAULT false,
  current_set_id     BIGINT,
  valid_from         TIMESTAMPTZ,
  valid_until        TIMESTAMPTZ,
  group_key          TEXT,
  occurred_at        TIMESTAMPTZ,
  slot_k1            TEXT,
  slot_k2            TEXT,
  slot_k3            TEXT,
  slot_k4            TEXT,
  slot_b1            BOOLEAN,
  slot_b2            BOOLEAN,
  slot_i1            BIGINT,
  slot_i2            BIGINT,
  actor_label        TEXT,
  tags               TEXT[] NOT NULL DEFAULT '{}',
  fields             JSONB NOT NULL DEFAULT '{}'::jsonb,
  derived            JSONB NOT NULL DEFAULT '{}'::jsonb,
  media              JSONB NOT NULL DEFAULT '[]'::jsonb,
  title              TEXT,
  body               TEXT,
  updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (collection_id, id),
  UNIQUE (collection_id, external_id)
) PARTITION BY LIST (collection_id);

CREATE TABLE passage_sets (
  collection_id INT NOT NULL,
  id BIGINT GENERATED ALWAYS AS IDENTITY,
  record_id BIGINT NOT NULL,
  PRIMARY KEY (collection_id, id)
) PARTITION BY LIST (collection_id);

CREATE TABLE passages (
  collection_id INT NOT NULL,
  id BIGINT GENERATED ALWAYS AS IDENTITY,
  set_id BIGINT NOT NULL,
  record_id BIGINT NOT NULL,
  chunk_index INT NOT NULL DEFAULT 0,
  chunk_id TEXT NOT NULL DEFAULT 'c0',
  chunk_input_hash TEXT NOT NULL DEFAULT '',
  token_count INT NOT NULL DEFAULT 10,
  chunk_text TEXT NOT NULL DEFAULT '',
  provenance JSONB NOT NULL DEFAULT '{}'::jsonb,
  PRIMARY KEY (collection_id, id)
) PARTITION BY LIST (collection_id);

CREATE TABLE passage_bits (
  generation_id BIGINT NOT NULL,
  passage_id BIGINT NOT NULL,
  record_id BIGINT NOT NULL,
  bits TEXT,
  group_key TEXT,
  occurred_at TIMESTAMPTZ,
  valid_from TIMESTAMPTZ,
  valid_until TIMESTAMPTZ,
  slot_k1 TEXT,
  slot_k2 TEXT,
  slot_b1 BOOLEAN,
  tags TEXT[] NOT NULL DEFAULT '{}',
  PRIMARY KEY (generation_id, passage_id)
) PARTITION BY LIST (generation_id);

CREATE TABLE passage_vectors (
  generation_id BIGINT NOT NULL,
  passage_id BIGINT NOT NULL,
  chunk_input_hash TEXT NOT NULL DEFAULT '',
  embedding TEXT,
  PRIMARY KEY (generation_id, passage_id)
) PARTITION BY LIST (generation_id);

CREATE TABLE record_links (
  src_collection_id  INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  src_external_id    TEXT NOT NULL,
  dst_collection_id  INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  dst_external_id    TEXT NOT NULL,
  relation           TEXT NOT NULL,
  weight             REAL NOT NULL DEFAULT 1.0,
  provenance         TEXT NOT NULL DEFAULT 'source',
  created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (src_collection_id, src_external_id, dst_collection_id, dst_external_id, relation)
);

CREATE TABLE jobs (
  id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  priority       INT NOT NULL DEFAULT 1,
  job_kind       TEXT NOT NULL DEFAULT 'embed',
  dedupe_key     TEXT NOT NULL UNIQUE,
  collection_id  INT NOT NULL REFERENCES collections(id) ON DELETE CASCADE,
  generation_id  BIGINT,
  record_id      BIGINT,
  epoch_seq      BIGINT,
  record_version BIGINT,
  payload        JSONB NOT NULL DEFAULT '{}'::jsonb,
  status         TEXT NOT NULL DEFAULT 'pending',
  attempts       INT NOT NULL DEFAULT 0,
  available_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  lease_token    UUID,
  lease_until    TIMESTAMPTZ,
  last_error     TEXT,
  created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
`)
	if err != nil {
		t.Fatalf("bootstrap core schema: %v", err)
	}
}

func TestHAMigrationsReadOnlyGrantsAndDDLConcurrency(t *testing.T) {
	dsn, sockDir := startLocalPG18(t)
	ctx := context.Background()

	adminPool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer adminPool.Close()

	bootstrapCoreSchemaNoExtensions(t, ctx, adminPool)

	// Create the least-privilege delphi_readonly role before running migrations.
	if _, err := adminPool.Exec(ctx, `CREATE ROLE delphi_readonly LOGIN`); err != nil {
		t.Fatalf("create delphi_readonly role: %v", err)
	}

	// 1. Run applyMigrations concurrently from 4 independent connection pools (simulating 4 HA replicas booting simultaneously).
	var migWG sync.WaitGroup
	migErrs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		migWG.Add(1)
		go func() {
			defer migWG.Done()
			p, err := pgxpool.New(ctx, dsn)
			if err != nil {
				migErrs <- err
				return
			}
			defer p.Close()
			if err := applyMigrations(ctx, p); err != nil {
				migErrs <- err
			}
		}()
	}
	migWG.Wait()
	close(migErrs)
	for err := range migErrs {
		t.Fatalf("concurrent applyMigrations failed: %v", err)
	}

	// Verify all migrations recorded cleanly.
	var migCount int
	if err := adminPool.QueryRow(ctx, `SELECT count(*) FROM schema_migrations`).Scan(&migCount); err != nil {
		t.Fatal(err)
	}
	if migCount != 17 {
		t.Fatalf("expected 17 schema_migrations rows, got %d", migCount)
	}

	// Seed a collection + leaf partitions to verify delphi_readonly grants and concurrent DDL.
	var colID int
	if err := adminPool.QueryRow(ctx, `INSERT INTO collections(name, active_generation) VALUES ('ha.demo', 1) RETURNING id`).Scan(&colID); err != nil {
		t.Fatal(err)
	}
	if _, err := adminPool.Exec(ctx, fmt.Sprintf(`
		INSERT INTO embedding_generations(collection_id, embed_model, litellm_model, status) VALUES (%d, 'm', 'm', 'active');
		CREATE TABLE records_c%d PARTITION OF records FOR VALUES IN (%d);
		CREATE TABLE passage_sets_c%d PARTITION OF passage_sets FOR VALUES IN (%d);
		CREATE TABLE passages_c%d PARTITION OF passages FOR VALUES IN (%d);
		CREATE TABLE passage_bits_g1 PARTITION OF passage_bits FOR VALUES IN (1);
		CREATE TABLE passage_vectors_g1 PARTITION OF passage_vectors FOR VALUES IN (1);
		INSERT INTO records(collection_id, external_id, title, body) VALUES (%d, 'r1', 'Hello', 'World');
	`, colID, colID, colID, colID, colID, colID, colID, colID)); err != nil {
		t.Fatal(err)
	}

	// 2. Connect as delphi_readonly and verify least-privilege table access!
	roDSN := fmt.Sprintf("postgres://delphi_readonly@localhost/postgres?host=%s&sslmode=disable", url.QueryEscape(sockDir))
	roPool, err := pgxpool.New(ctx, roDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer roPool.Close()

	// Allowed tables: collections, records (including newly created records_cN via ALTER DEFAULT PRIVILEGES!), passages, record_links.
	for _, q := range []string{
		`SELECT count(*) FROM collections`,
		`SELECT count(*) FROM records`,
		fmt.Sprintf(`SELECT count(*) FROM records_c%d`, colID),
		`SELECT count(*) FROM passages`,
		`SELECT count(*) FROM record_links`,
	} {
		var n int
		if err := roPool.QueryRow(ctx, q).Scan(&n); err != nil {
			t.Fatalf("expected delphi_readonly to read [%s], got error: %v", q, err)
		}
	}

	// Forbidden sensitive tables: collection_grants, namespace_grants, jobs, collection_ingest_status -> MUST fail with 42501 permission denied!
	for _, tbl := range []string{"collection_grants", "namespace_grants", "jobs", "collection_ingest_status", "change_events", "tagger_backfill_runs"} {
		var n int
		err := roPool.QueryRow(ctx, `SELECT count(*) FROM `+tbl).Scan(&n)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "42501" {
			t.Fatalf("expected 42501 permission denied for delphi_readonly on %s, got err=%v", tbl, err)
		}
	}

	// 3. Concurrent UpsertCollection updates + CreateGeneration/RetireGeneration across 2 independent Store instances
	// (no shared in-process ddlMu -> proves Postgres pg_advisory_xact_lock / pg_advisory_lock serializes replicas!).
	poolB, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer poolB.Close()
	storeA := &Store{Pool: adminPool, freshCache: map[string]freshnessCacheEntry{}, genModelCache: map[int64]string{}}
	storeB := &Store{Pool: poolB, freshCache: map[string]freshnessCacheEntry{}, genModelCache: map[int64]string{}}

	var ddlWG sync.WaitGroup
	ddlErrs := make(chan error, 8)
	for i := 0; i < 6; i++ {
		ddlWG.Add(1)
		st := storeA
		if i%2 == 1 {
			st = storeB
		}
		go func(idx int, s *Store) {
			defer ddlWG.Done()
			_, err := s.UpsertCollection(ctx, UpsertCollectionParams{
				Name:        "ha.demo",
				Description: fmt.Sprintf("update-%d", idx),
			})
			if err != nil {
				ddlErrs <- fmt.Errorf("upsert %d: %w", idx, err)
			}
		}(i, st)
	}
	ddlWG.Wait()
	close(ddlErrs)
	for err := range ddlErrs {
		t.Fatalf("concurrent UpsertCollection failed: %v", err)
	}

	col, err := storeA.GetCollection(ctx, "ha.demo")
	if err != nil {
		t.Fatal(err)
	}

	// Concurrent CreateGeneration across 2 stores -> both succeed cleanly, then RetireGeneration detaches cleanly!
	genCh := make(chan *Generation, 2)
	genErrs := make(chan error, 2)
	var genWG sync.WaitGroup
	for i, s := range []*Store{storeA, storeB} {
		genWG.Add(1)
		go func(idx int, st *Store) {
			defer genWG.Done()
			g, err := st.CreateGeneration(ctx, col, fmt.Sprintf("model-%d", idx), "litellm-m", "v2")
			if err != nil {
				genErrs <- err
				return
			}
			genCh <- g
		}(i, s)
	}
	genWG.Wait()
	close(genCh)
	close(genErrs)
	for err := range genErrs {
		t.Fatalf("concurrent CreateGeneration failed: %v", err)
	}

	var gens []*Generation
	for g := range genCh {
		gens = append(gens, g)
		// Verify delphi_readonly can SELECT from the new generation partitions!
		var cnt int
		if err := roPool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM passage_bits_g%d`, g.ID)).Scan(&cnt); err != nil {
			t.Fatalf("delphi_readonly cannot read new passage_bits_g%d: %v", g.ID, err)
		}
	}
	if len(gens) != 2 {
		t.Fatalf("expected 2 generations created, got %d", len(gens))
	}

	// Retire both inactive generations concurrently across storeA and storeB!
	retErrs := make(chan error, 2)
	var retWG sync.WaitGroup
	for i, g := range gens {
		retWG.Add(1)
		st := storeA
		if i == 1 {
			st = storeB
		}
		go func(s *Store, gid int64) {
			defer retWG.Done()
			if err := s.RetireGeneration(ctx, col, gid); err != nil {
				retErrs <- err
			}
		}(st, g.ID)
	}
	retWG.Wait()
	close(retErrs)
	for err := range retErrs {
		t.Fatalf("concurrent RetireGeneration failed: %v", err)
	}

	// 4. OpenReadOnly HA resilience:
	// - Invalid DSN fails loudly.
	if err := storeA.OpenReadOnly(ctx, "://not-a-valid-dsn", 4); err == nil {
		t.Fatalf("expected OpenReadOnly to fail on invalid DSN")
	}
	// - Unreachable standby port MUST NOT fail startup and MUST attach DedicatedReadOnlyPool()!
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedAddr := ln.Addr().String()
	_ = ln.Close()

	unreachableDSN := fmt.Sprintf("postgres://delphi_readonly@%s/postgres?sslmode=disable&connect_timeout=1", closedAddr)
	if err := storeA.OpenReadOnly(ctx, unreachableDSN, 4); err != nil {
		t.Fatalf("OpenReadOnly should NOT fail when standby is temporarily unreachable, got: %v", err)
	}
	if storeA.DedicatedReadOnlyPool() == nil {
		t.Fatalf("expected DedicatedReadOnlyPool() to remain attached after failed initial ping")
	}
	storeA.roPool.Close()
	storeA.roPool = nil
}
