package db

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// AutoTaggerConfig declares a background derived.* classifier (Choice/Noul) for a collection.
type AutoTaggerConfig struct {
	Name      string   `json:"name"`     // stored at records.derived[name]
	Provider  string   `json:"provider"` // gemini_decision | typesafe_jev
	Question  string   `json:"question"`
	Options   []string `json:"options,omitempty"` // empty => yes/no Noul; non-empty => Choice
	RubricRev string   `json:"rubric_rev"`
}

// Generation represents one immutable embedding/chunker generation for a collection.
type Generation struct {
	ID             int64     `json:"generation_id"`
	Collection     string    `json:"collection"`
	EmbedModel     string    `json:"embed_model"`
	LiteLLMModel   string    `json:"litellm_model"`
	Dimensions     int       `json:"dimensions"`
	ChunkerVersion string    `json:"chunker_version"`
	Modalities     []string  `json:"modalities"`
	Status         string    `json:"status"` // building | ready | active | retiring
	TotalPassages  int64     `json:"total_passages"`
	EmbeddedCount  int64     `json:"embedded_count"`
	PendingJobs    int64     `json:"pending_jobs"`
	FailedJobs     int64     `json:"failed_jobs"`
	CreatedAt      time.Time `json:"created_at"`
}

// CreateGeneration provisions a new blue/green embedding generation (new passage_bits_g{id} & passage_vectors_g{id}
// leaf partitions) and enqueues P2 backfill jobs for all live records without interrupting the active generation.
func (s *Store) CreateGeneration(ctx context.Context, col *Collection, embedModel, litellmModel, chunkerVersion string) (*Generation, error) {
	if !col.HasManagedVectors() {
		return nil, fmt.Errorf("%w: embedding generations require a full collection with managed passage vectors", ErrBadRequest)
	}
	embedModel = cmp.Or(embedModel, s.EmbedModel, "qwen3-0.6b-q8-1024d-v1")
	litellmModel = cmp.Or(litellmModel, s.LiteLLMModel, "qwen3-embedding:0.6b")
	if chunkerVersion == "" {
		chunkerVersion = "v1"
	}

	s.ddlMu.Lock()
	defer s.ddlMu.Unlock()

	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('delphi_ddl'))`); err != nil {
		return nil, fmt.Errorf("acquire ddl advisory lock: %w", err)
	}

	var genID int64
	if err := tx.QueryRow(ctx, `
		INSERT INTO embedding_generations (collection_id, embed_model, litellm_model, dimensions, chunker_version, status, filter_index_seq, filter_index_ready_at)
		VALUES ($1, $2, $3, 1024, $4, 'building', (SELECT last_value FROM delphi_write_seq), now())
		RETURNING id`,
		col.ID, embedModel, litellmModel, chunkerVersion,
	).Scan(&genID); err != nil {
		return nil, fmt.Errorf("insert generation: %w", err)
	}

	for _, stmt := range generationDDL(genID) {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return nil, fmt.Errorf("create generation partition: %w", err)
		}
	}
	if err := grantReadOnlyOnTablesTx(ctx, tx,
		fmt.Sprintf("passage_bits_g%d", genID),
		fmt.Sprintf("passage_vectors_g%d", genID),
	); err != nil {
		return nil, err
	}

	// Enqueue P2 background backfill jobs for all live, non-skipped records in this collection
	if _, err := tx.Exec(ctx, fmt.Sprintf(`
		INSERT INTO jobs (priority, job_kind, dedupe_key, collection_id, generation_id, record_id, epoch_seq, record_version, payload, status)
		SELECT 2, 'embed', 'embed:g' || ($2::bigint)::text || ':r' || r.id::text, $1, $2::bigint, r.id, r.epoch_seq, r.version,
		       jsonb_build_object('set_id', r.current_set_id), 'pending'
		FROM %s r
		WHERE NOT r.deleted AND NOT r.skip_embedding AND r.current_set_id IS NOT NULL
		ON CONFLICT (dedupe_key) DO NOTHING`, col.RecordsTable()),
		col.ID, genID,
	); err != nil {
		return nil, fmt.Errorf("enqueue backfill jobs: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return s.GetGeneration(ctx, col, genID)
}

func (s *Store) GetGeneration(ctx context.Context, col *Collection, genID int64) (*Generation, error) {
	var g Generation
	g.Collection = col.Name
	err := s.Pool.QueryRow(ctx, `
		SELECT id, embed_model, litellm_model, dimensions, chunker_version, modalities, status, created_at
		FROM embedding_generations
		WHERE id = $1 AND collection_id = $2`,
		genID, col.ID,
	).Scan(&g.ID, &g.EmbedModel, &g.LiteLLMModel, &g.Dimensions, &g.ChunkerVersion, &g.Modalities, &g.Status, &g.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if col.HasPassages() {
		_ = s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s`, col.PassagesTable())).Scan(&g.TotalPassages)
	}
	if g.Status != "retiring" && col.HasManagedVectors() {
		_ = s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM public.passage_bits_g%d`, genID)).Scan(&g.EmbeddedCount)
	}
	_ = s.Pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE collection_id=$1 AND generation_id=$2 AND job_kind='embed' AND status IN ('pending','processing')`, col.ID, genID).Scan(&g.PendingJobs)
	_ = s.Pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE collection_id=$1 AND generation_id=$2 AND job_kind='embed' AND status='failed'`, col.ID, genID).Scan(&g.FailedJobs)

	if g.Status == "building" && g.PendingJobs == 0 && g.FailedJobs == 0 {
		g.Status = "ready"
	}
	return &g, nil
}

func (s *Store) ListGenerations(ctx context.Context, col *Collection) ([]Generation, error) {
	if !col.HasManagedVectors() {
		return []Generation{}, nil
	}
	rows, err := s.Pool.Query(ctx, `SELECT id FROM embedding_generations WHERE collection_id = $1 ORDER BY id DESC`, col.ID)
	if err != nil {
		return nil, err
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err == nil {
			ids = append(ids, id)
		}
	}
	rows.Close()
	out := make([]Generation, 0, len(ids))
	for _, id := range ids {
		if g, err := s.GetGeneration(ctx, col, id); err == nil {
			out = append(out, *g)
		}
	}
	return out, nil
}

// PromoteGeneration atomically swaps collections.active_generation and marks the prior generation 'ready' for instant rollback.
// It refuses to promote an incomplete 'building' generation unless force is true.
func (s *Store) PromoteGeneration(ctx context.Context, col *Collection, genID int64, force ...bool) (*Generation, error) {
	if !col.HasManagedVectors() {
		return nil, fmt.Errorf("%w: embedding generations require a full collection with managed passage vectors", ErrBadRequest)
	}
	forcePromote := len(force) > 0 && force[0]

	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	var status string
	err = tx.QueryRow(ctx, `SELECT status FROM embedding_generations WHERE id = $1 AND collection_id = $2 FOR UPDATE`, genID, col.ID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if status == "retiring" {
		return nil, fmt.Errorf("%w: cannot promote retiring generation %d", ErrConflict, genID)
	}
	if status == "building" && !forcePromote {
		var pending int64
		if err := tx.QueryRow(ctx, `
			SELECT count(*) FROM jobs
			WHERE collection_id = $1 AND generation_id = $2 AND job_kind = 'embed' AND status IN ('pending', 'processing')`,
			col.ID, genID,
		).Scan(&pending); err != nil {
			return nil, err
		}
		var totalPassages, embeddedPassages int64
		if err := tx.QueryRow(ctx, fmt.Sprintf(`
			SELECT count(*) FROM %s p
			JOIN %s r ON r.id = p.record_id AND r.current_set_id = p.set_id
			WHERE NOT r.deleted AND NOT r.skip_embedding`, col.PassagesTable(), col.RecordsTable()),
		).Scan(&totalPassages); err != nil {
			return nil, err
		}
		if err := tx.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM passage_bits_g%d`, genID)).Scan(&embeddedPassages); err != nil {
			return nil, err
		}
		if pending > 0 || (totalPassages > 0 && embeddedPassages < totalPassages) {
			return nil, fmt.Errorf("%w: generation %d still building (%d/%d passages embedded, %d embed jobs pending); pass force=true to override",
				ErrConflict, genID, embeddedPassages, totalPassages, pending)
		}
	}

	// Mark prior active generation as 'ready' (retained for rollback until explicitly retired)
	if _, err := tx.Exec(ctx, `UPDATE embedding_generations SET status = 'ready' WHERE collection_id = $1 AND status = 'active' AND id != $2`, col.ID, genID); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `UPDATE embedding_generations SET status = 'active' WHERE id = $1`, genID); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `UPDATE collections SET active_generation = $2, updated_at = now() WHERE id = $1`, col.ID, genID); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}

	// Refresh planner statistics on the newly active generation partitions so Stage-2 PK rescores never regress to Seq Scans.
	_, _ = s.Pool.Exec(ctx, fmt.Sprintf(`ANALYZE passage_bits_g%d`, genID))
	_, _ = s.Pool.Exec(ctx, fmt.Sprintf(`ANALYZE passage_vectors_g%d`, genID))
	s.InvalidateFreshness(col.ID)
	return s.GetGeneration(ctx, col, genID)
}

// RetireGeneration safely detaches (CONCURRENTLY) and drops an inactive generation's partitions with zero bloat!
func (s *Store) RetireGeneration(ctx context.Context, col *Collection, genID int64) error {
	s.ddlMu.Lock()
	defer s.ddlMu.Unlock()

	conn, err := s.Pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("acquire retire conn: %w", err)
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock(hashtext('delphi_ddl'))`); err != nil {
		return fmt.Errorf("acquire ddl advisory lock: %w", err)
	}
	defer func() {
		unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		_, _ = conn.Exec(unlockCtx, `SELECT pg_advisory_unlock(hashtext('delphi_ddl'))`)
	}()

	var status string
	err = conn.QueryRow(ctx, `SELECT status FROM embedding_generations WHERE id = $1 AND collection_id = $2`, genID, col.ID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if status == "active" || col.ActiveGeneration == genID {
		return fmt.Errorf("%w: cannot retire active generation %d", ErrConflict, genID)
	}

	_, _ = conn.Exec(ctx, `UPDATE embedding_generations SET status = 'retiring' WHERE id = $1`, genID)
	_, _ = conn.Exec(ctx, `DELETE FROM jobs WHERE collection_id = $1 AND generation_id = $2`, col.ID, genID)

	// DETACH CONCURRENTLY cannot run inside a multi-statement transaction block!
	_, _ = conn.Exec(ctx, fmt.Sprintf(`ALTER TABLE public.passage_bits DETACH PARTITION public.passage_bits_g%d CONCURRENTLY`, genID))
	_, _ = conn.Exec(ctx, fmt.Sprintf(`ALTER TABLE public.passage_vectors DETACH PARTITION public.passage_vectors_g%d CONCURRENTLY`, genID))
	_, _ = conn.Exec(ctx, fmt.Sprintf(`DROP TABLE IF EXISTS public.passage_bits_g%d, public.passage_vectors_g%d`, genID, genID))
	_, err = conn.Exec(ctx, `DELETE FROM embedding_generations WHERE id = $1`, genID)
	return err
}

// GetAutoTaggers reads declarative derived.* auto-taggers configured on a collection.
func (s *Store) GetAutoTaggers(ctx context.Context, colID int) ([]AutoTaggerConfig, error) {
	var raw []byte
	if err := s.Pool.QueryRow(ctx, `SELECT auto_taggers FROM collections WHERE id = $1`, colID).Scan(&raw); err != nil {
		return nil, err
	}
	var out []AutoTaggerConfig
	_ = json.Unmarshal(raw, &out)
	return out, nil
}

func (s *Store) SetAutoTaggers(ctx context.Context, colID int, taggers []AutoTaggerConfig) error {
	if taggers == nil {
		taggers = []AutoTaggerConfig{}
	}
	raw, err := json.Marshal(taggers)
	if err != nil {
		return err
	}
	_, err = s.Pool.Exec(ctx, `UPDATE collections SET auto_taggers = $2, updated_at = now() WHERE id = $1`, colID, raw)
	return err
}

// generationDDL returns the statements that create a generation's partitions and indexes.
func generationDDL(genID int64) []string {
	bits := fmt.Sprintf("passage_bits_g%d", genID)
	return append([]string{
		fmt.Sprintf(`CREATE TABLE public.%s PARTITION OF public.passage_bits FOR VALUES IN (%d)`, bits, genID),
		fmt.Sprintf(`CREATE TABLE public.passage_vectors_g%d PARTITION OF public.passage_vectors FOR VALUES IN (%d)`, genID, genID),
		fmt.Sprintf(`CREATE INDEX %[1]s_rec_idx ON public.%[1]s (record_id)`, bits),
		fmt.Sprintf(`CREATE INDEX %[1]s_mod_idx ON public.%[1]s (modality)`, bits),
		fmt.Sprintf(`CREATE INDEX %[1]s_k1_idx ON public.%[1]s (slot_k1) WHERE slot_k1 IS NOT NULL`, bits),
		fmt.Sprintf(`CREATE INDEX %[1]s_k2_idx ON public.%[1]s (slot_k2) WHERE slot_k2 IS NOT NULL`, bits),
		fmt.Sprintf(`CREATE INDEX %[1]s_b1_idx ON public.%[1]s (slot_b1) WHERE slot_b1 IS NOT NULL`, bits),
		fmt.Sprintf(`CREATE INDEX %[1]s_occ_idx ON public.%[1]s (occurred_at DESC) WHERE occurred_at IS NOT NULL`, bits),
		fmt.Sprintf(`CREATE INDEX %[1]s_tags_idx ON public.%[1]s USING gin (tags)`, bits),
	}, indexStatements(append(VectorFilterIndexes(genID), EmbeddingHashIndex(genID)), false)...)
}

// Index is a named index and the rest of its CREATE INDEX statement.
type Index struct{ Name, On string }

// VectorFilterIndexes returns the indexes that filtered vector search and its upkeep need.
func VectorFilterIndexes(genID int64) []Index {
	bits := fmt.Sprintf("passage_bits_g%d", genID)
	return []Index{
		// Without fastupdate a search never has to scan a list of entries that are not merged yet.
		{bits + "_tok_idx", fmt.Sprintf(`public.%s USING gin (filter_tokens) WITH (fastupdate = off)`, bits)},
		// Holds only the rows that still need tokens, so it is normally empty.
		{bits + "_untok_idx", fmt.Sprintf(`public.%s (passage_id) WHERE filter_tokens IS NULL`, bits)},
	}
}

// EmbeddingHashIndex returns the index that finds a stored embedding by the text it was made from.
func EmbeddingHashIndex(genID int64) Index {
	vecs := fmt.Sprintf("passage_vectors_g%d", genID)
	// Not a hash index: that is sized by the table's statistics, and grows twentyfold when there are none yet.
	return Index{vecs + "_input_idx", fmt.Sprintf(`public.%s (chunk_input_hash)`, vecs)}
}

// CreateSQL returns the statement that builds the index. Building concurrently does not block writers.
func (i Index) CreateSQL(concurrently bool) string {
	mode := ""
	if concurrently {
		mode = "CONCURRENTLY "
	}
	return fmt.Sprintf(`CREATE INDEX %sIF NOT EXISTS %s ON %s`, mode, i.Name, i.On)
}

func indexStatements(idxs []Index, concurrently bool) []string {
	out := make([]string, len(idxs))
	for i, idx := range idxs {
		out[i] = idx.CreateSQL(concurrently)
	}
	return out
}
