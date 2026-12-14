package db

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	ErrNotFound = errors.New("not found")
	ErrConflict = errors.New("conflict")
	validColRe  = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)
)

// FieldDef declares one typed filterable/facetable/sortable field and its optional promoted slot.
type FieldDef struct {
	Type       string `json:"type"`                  // keyword | keyword[] | bool | int64 | timestamptz | trgm_text
	Slot       string `json:"slot,omitempty"`        // group_key | occurred_at | actor_label | tags | slot_k1..k4 | slot_b1..b2 | slot_i1..i2
	Facetable  bool   `json:"facetable,omitempty"`
	Sortable   bool   `json:"sortable,omitempty"`
	Filterable bool   `json:"filterable,omitempty"`
}

// QueryProfile defines an immutable versioned named retrieval profile for a collection (e.g. "default", "rag", "inbox").
type QueryProfile struct {
	Mode              string  `json:"mode,omitempty"`               // hybrid | lexical | semantic
	Target            string  `json:"target,omitempty"`             // passages | records
	QueryInstruct     string  `json:"query_instruct,omitempty"`     // Qwen3 embedding query prefix
	RRFK              int     `json:"rrf_k,omitempty"`              // default 60
	BinaryDepth       int     `json:"binary_depth,omitempty"`       // default 480 (M0 proven: 99.6% R@10)
	ExactCrossover    int     `json:"exact_crossover,omitempty"`    // default 5000
	JudgeProvider     string  `json:"judge_provider,omitempty"`     // none | local_rerank | gemini_decision | typesafe_jev
	JudgeCriteria     string  `json:"judge_criteria,omitempty"`
	JudgeMaxCand      int     `json:"judge_max_candidates,omitempty"`
	JudgeMaxTokens    int     `json:"judge_max_tokens,omitempty"`
	JudgeDeadlineMs   int     `json:"judge_deadline_ms,omitempty"`
	JudgeOnFailure    string  `json:"judge_on_failure,omitempty"`   // return_rrf | error
	RecencyHalfLife     string  `json:"recency_half_life,omitempty"`     // e.g. "90d"
	RecencyWeight       float64 `json:"recency_weight,omitempty"`        // pre-rerank recency boost weight
	RouterProvider      string  `json:"router_provider,omitempty"`       // none | decision | gemini_decision | typesafe_jev
	RouterDeadlineMs    int     `json:"router_deadline_ms,omitempty"`    // default 1500ms; fail-open on timeout
	RouterRecencyWeight float64 `json:"router_recency_weight,omitempty"` // boost applied when needs_recency >= 0.65 (default 0.18)
	RouterGraphHops     int     `json:"router_graph_hops,omitempty"`     // auto-enabled graph hops (1-2) when needs_graph >= 0.65
	RouterSkipJudge     *bool   `json:"router_skip_judge,omitempty"`     // allow skipping judge when needs_judge < 0.45 (default true)
}

// Collection represents one logical isolated corpus in Delphi.
type Collection struct {
	ID               int                     `json:"id"`
	Name             string                  `json:"name"`
	TrustDomain      string                  `json:"trust_domain"`
	Description      string                  `json:"description"`
	EgressAllowed    bool                    `json:"egress_allowed"`
	ValidTimeDefault string                  `json:"valid_time_default"`
	SourceEpoch      string                  `json:"source_epoch"`
	EpochSeq         int64                   `json:"epoch_seq"`
	WriteSeq         int64                   `json:"write_seq"`
	LastReconciledAt *time.Time              `json:"last_reconciled_at,omitempty"`
	FieldSchema      map[string]FieldDef     `json:"field_schema"`
	Profiles         map[string]QueryProfile `json:"profiles"`
	ProfileVersion   int                     `json:"profile_version"`
	ActiveGeneration int64                   `json:"active_generation"`
	CreatedAt        time.Time               `json:"created_at"`
	UpdatedAt        time.Time               `json:"updated_at"`
}

// Grant defines a principal's permission on a collection.
type Grant struct {
	Issuer         string `json:"issuer"`
	PrincipalType  string `json:"principal_type"`  // subject | role
	PrincipalValue string `json:"principal_value"`
	Permission     string `json:"permission"`      // read | write | admin
}

// UpsertCollectionParams configures or updates a collection.
type UpsertCollectionParams struct {
	Name             string
	TrustDomain      string
	Description      string
	EgressAllowed    *bool // nil preserves existing; changing requires admin
	ValidTimeDefault string
	SourceEpoch      string
	FieldSchema      map[string]FieldDef
	Profiles         map[string]QueryProfile
	EmbedModel       string
	LiteLLMModel     string
	TextConfig       string // default 'english'
}

func (c *Collection) RecordsTable() string     { return fmt.Sprintf("records_c%d", c.ID) }
func (c *Collection) PassageSetsTable() string { return fmt.Sprintf("passage_sets_c%d", c.ID) }
func (c *Collection) PassagesTable() string    { return fmt.Sprintf("passages_c%d", c.ID) }
func (c *Collection) BitsTable() string        { return fmt.Sprintf("passage_bits_g%d", c.ActiveGeneration) }
func (c *Collection) VectorsTable() string     { return fmt.Sprintf("passage_vectors_g%d", c.ActiveGeneration) }
func (c *Collection) PassagesBM25Idx() string  { return fmt.Sprintf("passages_c%d_bm25_idx", c.ID) }
func (c *Collection) RecordsBM25Idx() string   { return fmt.Sprintf("records_c%d_bm25_idx", c.ID) }

// ResolveProfile returns the requested profile merged with sane defaults.
func (c *Collection) ResolveProfile(name string) (string, QueryProfile, error) {
	if name == "" {
		name = "default"
	}
	p, ok := c.Profiles[name]
	if !ok && name != "default" {
		return "", QueryProfile{}, fmt.Errorf("unknown profile %q", name)
	}
	if p.Mode == "" {
		p.Mode = "hybrid"
	}
	if p.Target == "" {
		p.Target = "passages"
	}
	if p.QueryInstruct == "" {
		p.QueryInstruct = "Given a search query, retrieve relevant passages that answer the query"
	}
	if p.RRFK <= 0 {
		p.RRFK = 60
	}
	if p.BinaryDepth <= 0 {
		p.BinaryDepth = 160
	}
	if p.ExactCrossover <= 0 {
		p.ExactCrossover = 5000
	}
	if p.JudgeProvider == "" {
		p.JudgeProvider = "none"
	}
	if p.JudgeMaxCand <= 0 {
		p.JudgeMaxCand = 40
	}
	if p.JudgeMaxTokens <= 0 {
		p.JudgeMaxTokens = 16000
	}
	if p.JudgeDeadlineMs <= 0 {
		p.JudgeDeadlineMs = 4000
	}
	if p.JudgeOnFailure == "" {
		p.JudgeOnFailure = "return_rrf"
	}
	return name, p, nil
}

// UpsertCollection creates a collection (provisioning all leaf partitions + leaf-to-leaf FKs + indexes)
// or updates its mutable configuration & increments profile_version.
func (s *Store) UpsertCollection(ctx context.Context, p UpsertCollectionParams) (*Collection, error) {
	if !validColRe.MatchString(p.Name) {
		return nil, fmt.Errorf("invalid collection name %q", p.Name)
	}
	if p.TrustDomain == "" {
		p.TrustDomain = "personal"
	}
	if p.ValidTimeDefault == "" {
		p.ValidTimeDefault = "all"
	}
	if p.SourceEpoch == "" {
		p.SourceEpoch = "epoch-1"
	}
	if p.EmbedModel == "" {
		p.EmbedModel = "qwen3-0.6b-q8-1024d-v1"
	}
	if p.LiteLLMModel == "" {
		p.LiteLLMModel = "qwen3-embedding:0.6b"
	}
	if p.TextConfig == "" {
		p.TextConfig = "english"
	}
	if p.FieldSchema == nil {
		p.FieldSchema = map[string]FieldDef{}
	}
	if p.Profiles == nil {
		p.Profiles = map[string]QueryProfile{
			"default": {
				Mode:           "hybrid",
				Target:         "passages",
				RRFK:           60,
				BinaryDepth:    480,
				ExactCrossover: 5000,
				JudgeProvider:  "none",
			},
		}
	}

	// Validate slot bindings strictly
	allowedSlots := map[string]bool{
		"": true, "group_key": true, "occurred_at": true, "actor_label": true, "tags": true,
		"slot_k1": true, "slot_k2": true, "slot_k3": true, "slot_k4": true,
		"slot_b1": true, "slot_b2": true, "slot_i1": true, "slot_i2": true,
	}
	for fname, def := range p.FieldSchema {
		if !allowedSlots[def.Slot] {
			return nil, fmt.Errorf("field %q specifies invalid slot %q", fname, def.Slot)
		}
	}

	schemaJSON, err := json.Marshal(p.FieldSchema)
	if err != nil {
		return nil, err
	}
	profilesJSON, err := json.Marshal(p.Profiles)
	if err != nil {
		return nil, err
	}

	s.ddlMu.Lock()
	defer s.ddlMu.Unlock()

	existing, err := s.GetCollection(ctx, p.Name)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return nil, err
	}

	if existing != nil {
		egress := existing.EgressAllowed
		if p.EgressAllowed != nil {
			egress = *p.EgressAllowed
		}
		_, err := s.Pool.Exec(ctx, `
			UPDATE collections
			SET trust_domain = $2,
			    description = $3,
			    egress_allowed = $4,
			    valid_time_default = $5,
			    field_schema = $6,
			    profiles = $7,
			    profile_version = profile_version + 1,
			    updated_at = now()
			WHERE id = $1`,
			existing.ID, p.TrustDomain, p.Description, egress, p.ValidTimeDefault, schemaJSON, profilesJSON)
		if err != nil {
			return nil, fmt.Errorf("update collection: %w", err)
		}
		return s.GetCollection(ctx, p.Name)
	}

	egress := false
	if p.EgressAllowed != nil {
		egress = *p.EgressAllowed
	}

	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	var colID int
	if err := tx.QueryRow(ctx, `
		INSERT INTO collections (name, trust_domain, description, egress_allowed, valid_time_default, source_epoch, field_schema, profiles)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id`,
		p.Name, p.TrustDomain, p.Description, egress, p.ValidTimeDefault, p.SourceEpoch, schemaJSON, profilesJSON,
	).Scan(&colID); err != nil {
		return nil, fmt.Errorf("insert collection: %w", err)
	}

	var genID int64
	if err := tx.QueryRow(ctx, `
		INSERT INTO embedding_generations (collection_id, embed_model, litellm_model, dimensions, chunker_version, status)
		VALUES ($1, $2, $3, 1024, 'v1', 'active')
		RETURNING id`,
		colID, p.EmbedModel, p.LiteLLMModel,
	).Scan(&genID); err != nil {
		return nil, fmt.Errorf("insert initial generation: %w", err)
	}

	if _, err := tx.Exec(ctx, `UPDATE collections SET active_generation = $2 WHERE id = $1`, colID, genID); err != nil {
		return nil, fmt.Errorf("set active generation: %w", err)
	}

	// Provision LIST leaf partitions + leaf-to-leaf FKs + indexes (M0 winner: zero HNSW in v1!)
	ddl := []string{
		fmt.Sprintf(`CREATE TABLE records_c%d PARTITION OF records FOR VALUES IN (%d)`, colID, colID),
		fmt.Sprintf(`CREATE TABLE passage_sets_c%d PARTITION OF passage_sets FOR VALUES IN (%d)`, colID, colID),
		fmt.Sprintf(`CREATE TABLE passages_c%d PARTITION OF passages FOR VALUES IN (%d)`, colID, colID),
		fmt.Sprintf(`CREATE TABLE passage_bits_g%d PARTITION OF passage_bits FOR VALUES IN (%d)`, genID, genID),
		fmt.Sprintf(`CREATE TABLE passage_vectors_g%d PARTITION OF passage_vectors FOR VALUES IN (%d)`, genID, genID),

		// Leaf-to-leaf FKs so partition retirement via DETACH CONCURRENTLY + DROP stays instant
		fmt.Sprintf(`ALTER TABLE passage_sets_c%d ADD CONSTRAINT fk_ps_rec_c%d FOREIGN KEY (collection_id, record_id) REFERENCES records_c%d(collection_id, id) ON DELETE CASCADE`, colID, colID, colID),
		fmt.Sprintf(`ALTER TABLE passages_c%d ADD CONSTRAINT fk_p_ps_c%d FOREIGN KEY (collection_id, set_id) REFERENCES passage_sets_c%d(collection_id, id) ON DELETE CASCADE`, colID, colID, colID),

		// Records indexes (deterministic sort, filters, bounded trgm on actor_label/title, BM25)
		fmt.Sprintf(`CREATE INDEX records_c%d_ext_c_idx ON records_c%d (external_id COLLATE "C") WHERE NOT deleted`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_occ_idx ON records_c%d (occurred_at DESC, id DESC) WHERE NOT deleted`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_grp_idx ON records_c%d (group_key) WHERE group_key IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_k1_idx ON records_c%d (slot_k1) WHERE slot_k1 IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_k2_idx ON records_c%d (slot_k2) WHERE slot_k2 IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_k3_idx ON records_c%d (slot_k3) WHERE slot_k3 IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_k4_idx ON records_c%d (slot_k4) WHERE slot_k4 IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_b1_idx ON records_c%d (slot_b1) WHERE slot_b1 IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_tags_idx ON records_c%d USING gin (tags)`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_actor_trgm_idx ON records_c%d USING gin (actor_label gin_trgm_ops) WHERE actor_label IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_title_trgm_idx ON records_c%d USING gin (title gin_trgm_ops) WHERE title IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_bm25_idx ON records_c%d USING bm25 (body) WITH (text_config='%s')`, colID, colID, p.TextConfig),

		// Passages indexes (reverse FK + BM25)
		fmt.Sprintf(`CREATE INDEX passages_c%d_rec_idx ON passages_c%d (record_id)`, colID, colID),
		fmt.Sprintf(`CREATE INDEX passages_c%d_set_idx ON passages_c%d (set_id)`, colID, colID),
		fmt.Sprintf(`CREATE INDEX passages_c%d_bm25_idx ON passages_c%d USING bm25 (chunk_text) WITH (text_config='%s')`, colID, colID, p.TextConfig),

		// Physically split passage_bits indexes (hot filters + reverse record_id; NO HNSW!)
		fmt.Sprintf(`CREATE INDEX passage_bits_g%d_rec_idx ON passage_bits_g%d (record_id)`, genID, genID),
		fmt.Sprintf(`CREATE INDEX passage_bits_g%d_k1_idx ON passage_bits_g%d (slot_k1) WHERE slot_k1 IS NOT NULL`, genID, genID),
		fmt.Sprintf(`CREATE INDEX passage_bits_g%d_k2_idx ON passage_bits_g%d (slot_k2) WHERE slot_k2 IS NOT NULL`, genID, genID),
		fmt.Sprintf(`CREATE INDEX passage_bits_g%d_b1_idx ON passage_bits_g%d (slot_b1) WHERE slot_b1 IS NOT NULL`, genID, genID),
		fmt.Sprintf(`CREATE INDEX passage_bits_g%d_occ_idx ON passage_bits_g%d (occurred_at DESC) WHERE occurred_at IS NOT NULL`, genID, genID),
		fmt.Sprintf(`CREATE INDEX passage_bits_g%d_tags_idx ON passage_bits_g%d USING gin (tags)`, genID, genID),
	}

	for _, stmt := range ddl {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return nil, fmt.Errorf("provision ddl [%s]: %w", stmt, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit collection provision: %w", err)
	}
	return s.GetCollection(ctx, p.Name)
}

func (s *Store) GetCollection(ctx context.Context, name string) (*Collection, error) {
	var c Collection
	var schemaRaw, profilesRaw []byte
	var activeGen *int64
	err := s.Pool.QueryRow(ctx, `
		SELECT id, name, trust_domain, description, egress_allowed, valid_time_default,
		       source_epoch, epoch_seq, write_seq, last_reconciled_at,
		       field_schema, profiles, profile_version, active_generation, created_at, updated_at
		FROM collections WHERE name = $1`, name,
	).Scan(
		&c.ID, &c.Name, &c.TrustDomain, &c.Description, &c.EgressAllowed, &c.ValidTimeDefault,
		&c.SourceEpoch, &c.EpochSeq, &c.WriteSeq, &c.LastReconciledAt,
		&schemaRaw, &profilesRaw, &c.ProfileVersion, &activeGen, &c.CreatedAt, &c.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if activeGen != nil {
		c.ActiveGeneration = *activeGen
	}
	_ = json.Unmarshal(schemaRaw, &c.FieldSchema)
	_ = json.Unmarshal(profilesRaw, &c.Profiles)
	if c.FieldSchema == nil {
		c.FieldSchema = map[string]FieldDef{}
	}
	if c.Profiles == nil {
		c.Profiles = map[string]QueryProfile{}
	}
	return &c, nil
}

func (s *Store) ListCollections(ctx context.Context) ([]Collection, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT id, name, trust_domain, description, egress_allowed, valid_time_default,
		       source_epoch, epoch_seq, write_seq, last_reconciled_at,
		       field_schema, profiles, profile_version, active_generation, created_at, updated_at
		FROM collections ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Collection
	for rows.Next() {
		var c Collection
		var schemaRaw, profilesRaw []byte
		var activeGen *int64
		if err := rows.Scan(
			&c.ID, &c.Name, &c.TrustDomain, &c.Description, &c.EgressAllowed, &c.ValidTimeDefault,
			&c.SourceEpoch, &c.EpochSeq, &c.WriteSeq, &c.LastReconciledAt,
			&schemaRaw, &profilesRaw, &c.ProfileVersion, &activeGen, &c.CreatedAt, &c.UpdatedAt,
		); err != nil {
			return nil, err
		}
		if activeGen != nil {
			c.ActiveGeneration = *activeGen
		}
		_ = json.Unmarshal(schemaRaw, &c.FieldSchema)
		_ = json.Unmarshal(profilesRaw, &c.Profiles)
		out = append(out, c)
	}
	return out, rows.Err()
}

// SetGrants replaces or adds collection grants for principals.
func (s *Store) UpsertGrant(ctx context.Context, colID int, g Grant) error {
	_, err := s.Pool.Exec(ctx, `
		INSERT INTO collection_grants (collection_id, issuer, principal_type, principal_value, permission)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT DO NOTHING`,
		colID, g.Issuer, g.PrincipalType, g.PrincipalValue, g.Permission)
	return err
}

// HasPermission checks whether the principal (subject or any of its roles) holds the required permission.
// 'admin' implies 'write' and 'read'; 'write' implies 'read'.
func (s *Store) HasPermission(ctx context.Context, colID int, issuer, subject string, roles []string, perm string) (bool, error) {
	allowed := []string{perm}
	switch perm {
	case "read":
		allowed = []string{"read", "write", "admin"}
	case "write":
		allowed = []string{"write", "admin"}
	}
	if roles == nil {
		roles = []string{}
	}
	var ok bool
	err := s.Pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM collection_grants
			WHERE collection_id = $1
			  AND issuer = $2
			  AND permission = ANY($5)
			  AND (
			    (principal_type = 'subject' AND principal_value = $3)
			    OR (principal_type = 'role' AND principal_value = ANY($4))
			  )
		)`, colID, issuer, subject, roles, allowed).Scan(&ok)
	return ok, err
}

// RotateEpoch explicitly advances source_epoch + monotonic epoch_seq and aborts open reconcile sessions.
func (s *Store) RotateEpoch(ctx context.Context, colName, newEpoch string) (*Collection, error) {
	if newEpoch == "" {
		return nil, fmt.Errorf("new source_epoch required")
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	var colID int
	err = tx.QueryRow(ctx, `
		UPDATE collections
		SET source_epoch = $2, epoch_seq = epoch_seq + 1, updated_at = now()
		WHERE name = $1
		RETURNING id`, colName, newEpoch).Scan(&colID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `UPDATE reconcile_sessions SET status = 'aborted' WHERE collection_id = $1 AND status = 'open'`, colID); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return s.GetCollection(ctx, colName)
}

// Freshness computes live indexed_write_seq, pending embed jobs, and active generation coverage.
type Freshness struct {
	IndexedWriteSeq    int64
	PendingEmbedJobs   int
	GenerationCoverage float64
}

// InvalidateFreshness clears cached passage/bits coverage counts for a collection after mutations.
func (s *Store) InvalidateFreshness(colID int) {
	if s == nil {
		return
	}
	prefix := fmt.Sprintf("c%d:", colID)
	s.freshMu.Lock()
	for k := range s.freshCache {
		if strings.HasPrefix(k, prefix) {
			delete(s.freshCache, k)
		}
	}
	s.freshMu.Unlock()
}

// GetGenerationLiteLLMModel returns the immutable litellm_model for a generation, cached in memory.
func (s *Store) GetGenerationLiteLLMModel(ctx context.Context, genID int64) string {
	s.genModelMu.RLock()
	if m, ok := s.genModelCache[genID]; ok {
		s.genModelMu.RUnlock()
		return m
	}
	s.genModelMu.RUnlock()

	var m string
	_ = s.Pool.QueryRow(ctx, `SELECT litellm_model FROM embedding_generations WHERE id = $1`, genID).Scan(&m)
	if m == "" {
		m = "qwen3-embedding:0.6b"
	}
	s.genModelMu.Lock()
	if s.genModelCache == nil {
		s.genModelCache = map[int64]string{}
	}
	s.genModelCache[genID] = m
	s.genModelMu.Unlock()
	return m
}

func (s *Store) GetFreshness(ctx context.Context, col *Collection) (Freshness, error) {
	var f Freshness
	f.IndexedWriteSeq = col.WriteSeq
	var seqVal int64
	if err := s.Pool.QueryRow(ctx, `SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM delphi_write_seq`).Scan(&seqVal); err == nil && seqVal > f.IndexedWriteSeq {
		f.IndexedWriteSeq = seqVal
	}

	cacheKey := fmt.Sprintf("c%d:g%d", col.ID, col.ActiveGeneration)
	now := time.Now()
	s.freshMu.RLock()
	if ent, ok := s.freshCache[cacheKey]; ok && now.Before(ent.expiresAt) {
		s.freshMu.RUnlock()
		f.PendingEmbedJobs = ent.pendingEmbedJobs
		f.GenerationCoverage = ent.generationCoverage
		return f, nil
	}
	s.freshMu.RUnlock()

	if err := s.Pool.QueryRow(ctx, `
		SELECT count(*) FROM jobs
		WHERE collection_id = $1 AND job_kind = 'embed' AND status IN ('pending', 'processing')`,
		col.ID,
	).Scan(&f.PendingEmbedJobs); err != nil {
		return f, err
	}
	var totalPassages, embeddedPassages int64
	_ = s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s`, col.PassagesTable())).Scan(&totalPassages)
	_ = s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s`, col.BitsTable())).Scan(&embeddedPassages)
	if totalPassages == 0 {
		f.GenerationCoverage = 1.0
	} else {
		f.GenerationCoverage = float64(embeddedPassages) / float64(totalPassages)
		if f.GenerationCoverage > 1.0 {
			f.GenerationCoverage = 1.0
		}
	}

	// Only cache coverage counts when the embed queue is quiet (5s TTL), avoiding two full-table
	// count(*) scans per search while staying immediately accurate during active embedding.
	if f.PendingEmbedJobs == 0 {
		s.freshMu.Lock()
		if s.freshCache == nil {
			s.freshCache = map[string]freshnessCacheEntry{}
		}
		s.freshCache[cacheKey] = freshnessCacheEntry{
			pendingEmbedJobs:   0,
			generationCoverage: f.GenerationCoverage,
			expiresAt:          now.Add(5 * time.Second),
		}
		s.freshMu.Unlock()
	}
	return f, nil
}
