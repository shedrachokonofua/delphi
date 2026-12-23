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
	ErrNotFound   = errors.New("not found")
	ErrConflict   = errors.New("conflict")
	ErrBadRequest = errors.New("bad request")
	validColRe    = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,62}$`)
	validPrefixRe = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,61}[._-]$`)

	allowedTextConfigs = map[string]string{
		"":            "english",
		"code":        "delphi_code",
		"delphi_code": "delphi_code",
		"simple":      "simple",
		"english":     "english",
		"arabic":      "arabic",
		"basque":      "basque",
		"catalan":     "catalan",
		"danish":      "danish",
		"dutch":       "dutch",
		"finnish":     "finnish",
		"french":      "french",
		"german":      "german",
		"greek":       "greek",
		"hindi":       "hindi",
		"hungarian":   "hungarian",
		"indonesian":  "indonesian",
		"irish":       "irish",
		"italian":     "italian",
		"lithuanian":  "lithuanian",
		"nepali":      "nepali",
		"norwegian":   "norwegian",
		"portuguese":  "portuguese",
		"romanian":    "romanian",
		"russian":     "russian",
		"serbian":     "serbian",
		"spanish":     "spanish",
		"swedish":     "swedish",
		"tamil":       "tamil",
		"turkish":     "turkish",
		"yiddish":     "yiddish",
	}
)

const (
	StorageClassFull        = "full"
	StorageClassLexicalOnly = "lexical_only"
	StorageClassMetadata    = "metadata"
)

// ValidStorageClass reports whether sc is a supported collection storage class.
func ValidStorageClass(sc string) bool {
	switch sc {
	case StorageClassFull, StorageClassLexicalOnly, StorageClassMetadata:
		return true
	}
	return false
}

// ResolveStorageClass normalizes an optional storage class (default "full") and validates it.
func ResolveStorageClass(sc string) (string, error) {
	sc = strings.TrimSpace(strings.ToLower(sc))
	if sc == "" {
		return StorageClassFull, nil
	}
	if !ValidStorageClass(sc) {
		return "", fmt.Errorf("%w: invalid storage_class %q (allowed: full, lexical_only, metadata)", ErrBadRequest, sc)
	}
	return sc, nil
}

// ResolveTextConfig maps shorthand names ("code" -> "delphi_code", "" -> "english") and validates
// against an explicit allowlist so BM25 index DDL can never be injected.
func ResolveTextConfig(cfg string) (string, error) {
	key := strings.TrimSpace(strings.ToLower(cfg))
	if resolved, ok := allowedTextConfigs[key]; ok {
		return resolved, nil
	}
	return "", fmt.Errorf("%w: invalid text_config %q (allowed: english, simple, code, delphi_code, or standard PostgreSQL language configs)", ErrBadRequest, cfg)
}

// indexTextConfig qualifies a resolved text config for index DDL. Since PostgreSQL 17 index builds run with
// search_path = pg_catalog, where Delphi's own configuration is not visible.
func indexTextConfig(cfg string) string {
	if cfg == "delphi_code" {
		return "public.delphi_code"
	}
	return cfg
}

// ValidNamespacePrefix validates delegated namespace prefix format (must end with '.', '_', or '-').
func ValidNamespacePrefix(prefix string) bool {
	return validPrefixRe.MatchString(prefix)
}

// PrefixMatchesCollection reports whether a namespace grant prefix applies to colName.
// Exact match or prefix ending with '.', '-', '_', or '/' prevents "daimyo." matching "daimyo2".
func PrefixMatchesCollection(prefix, colName string) bool {
	if prefix == "" || colName == "" {
		return false
	}
	if colName == prefix {
		return true
	}
	last := prefix[len(prefix)-1]
	if last != '.' && last != '-' && last != '_' && last != '/' {
		return false
	}
	return strings.HasPrefix(colName, prefix)
}

// FuzzyFieldConfig configures field-scoped fuzzy lexical matching, normalization, and canonical entity resolution.
type FuzzyFieldConfig struct {
	Enabled          bool    `json:"enabled,omitempty"`
	DefaultThreshold float64 `json:"default_threshold,omitempty"` // default 0.35
	CaseFold         *bool   `json:"case_fold,omitempty"`         // default true
	StripAccents     *bool   `json:"strip_accents,omitempty"`     // default true
	CanonicalField   string  `json:"canonical_field,omitempty"`   // optional companion field holding canonical entity ID
	MaxCandidates    int     `json:"max_candidates,omitempty"`    // default 500, cap 5000
}

// FieldDef declares one typed filterable/facetable/sortable/fuzzy-searchable field and its optional promoted slot.
type FieldDef struct {
	Type       string            `json:"type"`                  // keyword | keyword[] | bool | int64 | timestamptz | trgm_text | trgm_text[]
	Slot       string            `json:"slot,omitempty"`        // group_key | occurred_at | actor_label | tags | slot_k1..k4 | slot_b1..b2 | slot_i1..i2
	Facetable  bool              `json:"facetable,omitempty"`
	Sortable   bool              `json:"sortable,omitempty"`
	Filterable bool              `json:"filterable,omitempty"`
	Fuzzy      *FuzzyFieldConfig `json:"fuzzy,omitempty"`
}

// IsFuzzyEnabled reports whether this field is indexed for field-scoped fuzzy matching.
func (d FieldDef) IsFuzzyEnabled() bool {
	if d.Fuzzy != nil && d.Fuzzy.Enabled {
		return true
	}
	return d.Type == "trgm_text" || d.Type == "trgm_text[]"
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

// EnrichmentConfig declares per-collection async multimodal OCR/captioning and ASR policies.
type EnrichmentConfig struct {
	AutoCaptionImages   bool   `json:"auto_caption_images,omitempty"`
	AutoTranscribeAudio bool   `json:"auto_transcribe_audio,omitempty"`
	VisionModel         string `json:"vision_model,omitempty"`
	ASRModel            string `json:"asr_model,omitempty"`
	MaxMediaPerRecord   int    `json:"max_media_per_record,omitempty"`
}

// Collection represents one logical isolated corpus in Delphi.
type Collection struct {
	ID                   int                     `json:"id"`
	Name                 string                  `json:"name"`
	TrustDomain          string                  `json:"trust_domain"`
	Description          string                  `json:"description"`
	EgressAllowed        bool                    `json:"egress_allowed"`
	ValidTimeDefault     string                  `json:"valid_time_default"`
	SourceEpoch          string                  `json:"source_epoch"`
	EpochSeq             int64                   `json:"epoch_seq"`
	WriteSeq             int64                   `json:"write_seq"`
	LastReconciledAt     *time.Time              `json:"last_reconciled_at,omitempty"`
	FieldSchema          map[string]FieldDef     `json:"field_schema"`
	Profiles             map[string]QueryProfile `json:"profiles"`
	Enrichment           EnrichmentConfig        `json:"enrichment"`
	Synonyms             map[string][]string     `json:"synonyms"`
	StorageClass         string                  `json:"storage_class"`
	TextConfig           string                  `json:"text_config"`
	FieldTermsFastupdate bool                    `json:"field_terms_fastupdate"`
	ProfileVersion       int                     `json:"profile_version"`
	ActiveGeneration     int64                   `json:"active_generation"`
	FilterIndexReady     bool                    `json:"-"` // passages_cN_bm25f_idx is complete and serves lexical search
	CreatedAt            time.Time               `json:"created_at"`
	UpdatedAt            time.Time               `json:"updated_at"`
}

// EffectiveStorageClass returns the normalized storage class ("full" when unset).
func (c *Collection) EffectiveStorageClass() string {
	if c == nil || c.StorageClass == "" {
		return StorageClassFull
	}
	return c.StorageClass
}

// HasPassages reports whether the collection provisions passage_sets and passages partitions.
func (c *Collection) HasPassages() bool {
	return c.EffectiveStorageClass() != StorageClassMetadata
}

// HasVectors reports whether the collection provisions embedding generations, passage_bits, and passage_vectors.
func (c *Collection) HasVectors() bool {
	return c.EffectiveStorageClass() == StorageClassFull
}

// Grant defines a principal's permission on a collection, optionally restricted by a row-level scope_filter.
type Grant struct {
	Issuer         string          `json:"issuer"`
	PrincipalType  string          `json:"principal_type"`  // subject | role
	PrincipalValue string          `json:"principal_value"`
	Permission     string          `json:"permission"`      // read | write | admin
	ScopeFilter    json.RawMessage `json:"scope_filter,omitempty"`
}

// NamespaceGrant delegates permission (and optional egress ceiling / scope_filter) over a collection prefix.
type NamespaceGrant struct {
	Prefix           string          `json:"prefix"`
	Issuer           string          `json:"issuer"`
	PrincipalType    string          `json:"principal_type"`  // subject | role
	PrincipalValue   string          `json:"principal_value"`
	Permission       string          `json:"permission"`      // read | write | admin
	MaxEgressAllowed bool            `json:"max_egress_allowed"`
	ScopeFilter      json.RawMessage `json:"scope_filter,omitempty"`
}

// MatchedGrant describes one grant matched for a principal on a collection or namespace prefix.
type MatchedGrant struct {
	Source           string          // "collection" | "namespace"
	Permission       string          // read | write | admin
	MaxEgressAllowed bool            // meaningful for namespace admin grants
	ScopeFilter      json.RawMessage // nil/empty => unscoped full collection access
}

// UpsertCollectionParams configures or updates a collection.
type UpsertCollectionParams struct {
	Name                 string
	TrustDomain          string
	Description          string
	EgressAllowed        *bool // nil preserves existing; changing requires admin
	ValidTimeDefault     string
	SourceEpoch          string
	FieldSchema          map[string]FieldDef
	Profiles             map[string]QueryProfile
	Enrichment           *EnrichmentConfig
	Synonyms             map[string][]string
	EmbedModel           string
	LiteLLMModel         string
	TextConfig           string // default 'english'; supports 'simple', 'code' ('delphi_code'), and PG language configs
	StorageClass         string // full (default) | lexical_only | metadata (immutable after creation)
	FieldTermsFastupdate *bool  // nil defaults to false on create (fastupdate=off) and preserves on update
}

func (c *Collection) RecordsTable() string      { return fmt.Sprintf("records_c%d", c.ID) }
func (c *Collection) FieldTermsTable() string   { return fmt.Sprintf("record_field_terms_c%d", c.ID) }
func (c *Collection) PassageSetsTable() string  { return fmt.Sprintf("passage_sets_c%d", c.ID) }
func (c *Collection) PassagesTable() string     { return fmt.Sprintf("passages_c%d", c.ID) }
func (c *Collection) BitsTable() string         { return fmt.Sprintf("passage_bits_g%d", c.ActiveGeneration) }
func (c *Collection) VectorsTable() string      { return fmt.Sprintf("passage_vectors_g%d", c.ActiveGeneration) }
func (c *Collection) PassagesBM25Idx() string   { return fmt.Sprintf("passages_c%d_bm25_idx", c.ID) }
func (c *Collection) PassagesFilterBM25Idx() string { return fmt.Sprintf("passages_c%d_bm25f_idx", c.ID) }
func (c *Collection) RecordsBM25Idx() string    { return fmt.Sprintf("records_c%d_bm25_idx", c.ID) }
func (c *Collection) RecordsTitleBM25Idx() string { return fmt.Sprintf("records_c%d_title_bm25_idx", c.ID) }

// PassageText returns the expression that ranks passages for the given table alias, and the BM25 index built
// on that same expression. PostgreSQL only uses the index when a query repeats its expression exactly.
func (c *Collection) PassageText(alias string) (expr, index string) {
	if c.FilterIndexReady {
		return fmt.Sprintf(`(%s.filter_tokens || ' '::text || %s.chunk_text)`, alias, alias), c.PassagesFilterBM25Idx()
	}
	return alias + ".chunk_text", c.PassagesBM25Idx()
}

// FilterIndexDDL returns the statements that build PassagesFilterBM25Idx, to be run one at a time. All of them
// may be repeated once the index exists.
func FilterIndexDDL(colID int, textConfig string, concurrently bool) []string {
	mode := ""
	if concurrently {
		mode = "CONCURRENTLY "
	}
	return []string{
		fmt.Sprintf(`CREATE INDEX %sIF NOT EXISTS passages_c%d_bm25f_idx ON public.passages_c%d USING bm25 ((filter_tokens || ' '::text || chunk_text)) WITH (text_config='%s')`,
			mode, colID, colID, indexTextConfig(textConfig)),
		// With statistics, planning each search would parse every sampled passage again (about 6 ms).
		fmt.Sprintf(`ALTER INDEX public.passages_c%d_bm25f_idx ALTER COLUMN 1 SET STATISTICS 0`, colID),
	}
}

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
	rawStorageClass := strings.TrimSpace(strings.ToLower(p.StorageClass))
	resolvedTextCfg, err := ResolveTextConfig(p.TextConfig)
	if err != nil {
		return nil, err
	}
	resolvedStorageClass, err := ResolveStorageClass(p.StorageClass)
	if err != nil {
		return nil, err
	}
	rawTextConfig := strings.TrimSpace(strings.ToLower(p.TextConfig))
	p.TextConfig = resolvedTextCfg
	p.StorageClass = resolvedStorageClass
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
	enrichmentVal := EnrichmentConfig{}
	if p.Enrichment != nil {
		enrichmentVal = *p.Enrichment
	}
	enrichmentJSON, err := json.Marshal(enrichmentVal)
	if err != nil {
		return nil, err
	}
	synonymsVal := p.Synonyms
	if synonymsVal == nil {
		synonymsVal = map[string][]string{}
	}
	synonymsJSON, err := json.Marshal(synonymsVal)
	if err != nil {
		return nil, err
	}

	s.ddlMu.Lock()
	defer s.ddlMu.Unlock()

	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	// Cluster-wide DDL advisory lock serializes concurrent collection creation/updates across HA replicas.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('delphi_ddl'))`); err != nil {
		return nil, fmt.Errorf("acquire ddl advisory lock: %w", err)
	}

	var existingID int
	var existingEgress, existingFastupdate bool
	var existingStorageClass, existingTextConfig string
	var existingEnrichRaw, existingSynRaw []byte
	err = tx.QueryRow(ctx, `SELECT id, egress_allowed, storage_class, text_config, field_terms_fastupdate, enrichment, synonyms FROM collections WHERE name = $1`, p.Name).
		Scan(&existingID, &existingEgress, &existingStorageClass, &existingTextConfig, &existingFastupdate, &existingEnrichRaw, &existingSynRaw)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}

	if err == nil {
		if existingStorageClass == "" {
			existingStorageClass = StorageClassFull
		}
		if rawStorageClass != "" && resolvedStorageClass != existingStorageClass {
			return nil, fmt.Errorf("%w: storage_class cannot be changed after creation (existing=%q, requested=%q)", ErrBadRequest, existingStorageClass, resolvedStorageClass)
		}
		if existingTextConfig == "" {
			existingTextConfig = "english"
		}
		if rawTextConfig != "" && resolvedTextCfg != existingTextConfig {
			return nil, fmt.Errorf("%w: text_config cannot be changed after creation (existing=%q, requested=%q)", ErrBadRequest, existingTextConfig, resolvedTextCfg)
		}
		egress := existingEgress
		if p.EgressAllowed != nil {
			egress = *p.EgressAllowed
		}
		fastupdate := existingFastupdate
		if p.FieldTermsFastupdate != nil {
			fastupdate = *p.FieldTermsFastupdate
		}
		if p.Enrichment == nil && len(existingEnrichRaw) > 0 {
			enrichmentJSON = existingEnrichRaw
		}
		if p.Synonyms == nil && len(existingSynRaw) > 0 {
			synonymsJSON = existingSynRaw
		}
		_, err := tx.Exec(ctx, `
			UPDATE collections
			SET trust_domain = $2,
			    description = $3,
			    egress_allowed = $4,
			    valid_time_default = $5,
			    field_schema = $6,
			    profiles = $7,
			    enrichment = $8,
			    synonyms = $9,
			    field_terms_fastupdate = $10,
			    profile_version = profile_version + 1,
			    updated_at = now()
			WHERE id = $1`,
			existingID, p.TrustDomain, p.Description, egress, p.ValidTimeDefault, schemaJSON, profilesJSON, enrichmentJSON, synonymsJSON, fastupdate)
		if err != nil {
			return nil, fmt.Errorf("update collection: %w", err)
		}
		if fastupdate != existingFastupdate {
			mode := "off"
			if fastupdate {
				mode = "on"
			}
			stmt := fmt.Sprintf(`ALTER INDEX IF EXISTS public.record_field_terms_c%d_trgm_idx SET (fastupdate = %s)`, existingID, mode)
			if _, err := tx.Exec(ctx, stmt); err != nil {
				return nil, fmt.Errorf("update field_terms fastupdate: %w", err)
			}
		}
		grantTbls := []string{
			fmt.Sprintf("records_c%d", existingID),
			fmt.Sprintf("record_field_terms_c%d", existingID),
		}
		if existingStorageClass != StorageClassMetadata {
			grantTbls = append(grantTbls, fmt.Sprintf("passages_c%d", existingID))
		}
		if err := grantReadOnlyOnTablesTx(ctx, tx, grantTbls...); err != nil {
			return nil, err
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("commit collection update: %w", err)
		}
		return s.GetCollection(ctx, p.Name)
	}

	egress := false
	if p.EgressAllowed != nil {
		egress = *p.EgressAllowed
	}
	fastupdate := false
	if p.FieldTermsFastupdate != nil {
		fastupdate = *p.FieldTermsFastupdate
	}
	fastupdateMode := "off"
	if fastupdate {
		fastupdateMode = "on"
	}

	var colID int
	if err := tx.QueryRow(ctx, `
		INSERT INTO collections (name, trust_domain, description, egress_allowed, valid_time_default, source_epoch, field_schema, profiles, enrichment, synonyms, storage_class, text_config, field_terms_fastupdate, filter_index_ready_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, now())
		RETURNING id`,
		p.Name, p.TrustDomain, p.Description, egress, p.ValidTimeDefault, p.SourceEpoch, schemaJSON, profilesJSON, enrichmentJSON, synonymsJSON, p.StorageClass, p.TextConfig, fastupdate,
	).Scan(&colID); err != nil {
		return nil, fmt.Errorf("insert collection: %w", err)
	}

	hasPassages := p.StorageClass != StorageClassMetadata
	hasVectors := p.StorageClass == StorageClassFull

	var genID int64
	if hasVectors {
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
	}

	// Provision LIST leaf partitions + leaf-to-leaf FKs + indexes in public schema
	// (schema-qualified so pg_delphi's "delphi" schema never shadows target relations).
	// Zero HNSW in v1!
	ddl := []string{
		fmt.Sprintf(`CREATE TABLE public.records_c%d PARTITION OF public.records FOR VALUES IN (%d)`, colID, colID),
		fmt.Sprintf(`CREATE TABLE public.record_field_terms_c%d PARTITION OF public.record_field_terms FOR VALUES IN (%d)`, colID, colID),
		fmt.Sprintf(`ALTER TABLE public.record_field_terms_c%d ADD CONSTRAINT fk_rft_rec_c%d FOREIGN KEY (collection_id, record_id) REFERENCES public.records_c%d(collection_id, id) ON DELETE CASCADE`, colID, colID, colID),

		// Field-scoped fuzzy lexical & canonical alias indexes (pg_trgm GIN + text_pattern_ops B-tree)
		fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_rec_idx ON public.record_field_terms_c%d (record_id)`, colID, colID),
		fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_trgm_idx ON public.record_field_terms_c%d USING gin (norm_value gin_trgm_ops) WITH (fastupdate = %s)`, colID, colID, fastupdateMode),
		fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_prefix_idx ON public.record_field_terms_c%d (field_name, norm_value text_pattern_ops)`, colID, colID),
		fmt.Sprintf(`CREATE INDEX record_field_terms_c%d_canon_idx ON public.record_field_terms_c%d (field_name, canonical_id) WHERE canonical_id IS NOT NULL`, colID, colID),

		// Records indexes (deterministic sort, write_seq barrier, filters, bounded trgm on actor_label/title, BM25)
		fmt.Sprintf(`CREATE INDEX records_c%d_ext_c_idx ON public.records_c%d (external_id COLLATE "C") WHERE NOT deleted`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_occ_idx ON public.records_c%d (occurred_at DESC, id DESC) WHERE NOT deleted`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_write_seq_idx ON public.records_c%d (write_seq)`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_grp_idx ON public.records_c%d (group_key) WHERE group_key IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_k1_idx ON public.records_c%d (slot_k1) WHERE slot_k1 IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_k2_idx ON public.records_c%d (slot_k2) WHERE slot_k2 IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_k3_idx ON public.records_c%d (slot_k3) WHERE slot_k3 IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_k4_idx ON public.records_c%d (slot_k4) WHERE slot_k4 IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_b1_idx ON public.records_c%d (slot_b1) WHERE slot_b1 IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_tags_idx ON public.records_c%d USING gin (tags)`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_media_mod_idx ON public.records_c%d USING gin (media_modalities)`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_actor_trgm_idx ON public.records_c%d USING gin (actor_label gin_trgm_ops) WHERE actor_label IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_title_trgm_idx ON public.records_c%d USING gin (title gin_trgm_ops) WHERE title IS NOT NULL`, colID, colID),
		fmt.Sprintf(`CREATE INDEX records_c%d_bm25_idx ON public.records_c%d USING bm25 (body) WITH (text_config='%s')`, colID, colID, indexTextConfig(p.TextConfig)),
		fmt.Sprintf(`CREATE INDEX records_c%d_title_bm25_idx ON public.records_c%d USING bm25 (title) WITH (text_config='%s')`, colID, colID, indexTextConfig(p.TextConfig)),
	}

	grantTbls := []string{
		fmt.Sprintf("records_c%d", colID),
		fmt.Sprintf("record_field_terms_c%d", colID),
	}

	if hasPassages {
		ddl = append(ddl,
			fmt.Sprintf(`CREATE TABLE public.passage_sets_c%d PARTITION OF public.passage_sets FOR VALUES IN (%d)`, colID, colID),
			fmt.Sprintf(`CREATE TABLE public.passages_c%d PARTITION OF public.passages FOR VALUES IN (%d)`, colID, colID),
			fmt.Sprintf(`ALTER TABLE public.passage_sets_c%d ADD CONSTRAINT fk_ps_rec_c%d FOREIGN KEY (collection_id, record_id) REFERENCES public.records_c%d(collection_id, id) ON DELETE CASCADE`, colID, colID, colID),
			fmt.Sprintf(`ALTER TABLE public.passages_c%d ADD CONSTRAINT fk_p_ps_c%d FOREIGN KEY (collection_id, set_id) REFERENCES public.passage_sets_c%d(collection_id, id) ON DELETE CASCADE`, colID, colID, colID),
			fmt.Sprintf(`CREATE INDEX passages_c%d_rec_idx ON public.passages_c%d (record_id)`, colID, colID),
			fmt.Sprintf(`CREATE INDEX passages_c%d_set_idx ON public.passages_c%d (set_id)`, colID, colID),
		)
		ddl = append(ddl, FilterIndexDDL(colID, p.TextConfig, false)...)
		grantTbls = append(grantTbls,
			fmt.Sprintf("passage_sets_c%d", colID),
			fmt.Sprintf("passages_c%d", colID),
		)
	}

	if hasVectors {
		ddl = append(ddl,
			fmt.Sprintf(`CREATE TABLE public.passage_bits_g%d PARTITION OF public.passage_bits FOR VALUES IN (%d)`, genID, genID),
			fmt.Sprintf(`CREATE TABLE public.passage_vectors_g%d PARTITION OF public.passage_vectors FOR VALUES IN (%d)`, genID, genID),
			fmt.Sprintf(`CREATE INDEX passage_bits_g%d_rec_idx ON public.passage_bits_g%d (record_id)`, genID, genID),
			fmt.Sprintf(`CREATE INDEX passage_bits_g%d_mod_idx ON public.passage_bits_g%d (modality)`, genID, genID),
			fmt.Sprintf(`CREATE INDEX passage_bits_g%d_k1_idx ON public.passage_bits_g%d (slot_k1) WHERE slot_k1 IS NOT NULL`, genID, genID),
			fmt.Sprintf(`CREATE INDEX passage_bits_g%d_k2_idx ON public.passage_bits_g%d (slot_k2) WHERE slot_k2 IS NOT NULL`, genID, genID),
			fmt.Sprintf(`CREATE INDEX passage_bits_g%d_b1_idx ON public.passage_bits_g%d (slot_b1) WHERE slot_b1 IS NOT NULL`, genID, genID),
			fmt.Sprintf(`CREATE INDEX passage_bits_g%d_occ_idx ON public.passage_bits_g%d (occurred_at DESC) WHERE occurred_at IS NOT NULL`, genID, genID),
			fmt.Sprintf(`CREATE INDEX passage_bits_g%d_tags_idx ON public.passage_bits_g%d USING gin (tags)`, genID, genID),
		)
		grantTbls = append(grantTbls,
			fmt.Sprintf("passage_bits_g%d", genID),
			fmt.Sprintf("passage_vectors_g%d", genID),
		)
	}

	for _, stmt := range ddl {
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return nil, fmt.Errorf("provision ddl [%s]: %w", stmt, err)
		}
	}

	if err := grantReadOnlyOnTablesTx(ctx, tx, grantTbls...); err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit collection provision: %w", err)
	}
	return s.GetCollection(ctx, p.Name)
}

func (s *Store) GetCollection(ctx context.Context, name string) (*Collection, error) {
	return s.getCollectionBy(ctx, `name = $1`, name)
}

func (s *Store) GetCollectionByID(ctx context.Context, id int) (*Collection, error) {
	return s.getCollectionBy(ctx, `id = $1`, id)
}

func (s *Store) getCollectionBy(ctx context.Context, whereSQL string, arg any) (*Collection, error) {
	var c Collection
	var schemaRaw, profilesRaw, enrichRaw, synRaw []byte
	var activeGen *int64
	err := s.Pool.QueryRow(ctx, `
		SELECT id, name, trust_domain, description, egress_allowed, valid_time_default,
		       source_epoch, epoch_seq, write_seq, last_reconciled_at,
		       field_schema, profiles, enrichment, synonyms, storage_class, text_config, field_terms_fastupdate,
		       profile_version, active_generation, created_at, updated_at, filter_index_ready_at IS NOT NULL
		FROM collections WHERE `+whereSQL, arg,
	).Scan(
		&c.ID, &c.Name, &c.TrustDomain, &c.Description, &c.EgressAllowed, &c.ValidTimeDefault,
		&c.SourceEpoch, &c.EpochSeq, &c.WriteSeq, &c.LastReconciledAt,
		&schemaRaw, &profilesRaw, &enrichRaw, &synRaw, &c.StorageClass, &c.TextConfig, &c.FieldTermsFastupdate,
		&c.ProfileVersion, &activeGen, &c.CreatedAt, &c.UpdatedAt, &c.FilterIndexReady,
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
	_ = json.Unmarshal(enrichRaw, &c.Enrichment)
	_ = json.Unmarshal(synRaw, &c.Synonyms)
	if c.FieldSchema == nil {
		c.FieldSchema = map[string]FieldDef{}
	}
	if c.Profiles == nil {
		c.Profiles = map[string]QueryProfile{}
	}
	if c.Synonyms == nil {
		c.Synonyms = map[string][]string{}
	}
	return &c, nil
}

func (s *Store) ListCollections(ctx context.Context) ([]Collection, error) {
	rows, err := s.Pool.Query(ctx, `
		SELECT id, name, trust_domain, description, egress_allowed, valid_time_default,
		       source_epoch, epoch_seq, write_seq, last_reconciled_at,
		       field_schema, profiles, enrichment, synonyms, storage_class, text_config, field_terms_fastupdate,
		       profile_version, active_generation, created_at, updated_at, filter_index_ready_at IS NOT NULL
		FROM collections ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []Collection
	for rows.Next() {
		var c Collection
		var schemaRaw, profilesRaw, enrichRaw, synRaw []byte
		var activeGen *int64
		if err := rows.Scan(
			&c.ID, &c.Name, &c.TrustDomain, &c.Description, &c.EgressAllowed, &c.ValidTimeDefault,
			&c.SourceEpoch, &c.EpochSeq, &c.WriteSeq, &c.LastReconciledAt,
			&schemaRaw, &profilesRaw, &enrichRaw, &synRaw, &c.StorageClass, &c.TextConfig, &c.FieldTermsFastupdate,
			&c.ProfileVersion, &activeGen, &c.CreatedAt, &c.UpdatedAt, &c.FilterIndexReady,
		); err != nil {
			return nil, err
		}
		if activeGen != nil {
			c.ActiveGeneration = *activeGen
		}
		_ = json.Unmarshal(schemaRaw, &c.FieldSchema)
		_ = json.Unmarshal(profilesRaw, &c.Profiles)
		_ = json.Unmarshal(enrichRaw, &c.Enrichment)
		_ = json.Unmarshal(synRaw, &c.Synonyms)
		if c.Synonyms == nil {
			c.Synonyms = map[string][]string{}
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// DeleteCollection atomically drops all collection leaf partitions, generation partitions, and collection metadata.
func (s *Store) DeleteCollection(ctx context.Context, colName string) error {
	s.ddlMu.Lock()
	defer s.ddlMu.Unlock()

	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('delphi_ddl'))`); err != nil {
		return fmt.Errorf("acquire ddl advisory lock: %w", err)
	}

	var colID int
	err = tx.QueryRow(ctx, `SELECT id FROM collections WHERE name = $1 FOR UPDATE`, colName).Scan(&colID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}

	genRows, err := tx.Query(ctx, `SELECT id FROM embedding_generations WHERE collection_id = $1`, colID)
	if err != nil {
		return err
	}
	var genIDs []int64
	for genRows.Next() {
		var gid int64
		if err := genRows.Scan(&gid); err != nil {
			genRows.Close()
			return err
		}
		genIDs = append(genIDs, gid)
	}
	genRows.Close()
	if err := genRows.Err(); err != nil {
		return err
	}

	if _, err := tx.Exec(ctx, `UPDATE collections SET active_generation = NULL WHERE id = $1`, colID); err != nil {
		return fmt.Errorf("clear active_generation: %w", err)
	}

	for _, gid := range genIDs {
		stmt := fmt.Sprintf(`DROP TABLE IF EXISTS public.passage_bits_g%d, public.passage_vectors_g%d`, gid, gid)
		if _, err := tx.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("drop generation %d partitions: %w", gid, err)
		}
	}

	dropCol := fmt.Sprintf(`DROP TABLE IF EXISTS public.passages_c%d, public.passage_sets_c%d, public.record_field_terms_c%d, public.records_c%d`, colID, colID, colID, colID)
	if _, err := tx.Exec(ctx, dropCol); err != nil {
		return fmt.Errorf("drop collection partitions: %w", err)
	}

	var hasIngestStatus bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('public.collection_ingest_status') IS NOT NULL`).Scan(&hasIngestStatus); err == nil && hasIngestStatus {
		if _, err := tx.Exec(ctx, `DELETE FROM public.collection_ingest_status WHERE collection_name = $1`, colName); err != nil {
			return fmt.Errorf("delete collection ingest status: %w", err)
		}
	}

	if _, err := tx.Exec(ctx, `DELETE FROM collections WHERE id = $1`, colID); err != nil {
		return fmt.Errorf("delete collection row: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit delete collection: %w", err)
	}

	s.InvalidateFreshness(colID)
	s.genModelMu.Lock()
	for _, gid := range genIDs {
		delete(s.genModelCache, gid)
	}
	s.genModelMu.Unlock()
	return nil
}

func nullableJSONB(raw json.RawMessage) any {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	return []byte(trimmed)
}

func allowedPerms(perm string) []string {
	switch perm {
	case "read":
		return []string{"read", "write", "admin"}
	case "write":
		return []string{"write", "admin"}
	default:
		return []string{perm}
	}
}

// UpsertGrant adds or updates a collection grant (including optional row-level scope_filter).
func (s *Store) UpsertGrant(ctx context.Context, colID int, g Grant) error {
	iss := strings.TrimRight(strings.TrimSpace(g.Issuer), "/")
	if iss == "" || g.PrincipalValue == "" {
		return fmt.Errorf("%w: issuer and principal_value required", ErrBadRequest)
	}
	_, err := s.Pool.Exec(ctx, `
		INSERT INTO collection_grants (collection_id, issuer, principal_type, principal_value, permission, scope_filter)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (collection_id, issuer, principal_type, principal_value, permission)
		DO UPDATE SET scope_filter = EXCLUDED.scope_filter`,
		colID, iss, g.PrincipalType, g.PrincipalValue, g.Permission, nullableJSONB(g.ScopeFilter))
	return err
}

// DeleteGrant removes a specific collection grant.
func (s *Store) DeleteGrant(ctx context.Context, colID int, g Grant) (bool, error) {
	iss := strings.TrimRight(strings.TrimSpace(g.Issuer), "/")
	tag, err := s.Pool.Exec(ctx, `
		DELETE FROM collection_grants
		WHERE collection_id = $1 AND issuer = $2 AND principal_type = $3 AND principal_value = $4 AND permission = $5`,
		colID, iss, g.PrincipalType, g.PrincipalValue, g.Permission)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

// UpsertNamespaceGrant creates or updates a delegated namespace prefix grant.
func (s *Store) UpsertNamespaceGrant(ctx context.Context, g NamespaceGrant) error {
	if !ValidNamespacePrefix(g.Prefix) {
		return fmt.Errorf("%w: invalid namespace prefix %q (must match ^[a-z0-9][a-z0-9._-]{0,61}[._-]$)", ErrBadRequest, g.Prefix)
	}
	iss := strings.TrimRight(strings.TrimSpace(g.Issuer), "/")
	if iss == "" || g.PrincipalValue == "" {
		return fmt.Errorf("%w: issuer and principal_value required", ErrBadRequest)
	}
	if g.PrincipalType != "subject" && g.PrincipalType != "role" {
		return fmt.Errorf("%w: invalid principal_type %q", ErrBadRequest, g.PrincipalType)
	}
	if g.Permission != "read" && g.Permission != "write" && g.Permission != "admin" {
		return fmt.Errorf("%w: invalid permission %q", ErrBadRequest, g.Permission)
	}
	_, err := s.Pool.Exec(ctx, `
		INSERT INTO namespace_grants (prefix, issuer, principal_type, principal_value, permission, max_egress_allowed, scope_filter)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (prefix, issuer, principal_type, principal_value, permission)
		DO UPDATE SET max_egress_allowed = EXCLUDED.max_egress_allowed,
		              scope_filter = EXCLUDED.scope_filter`,
		g.Prefix, iss, g.PrincipalType, g.PrincipalValue, g.Permission, g.MaxEgressAllowed, nullableJSONB(g.ScopeFilter))
	return err
}

// DeleteNamespaceGrant deletes a delegated namespace prefix grant.
func (s *Store) DeleteNamespaceGrant(ctx context.Context, g NamespaceGrant) (bool, error) {
	iss := strings.TrimRight(strings.TrimSpace(g.Issuer), "/")
	tag, err := s.Pool.Exec(ctx, `
		DELETE FROM namespace_grants
		WHERE prefix = $1 AND issuer = $2 AND principal_type = $3 AND principal_value = $4 AND permission = $5`,
		g.Prefix, iss, g.PrincipalType, g.PrincipalValue, g.Permission)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

// ListNamespaceGrants lists namespace grants, optionally filtered by exact prefix.
func (s *Store) ListNamespaceGrants(ctx context.Context, prefixFilter string) ([]NamespaceGrant, error) {
	var rows pgx.Rows
	var err error
	if prefixFilter != "" {
		rows, err = s.Pool.Query(ctx, `
			SELECT prefix, issuer, principal_type, principal_value, permission, max_egress_allowed, scope_filter
			FROM namespace_grants
			WHERE prefix = $1
			ORDER BY prefix, issuer, principal_type, principal_value, permission`, prefixFilter)
	} else {
		rows, err = s.Pool.Query(ctx, `
			SELECT prefix, issuer, principal_type, principal_value, permission, max_egress_allowed, scope_filter
			FROM namespace_grants
			ORDER BY prefix, issuer, principal_type, principal_value, permission`)
	}
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := []NamespaceGrant{}
	for rows.Next() {
		var g NamespaceGrant
		var raw []byte
		if err := rows.Scan(&g.Prefix, &g.Issuer, &g.PrincipalType, &g.PrincipalValue, &g.Permission, &g.MaxEgressAllowed, &raw); err != nil {
			return nil, err
		}
		if len(raw) > 0 && string(raw) != "null" {
			g.ScopeFilter = append(json.RawMessage(nil), raw...)
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

func normalizeIssuers(issuers []string) []string {
	seen := make(map[string]struct{}, len(issuers))
	out := make([]string, 0, len(issuers))
	for _, raw := range issuers {
		iss := strings.TrimRight(strings.TrimSpace(raw), "/")
		if iss == "" {
			continue
		}
		if _, ok := seen[iss]; !ok {
			seen[iss] = struct{}{}
			out = append(out, iss)
		}
	}
	return out
}

// MatchingNamespaceGrants returns all namespace grants matching colName and the principal for perm.
// issuers typically contains the verified concrete issuer and, when authenticated via an issuer
// template pattern, that configured template string as well.
func (s *Store) MatchingNamespaceGrants(ctx context.Context, colName string, issuers []string, subject string, roles []string, perm string) ([]MatchedGrant, error) {
	normIssuers := normalizeIssuers(issuers)
	if len(normIssuers) == 0 {
		return nil, nil
	}
	if roles == nil {
		roles = []string{}
	}
	allowed := allowedPerms(perm)

	rows, err := s.Pool.Query(ctx, `
		SELECT permission, max_egress_allowed, scope_filter
		FROM namespace_grants
		WHERE issuer = ANY($2)
		  AND permission = ANY($5)
		  AND (
		    (principal_type = 'subject' AND principal_value = $3)
		    OR (principal_type = 'role' AND principal_value = ANY($4))
		  )
		  AND (
		    $1 = prefix
		    OR (RIGHT(prefix, 1) IN ('.', '-', '_', '/') AND starts_with($1, prefix))
		  )`, colName, normIssuers, subject, roles, allowed)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []MatchedGrant
	for rows.Next() {
		var mg MatchedGrant
		var raw []byte
		mg.Source = "namespace"
		if err := rows.Scan(&mg.Permission, &mg.MaxEgressAllowed, &raw); err != nil {
			return nil, err
		}
		if len(raw) > 0 && string(raw) != "null" {
			mg.ScopeFilter = append(json.RawMessage(nil), raw...)
		}
		out = append(out, mg)
	}
	return out, rows.Err()
}

// MatchingGrantsForCollection returns all matching collection_grants AND namespace_grants for a principal.
func (s *Store) MatchingGrantsForCollection(ctx context.Context, colID int, colName string, issuers []string, subject string, roles []string, perm string) ([]MatchedGrant, error) {
	normIssuers := normalizeIssuers(issuers)
	if len(normIssuers) == 0 {
		return nil, nil
	}
	if roles == nil {
		roles = []string{}
	}
	allowed := allowedPerms(perm)

	var out []MatchedGrant
	if colID > 0 {
		rows, err := s.Pool.Query(ctx, `
			SELECT permission, scope_filter
			FROM collection_grants
			WHERE collection_id = $1
			  AND issuer = ANY($2)
			  AND permission = ANY($5)
			  AND (
			    (principal_type = 'subject' AND principal_value = $3)
			    OR (principal_type = 'role' AND principal_value = ANY($4))
			  )`, colID, normIssuers, subject, roles, allowed)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var mg MatchedGrant
			var raw []byte
			mg.Source = "collection"
			if err := rows.Scan(&mg.Permission, &raw); err != nil {
				rows.Close()
				return nil, err
			}
			if len(raw) > 0 && string(raw) != "null" {
				mg.ScopeFilter = append(json.RawMessage(nil), raw...)
			}
			out = append(out, mg)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}

	ng, err := s.MatchingNamespaceGrants(ctx, colName, normIssuers, subject, roles, perm)
	if err != nil {
		return nil, err
	}
	out = append(out, ng...)
	return out, nil
}

// HasPermission checks whether the principal (subject or any of its roles) holds the required permission.
// 'admin' implies 'write' and 'read'; 'write' implies 'read'.
func (s *Store) HasPermission(ctx context.Context, colID int, issuer, subject string, roles []string, perm string) (bool, error) {
	allowed := allowedPerms(perm)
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
		)`, colID, strings.TrimRight(strings.TrimSpace(issuer), "/"), subject, roles, allowed).Scan(&ok)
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

	if !col.HasVectors() || col.ActiveGeneration == 0 {
		f.PendingEmbedJobs = 0
		f.GenerationCoverage = 1.0
		return f, nil
	}
	if err := s.Pool.QueryRow(ctx, `
		SELECT count(*) FROM jobs
		WHERE collection_id = $1 AND job_kind = 'embed' AND status IN ('pending', 'processing')`,
		col.ID,
	).Scan(&f.PendingEmbedJobs); err != nil {
		return f, err
	}
	var totalPassages, embeddedPassages int64
	if col.HasPassages() {
		_ = s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s`, col.PassagesTable())).Scan(&totalPassages)
		_ = s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s`, col.BitsTable())).Scan(&embeddedPassages)
	}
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

// ValidCollectionName reports whether name is an acceptable collection name (also used to reject
// malformed NATS subjects up front instead of retrying a lookup that can never succeed).
func ValidCollectionName(name string) bool { return validColRe.MatchString(name) }
