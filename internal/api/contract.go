package api

import (
	"context"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
)

// FilterOp enumerates all supported typed filter operators.
type FilterOp string

const (
	OpEq          FilterOp = "eq"
	OpNeq         FilterOp = "neq"
	OpIn          FilterOp = "in"
	OpNotIn       FilterOp = "not_in"
	OpGt          FilterOp = "gt"
	OpGte         FilterOp = "gte"
	OpLt          FilterOp = "lt"
	OpLte         FilterOp = "lte"
	OpContainsAny FilterOp = "contains_any"
	OpContainsAll FilterOp = "contains_all"
	OpPrefix      FilterOp = "prefix"
	OpFuzzy       FilterOp = "fuzzy"
	OpExists      FilterOp = "exists"
)

// FilterNode is a recursive OpenAPI 3.0.3-safe filter AST with typed value fields (zero oneOf/prefixItems).
type FilterNode struct {
	And         []FilterNode `json:"and,omitempty" doc:"Logical AND over child predicates."`
	Or          []FilterNode `json:"or,omitempty" doc:"Logical OR over child predicates."`
	Not         *FilterNode  `json:"not,omitempty" doc:"Logical NOT over a child predicate."`
	Field       string       `json:"field,omitempty" doc:"Declared filterable field name."`
	Op          FilterOp     `json:"op,omitempty" enum:"eq,neq,in,not_in,gt,gte,lt,lte,contains_any,contains_all,prefix,fuzzy,exists" doc:"Comparison operator."`
	StringValue *string      `json:"string_value,omitempty" doc:"Scalar string operand."`
	BoolValue   *bool        `json:"bool_value,omitempty" doc:"Scalar boolean operand."`
	IntValue    *string      `json:"int_value,omitempty" doc:"Scalar 64-bit integer encoded as decimal string."`
	TimeValue   *time.Time   `json:"time_value,omitempty" doc:"UTC RFC 3339 timestamp operand."`
	Threshold   *float64     `json:"threshold,omitempty" doc:"Optional pg_trgm similarity threshold (0.05..1.0) for fuzzy operator."`
	Strings     []string     `json:"strings,omitempty" doc:"String list operand (max 256 items)."`
	Ints        []string     `json:"ints,omitempty" doc:"64-bit integer list encoded as decimal strings (max 256 items)."`
}

// SortSpec specifies deterministic ordering on a declared sortable field.
type SortSpec struct {
	Field string `json:"field" minLength:"1" doc:"Declared sortable field name."`
	Dir   string `json:"dir,omitempty" enum:"asc,desc" required:"false" doc:"Sort direction (defaults to desc)."`
}

// RecordLink represents a typed associative graph edge (HippoRAG 2 style).
type RecordLink struct {
	TargetCollection string            `json:"target_collection" minLength:"1"`
	TargetExternalID string            `json:"target_external_id" minLength:"1"`
	Relation         string            `json:"relation" minLength:"1" doc:"Edge label e.g. wikilink, reply_to, cites, mentions, entity."`
	Weight           float64           `json:"weight,omitempty" required:"false"`
	Evidence         map[string]string `json:"evidence,omitempty" doc:"Optional provenance evidence key-value pairs stored with the edge."`
}

// MediaAttachment references an external media object (SeaweedFS/S3 URI) for multimodal enrichment/indexing.
type MediaAttachment struct {
	MediaID    string  `json:"media_id,omitempty" required:"false"`
	URI        string  `json:"uri" minLength:"1"`
	MimeType   string  `json:"mime_type" minLength:"1"`
	SHA256     string  `json:"sha256,omitempty" required:"false"`
	Modality   string  `json:"modality,omitempty" enum:"image,pdf_page,audio_segment,video_segment" required:"false"`
	Enrich     string  `json:"enrich,omitempty" enum:"auto,never,force" required:"false"`
	Caption    *string `json:"caption,omitempty"`
	Transcript *string `json:"transcript,omitempty"`
	DurationMs int     `json:"duration_ms,omitempty" required:"false"`
	PageCount  int     `json:"page_count,omitempty" required:"false"`
	Width      int     `json:"width,omitempty" required:"false"`
	Height     int     `json:"height,omitempty" required:"false"`
}

// QueryMediaInput is a flat multimodal search query attachment (image/audio/video URI or base64 data).
type QueryMediaInput struct {
	URI        string `json:"uri,omitempty" required:"false"`
	MimeType   string `json:"mime_type,omitempty" required:"false"`
	DataBase64 string `json:"data_base64,omitempty" required:"false"`
}

// ExplicitChunk allows power callers (pharos, mnemo, orion) to supply pre-chunked passages with provenance.
type ExplicitChunk struct {
	ChunkID    string            `json:"chunk_id" minLength:"1"`
	Text       string            `json:"text" minLength:"1"`
	Provenance map[string]string `json:"provenance,omitempty"`
}

// FieldTermInput indexes one searchable metadata value or multivalued alias with an optional canonical entity ID.
type FieldTermInput struct {
	Field       string `json:"field" minLength:"1"`
	Value       string `json:"value" minLength:"1"`
	CanonicalID string `json:"canonical_id,omitempty" required:"false"`
}

// FieldFilterInput defines one mandatory field-scoped fuzzy/exact/prefix/substring filter evaluated independently of full-text ranking.
type FieldFilterInput struct {
	Field         string  `json:"field" minLength:"1" doc:"Target declared field name (e.g. sender_aliases)."`
	Op            string  `json:"op,omitempty" enum:"fuzzy,exact,prefix,substring" required:"false" doc:"Match operator (defaults to fuzzy)."`
	Value         string  `json:"value" minLength:"1" doc:"Value or alias to match."`
	Threshold     float64 `json:"threshold,omitempty" minimum:"0.05" maximum:"1" required:"false" doc:"Optional pg_trgm similarity threshold (defaults to field config or 0.35)."`
	MatchMode     string  `json:"match_mode,omitempty" enum:"auto,exact,prefix,substring,trigram" required:"false" doc:"Optional low-level match strategy override."`
	CaseFold      *bool   `json:"case_fold,omitempty" doc:"Override field case-folding behavior."`
	StripAccents  *bool   `json:"strip_accents,omitempty" doc:"Override field Unicode accent/diacritic stripping."`
	MaxCandidates int     `json:"max_candidates,omitempty" minimum:"1" maximum:"5000" required:"false" doc:"Bounded candidate cap for index scan (default 500, max 5000)."`
}

// FieldMatchDTO explains one matched field value, similarity score, and canonical entity ID on a search hit.
type FieldMatchDTO struct {
	Field        string  `json:"field"`
	MatchedValue string  `json:"matched_value"`
	CanonicalID  string  `json:"canonical_id,omitempty"`
	Similarity   float64 `json:"similarity"`
	MatchType    string  `json:"match_type" enum:"exact,prefix,substring,trigram,canonical_alias"`
}

// FuzzyExecutionDTO reports field-scoped fuzzy filter telemetry (latency, candidate counts, entities, fallback).
type FuzzyExecutionDTO struct {
	TimingMs         int    `json:"timing_ms"`
	CandidateCount   int    `json:"candidate_count"`
	ResolvedEntities int    `json:"resolved_entities"`
	FallbackUsed     string `json:"fallback_used,omitempty"`
}

// RecordPayload is the body for record upsert (used by both path-keyed and body-keyed routes).
type RecordPayload struct {
	Vector           []float32         `json:"vector,omitempty" minItems:"1" maxItems:"16000" doc:"One finite vector per record, required only in provided vector collections."`
	ExternalID       string            `json:"external_id" minLength:"1" maxLength:"512" doc:"Caller record ID (supports paths like notes/a/b.md on body-keyed routes)."`
	ParentExternalID *string           `json:"parent_external_id,omitempty" doc:"Optional parent record ID for tree-aware context assembly."`
	SourceEpoch      string            `json:"source_epoch" minLength:"1"`
	Version          string            `json:"version" pattern:"^[0-9]+$" doc:"Monotonic 64-bit integer version fence encoded as decimal string."`
	ContentHash      string            `json:"content_hash" minLength:"1"`
	MetaHash         string            `json:"meta_hash" minLength:"1"`
	ValidFrom        *time.Time        `json:"valid_from,omitempty"`
	ValidUntil       *time.Time        `json:"valid_until,omitempty"`
	Title            *string           `json:"title,omitempty"`
	Text             *string           `json:"text,omitempty"`
	Fields           map[string]string `json:"fields,omitempty"`
	FieldTerms       []FieldTermInput  `json:"field_terms,omitempty" doc:"Optional multivalued searchable field values / aliases with canonical entity IDs."`
	Tags             []string          `json:"tags,omitempty"`
	Chunks           []ExplicitChunk   `json:"chunks,omitempty"`
	Links            []RecordLink      `json:"links,omitempty"`
	Media            []MediaAttachment `json:"media,omitempty"`
	Chunking         string            `json:"chunking,omitempty" enum:"auto,explicit" required:"false"`
	SkipEmbedding    bool              `json:"skip_embedding,omitempty" required:"false"`
}

// UpsertResult reports atomic lexical visibility and async semantic status.
type UpsertResult struct {
	ExternalID     string `json:"external_id"`
	Status         string `json:"status" enum:"accepted,unchanged,ignored_stale"`
	Version        string `json:"version"`
	WriteSeq       string `json:"write_seq"`
	LexicalVisible bool   `json:"lexical_visible"`
	SemanticStatus string `json:"semantic_status" enum:"queued,reused,skipped,ready"`
	GenerationID   string `json:"generation_id"`
}

type RecordKeyRequest struct {
	ExternalID  string  `json:"external_id" minLength:"1" maxLength:"512"`
	SourceEpoch *string `json:"source_epoch,omitempty"`
	Version     *string `json:"version,omitempty" pattern:"^[0-9]+$"`
}

type BatchRecordsRequest struct {
	Items []RecordPayload `json:"items" minItems:"1" maxItems:"250"`
}

type BatchItemStatus struct {
	ExternalID string  `json:"external_id"`
	HTTPStatus int     `json:"http_status"`
	Status     string  `json:"status"`
	WriteSeq   *string `json:"write_seq,omitempty"`
	Error      *string `json:"error,omitempty"`
}

type BatchRecordsResult struct {
	Results []BatchItemStatus `json:"results" nullable:"false"`
}

type ReconcileOpenRequest struct {
	SourceEpoch  string `json:"source_epoch" minLength:"1"`
	MaxDeletePct int    `json:"max_delete_pct,omitempty" minimum:"0" maximum:"100" required:"false"`
}

type ReconcileSession struct {
	SessionID     string    `json:"session_id"`
	Collection    string    `json:"collection"`
	EpochSeq      string    `json:"epoch_seq"`
	StartWriteSeq string    `json:"start_write_seq"`
	Status        string    `json:"status" enum:"open,committed,aborted,expired"`
	ReceivedCount string    `json:"received_count"`
	PendingDelete string    `json:"pending_deletes"`
	ExpiresAt     time.Time `json:"expires_at"`
}

type ReconcileEntry struct {
	ExternalID  string `json:"external_id" minLength:"1"`
	Version     string `json:"version" pattern:"^[0-9]+$"`
	ContentHash string `json:"content_hash" minLength:"1"`
	MetaHash    string `json:"meta_hash" minLength:"1"`
}

type ReconcilePageRequest struct {
	PageSeq    int              `json:"page_seq" minimum:"1"`
	PageDigest string           `json:"page_digest" minLength:"1"`
	Entries    []ReconcileEntry `json:"entries" maxItems:"5000"`
}

type ReconcilePageResult struct {
	PageSeq       int    `json:"page_seq"`
	ReceivedCount string `json:"received_count"`
	MissingCount  int    `json:"missing_count"`
	StaleCount    int    `json:"stale_count"`
	OrphanDelta   int    `json:"orphan_delta"`
}

type ReconcileCommitRequest struct {
	ExpectedCount      string `json:"expected_count" pattern:"^[0-9]+$"`
	OverrideMassDelete bool   `json:"override_mass_delete,omitempty"`
}

type FacetRequest struct {
	Field       string `json:"field" minLength:"1"`
	Limit       int    `json:"limit,omitempty" minimum:"1" maximum:"100" required:"false"`
	Disjunctive bool   `json:"disjunctive,omitempty" required:"false"`
	Scope       string `json:"scope,omitempty" enum:"filter,query" required:"false" doc:"Facet count scope: filter (default) or query (scoped to matching query candidates)."`
}

type GroupByRequest struct {
	Field       string `json:"field" minLength:"1"`
	MaxPerGroup int    `json:"max_per_group,omitempty" minimum:"1" maximum:"20" required:"false"`
}

type SimilarToRequest struct {
	RecordExternalID string `json:"record_external_id" minLength:"1"`
	ExcludeSelf      bool   `json:"exclude_self,omitempty" required:"false"`
}

type GraphOptions struct {
	Hops            int     `json:"hops,omitempty" minimum:"0" maximum:"2" required:"false"`
	PPRAlpha        float64 `json:"ppr_alpha,omitempty" required:"false"`
	Boost           float64 `json:"boost,omitempty" required:"false"`
	CrossCollection bool    `json:"cross_collection,omitempty" required:"false"`
}

type JudgeRequest struct {
	Mode           string   `json:"mode,omitempty" enum:"relevance,answerability,rubric" required:"false"`
	Criteria       *string  `json:"criteria,omitempty"`
	MaxCandidates  int      `json:"max_candidates,omitempty" minimum:"1" maximum:"200" required:"false"`
	MaxTokens      int      `json:"max_tokens,omitempty" minimum:"256" maximum:"65536" required:"false"`
	DeadlineMs     int      `json:"deadline_ms,omitempty" minimum:"100" maximum:"30000" required:"false"`
	MinProbability *float64 `json:"min_probability,omitempty"`
	AbstainBelow   *float64 `json:"abstain_below,omitempty"`
}

// SearchRequest is the OpenAPI 3.0.3-safe single-collection search contract.
type SearchRequest struct {
	VectorQuery     []float32           `json:"vector_query,omitempty" minItems:"1" maxItems:"16000" doc:"Signed weights in the collection vector space. Sends no embedding request. Combine with text for hybrid retrieval."`
	Profile         string              `json:"profile,omitempty" required:"false"`
	Query           *string             `json:"query,omitempty"`
	Queries         []string            `json:"queries,omitempty" maxItems:"4"`
	QueryMedia      []QueryMediaInput   `json:"query_media,omitempty" maxItems:"4"`
	Modalities      []string            `json:"modalities,omitempty" maxItems:"5"`
	IncludeMedia    bool                `json:"include_media,omitempty" required:"false"`
	SimilarTo       *SimilarToRequest   `json:"similar_to,omitempty"`
	Mode            string              `json:"mode,omitempty" enum:"hybrid,lexical,semantic" required:"false"`
	Target          string              `json:"target,omitempty" enum:"passages,records" required:"false"`
	Limit           int                 `json:"limit,omitempty" minimum:"1" maximum:"100" required:"false"`
	Cursor          *string             `json:"cursor,omitempty"`
	View            string              `json:"view,omitempty" enum:"compact,full,ids_only" required:"false"`
	Filter          *string             `json:"filter,omitempty" doc:"Expression string filter; mutually exclusive with where."`
	Where           *FilterNode         `json:"where,omitempty" doc:"Structured typed AST filter; mutually exclusive with filter."`
	Filters         []FieldFilterInput  `json:"filters,omitempty" maxItems:"16" doc:"Mandatory field-scoped fuzzy/exact/prefix/substring filters evaluated independently of full-text ranking."`
	Refinements     map[string][]string `json:"refinements,omitempty" doc:"Dedicated facet refinement groups for disjunctive faceting."`
	AsOf            *time.Time          `json:"as_of,omitempty" doc:"Valid-time query timestamp."`
	Sort            []SortSpec          `json:"sort,omitempty" doc:"Optional explicit sort order; omitted means relevance order."`
	Facets          []FacetRequest      `json:"facets,omitempty" maxItems:"10"`
	GroupBy         *GroupByRequest     `json:"group_by,omitempty"`
	Graph           *GraphOptions       `json:"graph,omitempty"`
	Judge           *JudgeRequest       `json:"judge,omitempty"`
	Route           *bool               `json:"route,omitempty" doc:"Override profile pre-retrieval query routing (true enables, false bypasses)."`
	Explain         bool                `json:"explain,omitempty"`
	TypoTolerance   bool                `json:"typo_tolerance,omitempty" required:"false"`
	Prefix          bool                `json:"prefix,omitempty" required:"false"`
	ExpandNeighbors int                 `json:"expand_neighbors,omitempty" minimum:"0" maximum:"3" required:"false"`
	MMRDiversity    float64             `json:"mmr_diversity,omitempty" minimum:"0" maximum:"1" required:"false"`
	MaxPerSource    int                 `json:"max_per_source,omitempty" minimum:"0" maximum:"20" required:"false"`
	Stance          bool                `json:"stance,omitempty" required:"false"`
	UseLTR          *bool               `json:"use_ltr,omitempty"`
	MinWriteSeq     *string             `json:"min_write_seq,omitempty" pattern:"^[0-9]+$" doc:"Optional read-your-writes barrier; wait up to wait_ms until collection write_seq >= min_write_seq."`
	WaitMs          *int                `json:"wait_ms,omitempty" minimum:"0" maximum:"2000" doc:"Max milliseconds to wait for min_write_seq (0..2000; defaults to 500 when min_write_seq is set)."`
}

type ExpandedChunkDTO struct {
	ChunkID    string `json:"chunk_id"`
	ChunkIndex int    `json:"chunk_index"`
	Modality   string `json:"modality"`
	Text       string `json:"text"`
}

type StanceSummaryDTO struct {
	Label            string   `json:"label"`
	SupportingCount  int      `json:"supporting_count"`
	ConflictingCount int      `json:"conflicting_count"`
	UniqueSources    int      `json:"unique_sources"`
	TemporalSpan     string   `json:"temporal_span,omitempty"`
	Notes            []string `json:"notes,omitempty"`
}

type HitExplain struct {
	LexicalRank   *int     `json:"lexical_rank,omitempty"`
	LexicalBM25   *float64 `json:"lexical_bm25,omitempty"`
	VectorRank    *int     `json:"vector_rank,omitempty"`
	FP16Cosine    *float64 `json:"fp16_cosine,omitempty"`
	RRFScore      *float64 `json:"rrf_score,omitempty"`
	GraphBoost    *float64 `json:"graph_boost,omitempty"`
	JudgeRaw      *float64 `json:"judge_raw,omitempty"`
	JudgeProb     *float64 `json:"judge_prob,omitempty"`
	DecisionType  *string  `json:"decision_type,omitempty"`
	LTRScore      *float64 `json:"ltr_score,omitempty"`
	TitleCoverage *float64 `json:"title_coverage,omitempty"`
}

type SearchHit struct {
	VectorScore      *float64           `json:"vector_score,omitempty" doc:"Unfused inner product or cosine for a matching provided record vector."`
	Collection       string             `json:"collection,omitempty"`
	RecordExternalID string             `json:"record_external_id"`
	ChunkID          *string            `json:"chunk_id,omitempty"`
	Version          string             `json:"version"`
	Score            float64            `json:"score"`
	JudgeProb        *float64           `json:"judge_prob,omitempty"`
	Modality         string             `json:"modality,omitempty"`
	MediaURI         *string            `json:"media_uri,omitempty"`
	MediaMime        *string            `json:"media_mime,omitempty"`
	Locator          map[string]string  `json:"locator,omitempty"`
	Citation         string             `json:"citation,omitempty"`
	Title            *string            `json:"title,omitempty"`
	Snippet          *string            `json:"snippet,omitempty"`
	Text             *string            `json:"text,omitempty"`
	Fields           map[string]string  `json:"fields,omitempty"`
	Provenance       map[string]string  `json:"provenance,omitempty"`
	FieldMatches     []FieldMatchDTO    `json:"field_matches,omitempty"`
	ExpandedChunks   []ExpandedChunkDTO `json:"expanded_chunks,omitempty"`
	Explain          *HitExplain        `json:"explain,omitempty"`
}

type FacetBucket struct {
	Value string `json:"value"`
	Count int    `json:"count"`
}

type FacetResult struct {
	Domain    string        `json:"domain" enum:"lexical_match,filter_eligible,query_match"`
	Exact     bool          `json:"exact"`
	Truncated bool          `json:"truncated"`
	Buckets   []FacetBucket `json:"buckets" nullable:"false"`
}

type FreshnessInfo struct {
	IndexedWriteSeq    string  `json:"indexed_write_seq"`
	PendingEmbedJobs   int     `json:"pending_embed_jobs"`
	GenerationCoverage float64 `json:"generation_coverage"`
}

type RoutingInfo struct {
	Provider             string  `json:"provider"`
	ModelRev             string  `json:"model_revision"`
	Strategy             string  `json:"strategy" enum:"lexical,hybrid,semantic"`
	StrategyConfidence   float64 `json:"strategy_confidence"`
	NeedsRecencyProb     float64 `json:"needs_recency_prob"`
	NeedsGraphProb       float64 `json:"needs_graph_prob"`
	NeedsJudgeProb       float64 `json:"needs_judge_prob"`
	AppliedMode          string  `json:"applied_mode"`
	AppliedRecencyWeight float64 `json:"applied_recency_weight"`
	AppliedGraph         bool    `json:"applied_graph"`
	SkippedJudge         bool    `json:"skipped_judge"`
}

type TimingMs struct {
	Route      int `json:"route"`
	Lexical    int `json:"lexical"`
	QueryEmbed int `json:"query_embed"`
	Vector     int `json:"vector"`
	Graph      int `json:"graph"`
	Load       int `json:"load" doc:"Reading the text and fields of candidates and hits"`
	Judge      int `json:"judge"`
	Rank       int `json:"rank" doc:"Learned ranking and diversity"`
	Facets     int `json:"facets"`
	Total      int `json:"total"`
}

type ExecutionInfo struct {
	SearchID         string             `json:"search_id"`
	Outcome          string             `json:"outcome" enum:"ok,no_hits,abstain,degraded,unjudged"`
	Mode             string             `json:"mode"`
	Degraded         bool               `json:"degraded"`
	DegradedReason   *string            `json:"degraded_reason,omitempty"`
	VectorPath       string             `json:"vector_path" enum:"none,exact_fp16,split_bits_exact,split_bits_hnsw,record_exact"`
	CalibrationState string             `json:"calibration_state" enum:"none,calibrated"`
	CalibrationRev   *string            `json:"calibration_revision,omitempty"`
	JudgedCount      int                `json:"judged_count"`
	Underfilled      bool               `json:"underfilled"`
	ResolvedProfile  string             `json:"resolved_profile"`
	ProfileVersion   int                `json:"profile_version"`
	GenerationID     string             `json:"generation_id"`
	LTRModelVersion  *int               `json:"ltr_model_version,omitempty"`
	WriteSeq         string             `json:"write_seq,omitempty"`
	WaitedMs         int                `json:"waited_ms,omitempty"`
	Fresh            *bool              `json:"fresh,omitempty"`
	Freshness        FreshnessInfo      `json:"freshness"`
	Routing          *RoutingInfo       `json:"routing,omitempty"`
	Fuzzy            *FuzzyExecutionDTO `json:"fuzzy,omitempty"`
	TimingMs         TimingMs           `json:"timing_ms"`
}

type SearchResult struct {
	Hits          []SearchHit            `json:"hits" nullable:"false"`
	Facets        map[string]FacetResult `json:"facets,omitempty"`
	Stance        *StanceSummaryDTO      `json:"stance,omitempty"`
	NextCursor    *string                `json:"next_cursor,omitempty"`
	TotalEstimate *int                   `json:"total_estimate,omitempty"`
	Execution     ExecutionInfo          `json:"execution"`
}

// NewContractAPI constructs the Huma v2 contract server used for M0 OpenAPI 3.0.3 + roundtrip tests.
func NewContractAPI() (http.Handler, huma.API) {
	mux := http.NewServeMux()
	cfg := huma.DefaultConfig("Delphi Search & RAG API", "0.1.0")
	// Keep JSON only (drop Huma's default CBOR format so Rust progenitor sees 1 response content type).
	delete(cfg.Formats, "application/cbor")
	delete(cfg.Formats, "cbor")
	cfg.OpenAPIPath = "/openapi"
	cfg.Components.SecuritySchemes = map[string]*huma.SecurityScheme{
		"bearerAuth": {
			Type:         "http",
			Scheme:       "bearer",
			BearerFormat: "JWT",
			Description:  "Multi-issuer OIDC JWT (Keycloak aether, Keycloak seven30, Daimyo org issuers, or Meridian RFC 8693 exchanged token).",
		},
	}
	cfg.Security = []map[string][]string{
		{"bearerAuth": {}},
	}
	api := humago.New(mux, cfg)

	huma.Register(api, huma.Operation{
		OperationID: "upsertRecordByBody",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/records/upsert",
		Summary:     "Idempotent versioned record upsert (supports arbitrary external_id including paths)",
	}, func(ctx context.Context, in *struct {
		Col  string        `path:"col" pattern:"^[a-z0-9._-]+$"`
		Body RecordPayload `json:"body"`
	}) (*struct {
		Body UpsertResult
	}, error) {
		return &struct{ Body UpsertResult }{
			Body: UpsertResult{
				ExternalID:     in.Body.ExternalID,
				Status:         "accepted",
				Version:        in.Body.Version,
				WriteSeq:       "9007199254740995", // > 2^53-1 to verify decimal-string safety across TS/Python/Rust/Elixir/Go!
				LexicalVisible: true,
				SemanticStatus: "queued",
				GenerationID:   "1",
			},
		}, nil
	})

	huma.Register(api, huma.Operation{
		OperationID: "batchRecords",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/records/batch",
		Summary:     "Bulk record upsert (typed JSON array, max 250 items)",
	}, func(ctx context.Context, in *struct {
		Col  string              `path:"col" pattern:"^[a-z0-9._-]+$"`
		Body BatchRecordsRequest `json:"body"`
	}) (*struct {
		Body BatchRecordsResult
	}, error) {
		res := make([]BatchItemStatus, 0, len(in.Body.Items))
		ws := "9007199254740996"
		for _, item := range in.Body.Items {
			res = append(res, BatchItemStatus{
				ExternalID: item.ExternalID,
				HTTPStatus: http.StatusAccepted,
				Status:     "accepted",
				WriteSeq:   &ws,
			})
		}
		return &struct{ Body BatchRecordsResult }{Body: BatchRecordsResult{Results: res}}, nil
	})

	huma.Register(api, huma.Operation{
		OperationID: "deleteRecordByBody",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/records/delete",
		Summary:     "Tombstone delete by body (supports arbitrary external_id including paths)",
	}, func(ctx context.Context, in *struct {
		Col  string           `path:"col" pattern:"^[a-z0-9._-]+$"`
		Body RecordKeyRequest `json:"body"`
	}) (*struct {
		Body UpsertResult
	}, error) {
		v := "1"
		if in.Body.Version != nil {
			v = *in.Body.Version
		}
		return &struct{ Body UpsertResult }{
			Body: UpsertResult{
				ExternalID:     in.Body.ExternalID,
				Status:         "accepted",
				Version:        v,
				WriteSeq:       "9007199254740997",
				LexicalVisible: true,
				SemanticStatus: "skipped",
				GenerationID:   "1",
			},
		}, nil
	})

	huma.Register(api, huma.Operation{
		OperationID: "openReconcileSession",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/reconcile/sessions",
		Summary:     "Open a write-seq fenced reconciliation session",
	}, func(ctx context.Context, in *struct {
		Col  string               `path:"col" pattern:"^[a-z0-9._-]+$"`
		Body ReconcileOpenRequest `json:"body"`
	}) (*struct {
		Body ReconcileSession
	}, error) {
		return &struct{ Body ReconcileSession }{
			Body: ReconcileSession{
				SessionID:     "019b1234-0000-7000-8000-000000000001",
				Collection:    in.Col,
				EpochSeq:      "1",
				StartWriteSeq: "9007199254740995",
				Status:        "open",
				ReceivedCount: "0",
				PendingDelete: "0",
				ExpiresAt:     time.Date(2026, 12, 13, 2, 0, 0, 0, time.UTC),
			},
		}, nil
	})

	huma.Register(api, huma.Operation{
		OperationID: "uploadReconcilePage",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/reconcile/sessions/{session_id}/pages",
		Summary:     "Upload one sorted COLLATE C page for incremental range-diff",
	}, func(ctx context.Context, in *struct {
		Col       string               `path:"col" pattern:"^[a-z0-9._-]+$"`
		SessionID string               `path:"session_id"`
		Body      ReconcilePageRequest `json:"body"`
	}) (*struct {
		Body ReconcilePageResult
	}, error) {
		return &struct{ Body ReconcilePageResult }{
			Body: ReconcilePageResult{
				PageSeq:       in.Body.PageSeq,
				ReceivedCount: "1",
			},
		}, nil
	})

	huma.Register(api, huma.Operation{
		OperationID: "commitReconcileSession",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/reconcile/sessions/{session_id}/commit",
		Summary:     "Commit reconciliation session with expected_count and mass-delete guard",
	}, func(ctx context.Context, in *struct {
		Col       string                 `path:"col" pattern:"^[a-z0-9._-]+$"`
		SessionID string                 `path:"session_id"`
		Body      ReconcileCommitRequest `json:"body"`
	}) (*struct {
		Body ReconcileSession
	}, error) {
		return &struct{ Body ReconcileSession }{
			Body: ReconcileSession{
				SessionID:     in.SessionID,
				Collection:    in.Col,
				EpochSeq:      "1",
				StartWriteSeq: "9007199254740995",
				Status:        "committed",
				ReceivedCount: in.Body.ExpectedCount,
				PendingDelete: "0",
				ExpiresAt:     time.Date(2026, 12, 13, 2, 0, 0, 0, time.UTC),
			},
		}, nil
	})

	huma.Register(api, huma.Operation{
		OperationID: "searchCollection",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/search",
		Summary:     "Single-collection hybrid, lexical, semantic, or similar_to search",
	}, func(ctx context.Context, in *struct {
		Col  string        `path:"col" pattern:"^[a-z0-9._-]+$"`
		Body SearchRequest `json:"body"`
	}) (*struct {
		Body SearchResult
	}, error) {
		if in.Body.Filter != nil && in.Body.Where != nil {
			return nil, huma.Error422UnprocessableEntity("filter and where are mutually exclusive")
		}
		chunkID := "c0"
		title := "Dentist appointment confirmation"
		snippet := "Your <b>appointment</b> is confirmed"
		total := 1
		lexRank := 1
		bm25 := 9.84
		vecRank := 1
		cos := 0.842
		rrf := 0.0328
		return &struct{ Body SearchResult }{
			Body: SearchResult{
				Hits: []SearchHit{
					{
						RecordExternalID: "notes/health/dentist.md",
						ChunkID:          &chunkID,
						Version:          "9007199254740995",
						Score:            0.842,
						Title:            &title,
						Snippet:          &snippet,
						Fields:           map[string]string{"source_kind": "note"},
						Provenance:       map[string]string{"path": "notes/health/dentist.md"},
						Explain: &HitExplain{
							LexicalRank: &lexRank,
							LexicalBM25: &bm25,
							VectorRank:  &vecRank,
							FP16Cosine:  &cos,
							RRFScore:    &rrf,
						},
					},
				},
				Facets: map[string]FacetResult{
					"source_kind": {
						Domain:    "filter_eligible",
						Exact:     true,
						Truncated: false,
						Buckets:   []FacetBucket{{Value: "note", Count: 1}},
					},
				},
				TotalEstimate: &total,
				Execution: ExecutionInfo{
					SearchID:         "019b1234-0000-7000-8000-000000000099",
					Outcome:          "ok",
					Mode:             in.Body.Mode,
					Degraded:         false,
					VectorPath:       "split_bits_exact",
					CalibrationState: "none",
					JudgedCount:      0,
					Underfilled:      false,
					ResolvedProfile:  in.Body.Profile,
					ProfileVersion:   1,
					GenerationID:     "1",
					Freshness: FreshnessInfo{
						IndexedWriteSeq:    "9007199254740995",
						PendingEmbedJobs:   0,
						GenerationCoverage: 1.0,
					},
					TimingMs: TimingMs{
						Lexical:    5,
						QueryEmbed: 18,
						Vector:     24,
						Graph:      0,
						Judge:      0,
						Total:      47,
					},
				},
			},
		}, nil
	})

	return mux, api
}
