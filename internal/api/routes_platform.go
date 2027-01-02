package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/shedrachokonofua/delphi/internal/analytics"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/changes"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/eval"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/fuzzy"
	"github.com/shedrachokonofua/delphi/internal/graph"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/ltr"
	"github.com/shedrachokonofua/delphi/internal/rank"
	"github.com/shedrachokonofua/delphi/internal/recommend"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/sqlquery"
	"github.com/shedrachokonofua/delphi/internal/tagger"
)

// --- Context Assembly DTOs ---

type ContextRequest struct {
	RecordExternalID    string  `json:"record_external_id" minLength:"1"`
	ChunkID             *string `json:"chunk_id,omitempty" doc:"Omit for document-level context starting at chunk 0; supply for strict exact passage resolution (returns status=missing_passage if absent)."`
	ExpectedVersion     *string `json:"expected_version,omitempty" pattern:"^[0-9]+$" doc:"Optional 64-bit record version fence encoded as decimal string; mismatch returns status=stale_version."`
	ExpectedContentHash *string `json:"expected_content_hash,omitempty" doc:"Optional record content_hash fence; mismatch returns status=stale_version."`
	ExpandNeighbors     int     `json:"expand_neighbors,omitempty" minimum:"0" maximum:"5" required:"false"`
	IncludeParent       bool    `json:"include_parent,omitempty" required:"false"`
	MaxParentDepth      int     `json:"max_parent_depth,omitempty" minimum:"1" maximum:"4" required:"false"`
	MaxTokens           int     `json:"max_tokens,omitempty" minimum:"128" maximum:"32000" required:"false"`
}

type ContextResultDTO struct {
	Collection          string                    `json:"collection"`
	RecordExternalID    string                    `json:"record_external_id"`
	Status              string                    `json:"status" enum:"resolved,missing_passage,stale_version,not_found"`
	Version             string                    `json:"version"`
	ContentHash         string                    `json:"content_hash"`
	ExpectedVersion     *string                   `json:"expected_version,omitempty"`
	ExpectedContentHash *string                   `json:"expected_content_hash,omitempty"`
	RequestedChunkID    *string                   `json:"requested_chunk_id,omitempty"`
	MissingChunkID      *string                   `json:"missing_chunk_id,omitempty"`
	Title               *string                   `json:"title,omitempty"`
	Ancestors           []contextasm.AncestorItem `json:"ancestors" nullable:"false"`
	Chunks              []contextasm.ChunkItem    `json:"chunks" nullable:"false"`
	TotalTokens         int                       `json:"total_tokens"`
	Truncated           bool                      `json:"truncated"`
}

type PackContextItemDTO struct {
	RecordExternalID    string  `json:"record_external_id" minLength:"1"`
	ChunkID             *string `json:"chunk_id,omitempty"`
	ExpectedVersion     *string `json:"expected_version,omitempty" pattern:"^[0-9]+$"`
	ExpectedContentHash *string `json:"expected_content_hash,omitempty"`
	ExpandNeighbors     *int    `json:"expand_neighbors,omitempty" minimum:"0" maximum:"5"`
	IncludeParent       *bool   `json:"include_parent,omitempty"`
	MaxParentDepth      *int    `json:"max_parent_depth,omitempty" minimum:"1" maximum:"4"`
}

type PackedItemDTO struct {
	RecordExternalID    string                    `json:"record_external_id"`
	Status              string                    `json:"status" enum:"resolved,missing_passage,stale_version,not_found,budget_exceeded"`
	Version             string                    `json:"version"`
	ContentHash         string                    `json:"content_hash"`
	ExpectedVersion     *string                   `json:"expected_version,omitempty"`
	ExpectedContentHash *string                   `json:"expected_content_hash,omitempty"`
	RequestedChunkID    *string                   `json:"requested_chunk_id,omitempty"`
	MissingChunkID      *string                   `json:"missing_chunk_id,omitempty"`
	Title               *string                   `json:"title,omitempty"`
	Ancestors           []contextasm.AncestorItem `json:"ancestors" nullable:"false"`
	Chunks              []contextasm.ChunkItem    `json:"chunks" nullable:"false"`
	UsedTokens          int                       `json:"used_tokens"`
	Truncated           bool                      `json:"truncated"`
}

type PackResultDTO struct {
	Collection       string          `json:"collection"`
	Items            []PackedItemDTO `json:"items" nullable:"false"`
	TotalTokens      int             `json:"total_tokens"`
	DedupedChunks    int             `json:"deduped_chunks"`
	DedupedAncestors int             `json:"deduped_ancestors"`
	SkippedRecords   int             `json:"skipped_records"`
	MissingPassages  int             `json:"missing_passages"`
	StaleVersions    int             `json:"stale_versions"`
	Truncated        bool            `json:"truncated"`
	TimingMs         int             `json:"timing_ms"`
}

type PackContextRequest struct {
	Items           []PackContextItemDTO `json:"items" minItems:"1" maxItems:"50"`
	ExpandNeighbors int                  `json:"expand_neighbors,omitempty" minimum:"0" maximum:"5" required:"false"`
	IncludeParent   bool                 `json:"include_parent,omitempty" required:"false"`
	MaxParentDepth  int                  `json:"max_parent_depth,omitempty" minimum:"1" maximum:"4" required:"false"`
	MaxTokens       int                  `json:"max_tokens,omitempty" minimum:"128" maximum:"32000" required:"false"`
	Dedupe          *bool                `json:"dedupe,omitempty"`
}

type StartFieldReindexRequest struct {
	Fields    []string `json:"fields,omitempty" maxItems:"64" doc:"Target declared field names to reindex (empty = all fuzzy-enabled fields)."`
	BatchSize int      `json:"batch_size,omitempty" minimum:"10" maximum:"1000" required:"false" doc:"Records processed per keyset batch transaction (default 200)."`
	Sync      bool     `json:"sync,omitempty" required:"false" doc:"Execute inline before returning (for small collections and verification)."`
}

type FieldReindexRunDTO struct {
	RunID          string     `json:"run_id"`
	Collection     string     `json:"collection"`
	Fields         []string   `json:"fields" nullable:"false"`
	Status         string     `json:"status" enum:"pending,running,completed,failed"`
	LastRecordID   string     `json:"last_record_id"`
	RecordsScanned string     `json:"records_scanned"`
	RecordsUpdated string     `json:"records_updated"`
	TermsWritten   string     `json:"terms_written"`
	Error          string     `json:"error,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	CompletedAt    *time.Time `json:"completed_at,omitempty"`
}

type ListFieldReindexRunsResult struct {
	Runs []FieldReindexRunDTO `json:"runs" nullable:"false"`
}

// --- Feedback & Eval DTOs ---

type FeedbackRequest struct {
	InteractionID    string            `json:"interaction_id,omitempty" required:"false"`
	SearchID         *string           `json:"search_id,omitempty"`
	Collection       string            `json:"collection" minLength:"1"`
	RecordExternalID string            `json:"record_external_id" minLength:"1"`
	Dimension        string            `json:"dimension,omitempty" enum:"relevance,taste,intent,outcome" required:"false" doc:"Feedback dimension separating retrieval activity (relevance) from personal preference (taste/intent/outcome)."`
	Action           string            `json:"action" enum:"impression,click,save,read,skip,dismiss,thumbs_up,thumbs_down,cite,context_open,like,dislike,consider,buy,return,wear,abandon"`
	Polarity         *int              `json:"polarity,omitempty" minimum:"-1" maximum:"1"`
	Position         *int              `json:"position,omitempty"`
	Weight           float64           `json:"weight,omitempty" required:"false"`
	ContextTags      []string          `json:"context_tags,omitempty" maxItems:"16" doc:"Optional context labels (e.g. winter_footwear, japan_trip)."`
	ContextKey       string            `json:"context_key,omitempty" maxLength:"128" required:"false"`
	ExpiresAt        *time.Time        `json:"expires_at,omitempty" doc:"Optional expiration timestamp after which the signal is excluded."`
	SupersedesID     string            `json:"supersedes_id,omitempty" required:"false" doc:"Prior interaction_id replaced/corrected atomically by this event."`
	Metadata         map[string]string `json:"metadata,omitempty"`
}

type FeedbackResult struct {
	InteractionID string `json:"interaction_id"`
	Recorded      bool   `json:"recorded"`
}

type RetractFeedbackResult struct {
	InteractionID string `json:"interaction_id"`
	Retracted     bool   `json:"retracted"`
}

type UpsertGoldenSetRequest struct {
	Description string             `json:"description,omitempty" required:"false"`
	Queries     []eval.GoldenQuery `json:"queries"`
}

type StartEvalRequest struct {
	GoldenSetName string `json:"golden_set_name" minLength:"1"`
	Profile       string `json:"profile,omitempty" required:"false"`
	GenerationID  string `json:"generation_id,omitempty" pattern:"^[0-9]+$" required:"false"`
	Sync          bool   `json:"sync,omitempty" required:"false"`
}

type EvalRunResult struct {
	RunID         string     `json:"run_id"`
	Collection    string     `json:"collection"`
	GoldenSetName string     `json:"golden_set_name"`
	GenerationID  string     `json:"generation_id"`
	ProfileName   string     `json:"profile_name"`
	Status        string     `json:"status" enum:"pending,running,completed,failed"`
	QueryCount    int        `json:"query_count"`
	RecallAt10    *float64   `json:"recall_at_10,omitempty"`
	RecallAt120   *float64   `json:"recall_at_120,omitempty"`
	NDCGAt10      *float64   `json:"ndcg_at_10,omitempty"`
	MRR           *float64   `json:"mrr,omitempty"`
	ZeroHitRate   *float64   `json:"zero_hit_rate,omitempty"`
	P50Ms         *float64   `json:"p50_ms,omitempty"`
	P95Ms         *float64   `json:"p95_ms,omitempty"`
	Error         string     `json:"error,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	CompletedAt   *time.Time `json:"completed_at,omitempty"`
}

type ListEvalRunsResult struct {
	Runs []EvalRunResult `json:"runs" nullable:"false"`
}

// --- Blue/Green Generation & Tagger DTOs ---

type CreateGenerationRequest struct {
	EmbedModel     string `json:"embed_model,omitempty" required:"false"`
	LiteLLMModel   string `json:"litellm_model,omitempty" required:"false"`
	ChunkerVersion string `json:"chunker_version,omitempty" required:"false"`
}

type GenerationResult struct {
	GenerationID   string    `json:"generation_id"`
	Collection     string    `json:"collection"`
	EmbedModel     string    `json:"embed_model"`
	LiteLLMModel   string    `json:"litellm_model"`
	Dimensions     int       `json:"dimensions"`
	ChunkerVersion string    `json:"chunker_version"`
	Status         string    `json:"status" enum:"building,ready,active,retiring"`
	TotalPassages  string    `json:"total_passages"`
	EmbeddedCount  string    `json:"embedded_count"`
	PendingJobs    string    `json:"pending_jobs"`
	FailedJobs     string    `json:"failed_jobs"`
	CreatedAt      time.Time `json:"created_at"`
}

type ListGenerationsResult struct {
	Generations []GenerationResult `json:"generations" nullable:"false"`
}

type SetAutoTaggersRequest struct {
	Taggers []db.AutoTaggerConfig `json:"taggers"`
}

type AutoTaggersResult struct {
	Collection string                `json:"collection"`
	Taggers    []db.AutoTaggerConfig `json:"taggers" nullable:"false"`
}

// --- Federated Search DTOs ---

type FederatedTargetInput struct {
	Name    string      `json:"name" minLength:"1"`
	Profile string      `json:"profile,omitempty" required:"false"`
	Weight  float64     `json:"weight,omitempty" required:"false"`
	Reserve int         `json:"reserve,omitempty" minimum:"1" maximum:"100" required:"false"`
	Filter  *string     `json:"filter,omitempty"`
	Where   *FilterNode `json:"where,omitempty"`
}

type FederatedSearchRequest struct {
	Query            string                 `json:"query" minLength:"1"`
	Collections      []FederatedTargetInput `json:"collections" minItems:"1" maxItems:"12"`
	Limit            int                    `json:"limit,omitempty" minimum:"1" maximum:"100" required:"false"`
	MaxPerCollection int                    `json:"max_per_collection,omitempty" minimum:"1" maximum:"50" required:"false"`
	View             string                 `json:"view,omitempty" enum:"compact,full,ids_only" required:"false"`
	GlobalJudge      bool                   `json:"global_judge,omitempty" required:"false"`
	JudgeProvider    string                 `json:"judge_provider,omitempty" required:"false"`
	JudgeCriteria    string                 `json:"judge_criteria,omitempty" required:"false"`
	PartialFailure   string                 `json:"partial_failure,omitempty" enum:"allow,error" required:"false"`
	Explain          bool                   `json:"explain,omitempty" required:"false"`
}

type FederatedHitDTO struct {
	Collection       string            `json:"collection"`
	RecordExternalID string            `json:"record_external_id"`
	ChunkID          *string           `json:"chunk_id,omitempty"`
	Version          string            `json:"version"`
	Score            float64           `json:"score"`
	JudgeProb        *float64          `json:"judge_prob,omitempty"`
	Title            *string           `json:"title,omitempty"`
	Snippet          *string           `json:"snippet,omitempty"`
	Text             *string           `json:"text,omitempty"`
	Fields           map[string]string `json:"fields,omitempty"`
	Provenance       map[string]string `json:"provenance,omitempty"`
}

type CollectionStatusDTO struct {
	Collection string  `json:"collection"`
	Status     string  `json:"status" enum:"ok,degraded,error"`
	HitCount   int     `json:"hit_count"`
	Error      *string `json:"error,omitempty"`
	LatencyMs  int     `json:"latency_ms"`
}

type FederatedSearchResult struct {
	SearchID         string                `json:"search_id"`
	Hits             []FederatedHitDTO     `json:"hits" nullable:"false"`
	CollectionStatus []CollectionStatusDTO `json:"collection_status" nullable:"false"`
	EgressPermitted  bool                  `json:"egress_permitted"`
	Judged           bool                  `json:"judged"`
	TimingTotalMs    int                   `json:"timing_total_ms"`
}

// --- Personal Recommendation DTOs ---

type RecommendRequest struct {
	PositiveExternalIDs []string    `json:"positive_external_ids,omitempty"`
	NegativeExternalIDs []string    `json:"negative_external_ids,omitempty"`
	UseFeedbackProfile  bool        `json:"use_feedback_profile,omitempty" required:"false"`
	Dimensions          []string    `json:"dimensions,omitempty" maxItems:"4" doc:"Feedback dimensions to consume (defaults to ['taste']; excludes retrieval context_open/relevance by default)."`
	ContextTags         []string    `json:"context_tags,omitempty" maxItems:"16"`
	ContextKey          string      `json:"context_key,omitempty" maxLength:"128" required:"false"`
	Filter              *string     `json:"filter,omitempty"`
	Where               *FilterNode `json:"where,omitempty"`
	Limit               int         `json:"limit,omitempty" minimum:"1" maximum:"50" required:"false"`
	MMRDiversity        float64     `json:"mmr_diversity,omitempty" minimum:"0" maximum:"1" required:"false"`
	Novelty             float64     `json:"novelty,omitempty" minimum:"0" maximum:"1" required:"false"`
	TasteRubric         *string     `json:"taste_rubric,omitempty"`
	JudgeProvider       string      `json:"judge_provider,omitempty" required:"false"`
	ExcludeSeeds        bool        `json:"exclude_seeds,omitempty" required:"false"`
	ExactCoverage       bool        `json:"exact_coverage,omitempty" required:"false" doc:"Compute exact eligible/unembedded coverage counts (defaults false to avoid full collection scans on large corpora)."`
	Modalities          []string    `json:"modalities,omitempty" maxItems:"5"`
}

// --- Pure-Go Regularized LTR DTOs (Pillar 5) ---

type TrainLTRRequest struct {
	Profile     string  `json:"profile,omitempty" required:"false"`
	L2Lambda    float64 `json:"l2_lambda,omitempty" required:"false"`
	AutoPromote bool    `json:"auto_promote,omitempty" required:"false"`
}

type LTRModelDTO struct {
	ProfileName     string         `json:"profile_name"`
	Version         int            `json:"version"`
	Status          string         `json:"status" enum:"candidate,active,retired,rejected"`
	FeatureNames    []string       `json:"feature_names" nullable:"false"`
	Weights         []float64      `json:"weights" nullable:"false"`
	Bias            float64        `json:"bias"`
	TrainingPairs   int            `json:"training_pairs"`
	SourceCounts    map[string]int `json:"source_counts,omitempty"`
	BaselineNDCG10  *float64       `json:"baseline_ndcg_at_10,omitempty"`
	CandidateNDCG10 *float64       `json:"candidate_ndcg_at_10,omitempty"`
	Notes           string         `json:"notes,omitempty"`
	CreatedAt       time.Time      `json:"created_at"`
}

type ListLTRModelsResult struct {
	Models []LTRModelDTO `json:"models" nullable:"false"`
}

// --- Field-Scoped Fuzzy Matching & Canonical Entity Resolution DTOs (OpenAPI 3.0.3-safe) ---

type FieldMatchRequest struct {
	Query         string      `json:"query" minLength:"1" doc:"Prefix, substring, exact, or fuzzy text to match against the field."`
	MatchMode     string      `json:"match_mode,omitempty" enum:"auto,exact,prefix,substring,trigram" required:"false"`
	Threshold     float64     `json:"threshold,omitempty" minimum:"0.05" maximum:"1" required:"false"`
	CaseFold      *bool       `json:"case_fold,omitempty"`
	StripAccents  *bool       `json:"strip_accents,omitempty"`
	Deduplicate   bool        `json:"deduplicate,omitempty" required:"false" doc:"Collapse multiple matching aliases per canonical entity ID (or normalized value)."`
	MaxCandidates int         `json:"max_candidates,omitempty" minimum:"1" maximum:"5000" required:"false"`
	Limit         int         `json:"limit,omitempty" minimum:"1" maximum:"100" required:"false"`
	Cursor        *string     `json:"cursor,omitempty" doc:"Deterministic pagination cursor returned by a previous call."`
	Filter        *string     `json:"filter,omitempty" doc:"Optional record-level filter expression; mutually exclusive with where."`
	Where         *FilterNode `json:"where,omitempty" doc:"Optional structured record-level filter AST; mutually exclusive with filter."`
}

type FieldMatchItemDTO struct {
	Value           string   `json:"value"`
	NormalizedValue string   `json:"normalized_value"`
	CanonicalID     string   `json:"canonical_id,omitempty"`
	DisplayValue    string   `json:"display_value,omitempty"`
	Similarity      float64  `json:"similarity"`
	MatchType       string   `json:"match_type"`
	RecordCount     int      `json:"record_count"`
	Aliases         []string `json:"aliases,omitempty"`
}

type FieldMatchResult struct {
	Field           string              `json:"field"`
	NormalizedQuery string              `json:"normalized_query"`
	Matches         []FieldMatchItemDTO `json:"matches" nullable:"false"`
	NextCursor      *string             `json:"next_cursor,omitempty"`
	TotalCandidates int                 `json:"total_candidates"`
	FallbackUsed    string              `json:"fallback_used,omitempty"`
	TimingMs        int                 `json:"timing_ms"`
}

type FieldEntityInputDTO struct {
	FieldName    string            `json:"field_name" minLength:"1"`
	CanonicalID  string            `json:"canonical_id" minLength:"1"`
	DisplayValue string            `json:"display_value,omitempty" required:"false"`
	Aliases      []string          `json:"aliases" minItems:"1"`
	Metadata     map[string]string `json:"metadata,omitempty"`
}

type UpsertFieldEntitiesRequest struct {
	Entities []FieldEntityInputDTO `json:"entities" minItems:"1" maxItems:"2000"`
}

type UpsertFieldEntitiesResult struct {
	Collection string `json:"collection"`
	Upserted   int    `json:"upserted"`
}

type DeleteFieldEntityResult struct {
	Collection  string `json:"collection"`
	FieldName   string `json:"field_name"`
	CanonicalID string `json:"canonical_id"`
	Deleted     bool   `json:"deleted"`
}

type DeleteGenerationResult struct {
	GenerationID string `json:"generation_id"`
	Retired      bool   `json:"retired"`
}

// --- Delegated Namespace Grants DTOs (OpenAPI 3.0.3-safe) ---

type NamespaceGrantDTO struct {
	Prefix           string      `json:"prefix" pattern:"^[a-z0-9][a-z0-9._-]{0,61}[._-]$"`
	Issuer           string      `json:"issuer" minLength:"1"`
	PrincipalType    string      `json:"principal_type" enum:"subject,role"`
	PrincipalValue   string      `json:"principal_value" minLength:"1"`
	Permission       string      `json:"permission" enum:"read,write,admin"`
	MaxEgressAllowed bool        `json:"max_egress_allowed"`
	ScopeFilter      *FilterNode `json:"scope_filter,omitempty"`
}

type ListNamespaceGrantsResult struct {
	Grants []NamespaceGrantDTO `json:"grants" nullable:"false"`
}

type UpsertNamespaceGrantRequest struct {
	Prefix           string      `json:"prefix" pattern:"^[a-z0-9][a-z0-9._-]{0,61}[._-]$" doc:"Collection name prefix ending in '.', '_', or '-' (e.g. 'daimyo.')."`
	Issuer           string      `json:"issuer" minLength:"1" doc:"Concrete OIDC issuer URL or configured issuer pattern template."`
	PrincipalType    string      `json:"principal_type" enum:"subject,role"`
	PrincipalValue   string      `json:"principal_value" minLength:"1"`
	Permission       string      `json:"permission" enum:"read,write,admin"`
	MaxEgressAllowed bool        `json:"max_egress_allowed,omitempty" required:"false" doc:"Allows delegated namespace admins to set egress_allowed=true on collections under this prefix."`
	ScopeFilter      *FilterNode `json:"scope_filter,omitempty" doc:"Optional row-level scope filter AST supporting ${jwt.*} and ${iss.*} claim templates."`
}

type DeleteNamespaceGrantRequest struct {
	Prefix         string `json:"prefix" pattern:"^[a-z0-9][a-z0-9._-]{0,61}[._-]$"`
	Issuer         string `json:"issuer" minLength:"1"`
	PrincipalType  string `json:"principal_type" enum:"subject,role"`
	PrincipalValue string `json:"principal_value" minLength:"1"`
	Permission     string `json:"permission" enum:"read,write,admin"`
}

type DeleteNamespaceGrantResult struct {
	Prefix  string `json:"prefix"`
	Deleted bool   `json:"deleted"`
}

// --- Safe Analytical SQL DTOs (OpenAPI 3.0.3-safe: zero oneOf/prefixItems/any) ---

type SQLQueryRequest struct {
	SQL       string                    `json:"sql" minLength:"1" maxLength:"16384" doc:"Read-only PostgreSQL SELECT/WITH query (supports typed :name parameters and delphi_score(...) hybrid search macros)."`
	Params    map[string]sqlquery.Param `json:"params,omitempty" doc:"Typed named parameters bound natively via PostgreSQL $N placeholders (never interpolated; missing, unused, or mistyped params are rejected)."`
	MaxRows   int                       `json:"max_rows,omitempty" minimum:"1" maximum:"2000" required:"false" doc:"Max rows to return (default 500, max 2000)."`
	TimeoutMs int                       `json:"timeout_ms,omitempty" minimum:"100" maximum:"5000" required:"false" doc:"Statement timeout in milliseconds (default 2000, max 5000)."`
}

type SQLColumn struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type SQLCell struct {
	Kind        string     `json:"kind" enum:"null,string,int,float,bool,timestamp,strings,json"`
	StringValue *string    `json:"string_value,omitempty"`
	IntValue    *string    `json:"int_value,omitempty" doc:"64-bit integer encoded as decimal string."`
	FloatValue  *float64   `json:"float_value,omitempty"`
	BoolValue   *bool      `json:"bool_value,omitempty"`
	TimeValue   *time.Time `json:"time_value,omitempty"`
	Strings     []string   `json:"strings,omitempty"`
	JSONValue   *string    `json:"json_value,omitempty" doc:"JSON-encoded object/array value for json/jsonb columns."`
}

type SQLRow struct {
	Values []SQLCell `json:"values" nullable:"false"`
}

type MacroCoverageDTO struct {
	Macro        string   `json:"macro"`
	Collection   string   `json:"collection"`
	Eligible     int64    `json:"eligible"`
	Processed    int64    `json:"processed"`
	Excluded     int64    `json:"excluded"`
	Unembedded   int64    `json:"unembedded"`
	Capped       bool     `json:"capped"`
	Limit        int      `json:"limit,omitempty"`
	Exhaustive   bool     `json:"exhaustive"`
	DegradedLegs []string `json:"degraded_legs,omitempty"`
}

type SQLQueryResult struct {
	Columns    []SQLColumn        `json:"columns" nullable:"false"`
	Rows       []SQLRow           `json:"rows" nullable:"false"`
	RowCount   int                `json:"row_count"`
	Truncated  bool               `json:"truncated"`
	Exhaustive bool               `json:"exhaustive"`
	Coverage   []MacroCoverageDTO `json:"coverage,omitempty"`
	TimingMs   int                `json:"timing_ms"`
}

type SQLSchemaColumn struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Description string `json:"description,omitempty"`
}

type SQLSchemaTable struct {
	Name    string            `json:"name"`
	Aliases []string          `json:"aliases,omitempty"`
	Columns []SQLSchemaColumn `json:"columns" nullable:"false"`
}

type SQLSchemaResult struct {
	Collection string           `json:"collection,omitempty"`
	Tables     []SQLSchemaTable `json:"tables" nullable:"false"`
	Examples   []string         `json:"examples" nullable:"false"`
}

func (s *Server) registerPlatformRoutes(humaAPI huma.API) {
	// 1. Tree-Aware Context Assembly
	huma.Register(humaAPI, huma.Operation{
		OperationID: "assembleContext",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/context",
		Summary:     "Assemble context",
		Description: "Assemble tree-aware parent and neighbor chunk context fitted to max_tokens.",
		Tags:        []string{"Search"},
	}, func(ctx context.Context, in *struct {
		Col  string         `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body ContextRequest `json:"body"`
	}) (*struct{ Body ContextResultDTO }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		var expVer *int64
		if in.Body.ExpectedVersion != nil {
			v, perr := strconv.ParseInt(*in.Body.ExpectedVersion, 10, 64)
			if perr != nil {
				return nil, huma.Error422UnprocessableEntity("invalid expected_version")
			}
			expVer = &v
		}
		res, err := s.Context.Assemble(ctx, col, contextasm.Request{
			RecordExternalID:    in.Body.RecordExternalID,
			ChunkID:             in.Body.ChunkID,
			ExpectedVersion:     expVer,
			ExpectedContentHash: in.Body.ExpectedContentHash,
			ExpandNeighbors:     in.Body.ExpandNeighbors,
			IncludeParent:       in.Body.IncludeParent,
			MaxParentDepth:      in.Body.MaxParentDepth,
			MaxTokens:           in.Body.MaxTokens,
			MandatoryFilter:     dec.MandatoryFilter,
		})
		if errors.Is(err, contextasm.ErrNotFound) {
			return nil, huma.Error404NotFound("record not found")
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body ContextResultDTO }{Body: toContextResultDTO(res)}, nil
	})

	// 1b. Batch Context Packing (deduplicated cross-hit chunks & ancestors in <=3 batched queries)
	huma.Register(humaAPI, huma.Operation{
		OperationID: "packContext",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/context/pack",
		Summary:     "Batch pack context",
		Description: "Assemble deduplicated parent and neighbor chunk context across up to 50 ranked search hits in a single roundtrip fitted to max_tokens.",
		Tags:        []string{"Search"},
	}, func(ctx context.Context, in *struct {
		Col  string             `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body PackContextRequest `json:"body"`
	}) (*struct{ Body PackResultDTO }, error) {
		t0 := time.Now()
		col, dec, err := s.resolveCollectionAccess(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		items := make([]contextasm.PackItemInput, 0, len(in.Body.Items))
		for _, it := range in.Body.Items {
			var expVer *int64
			if it.ExpectedVersion != nil {
				v, perr := strconv.ParseInt(*it.ExpectedVersion, 10, 64)
				if perr != nil {
					return nil, huma.Error422UnprocessableEntity("invalid expected_version")
				}
				expVer = &v
			}
			items = append(items, contextasm.PackItemInput{
				RecordExternalID:    it.RecordExternalID,
				ChunkID:             it.ChunkID,
				ExpectedVersion:     expVer,
				ExpectedContentHash: it.ExpectedContentHash,
				ExpandNeighbors:     it.ExpandNeighbors,
				IncludeParent:       it.IncludeParent,
				MaxParentDepth:      it.MaxParentDepth,
			})
		}
		res, err := s.Context.Pack(ctx, col, contextasm.PackRequest{
			Items:           items,
			ExpandNeighbors: in.Body.ExpandNeighbors,
			IncludeParent:   in.Body.IncludeParent,
			MaxParentDepth:  in.Body.MaxParentDepth,
			MaxTokens:       in.Body.MaxTokens,
			Dedupe:          in.Body.Dedupe,
			MandatoryFilter: dec.MandatoryFilter,
		})
		if err != nil {
			s.Metrics.ObserveContextPack("error", 0, time.Since(t0))
			if errors.Is(err, contextasm.ErrBadRequest) {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			return nil, huma.Error500InternalServerError(err.Error())
		}
		s.Metrics.ObserveContextPack("ok", res.DedupedChunks, time.Since(t0))
		return &struct{ Body PackResultDTO }{Body: toPackResultDTO(res)}, nil
	})

	// 1c. Standalone Collection Freshness & Embedding Coverage
	huma.Register(humaAPI, huma.Operation{
		OperationID: "getCollectionCoverage",
		Method:      http.MethodGet,
		Path:        "/v1/collections/{col}/coverage",
		Summary:     "Get collection coverage",
		Description: "Return collection freshness, record/passage totals, embedded/unembedded counts, and pending/failed embed jobs.",
		Tags:        []string{"Collections"},
	}, func(ctx context.Context, in *struct {
		Col   string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Exact bool   `query:"exact" default:"true" doc:"Compute exact counts (default true); pass false for instant reltuples estimates (unscoped callers only; scoped callers always get exact tenant-filtered counts)."`
	}) (*struct{ Body db.CoverageStats }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		var scopeSQL string
		var scopeArgs []any
		if dec.MandatoryFilter != nil {
			compiled, cerr := filter.CompilePredicateOnly(col, dec.MandatoryFilter, "r", "r", 1)
			if cerr != nil {
				return nil, huma.Error500InternalServerError(cerr.Error())
			}
			scopeSQL, scopeArgs = compiled.SQL, compiled.Args
		}
		st, err := s.Store.GetCoverageScoped(ctx, col, in.Exact, scopeSQL, scopeArgs)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body db.CoverageStats }{Body: st}, nil
	})

	// 2. Durable Feedback & Impressions
	huma.Register(humaAPI, huma.Operation{
		OperationID: "recordFeedback",
		Method:      http.MethodPost,
		Path:        "/v1/feedback",
		Summary:     "Record feedback",
		Description: "Record deduplicated user or agent interaction feedback for evals and recommendations.",
		Tags:        []string{"Eval & Feedback"},
	}, func(ctx context.Context, in *struct {
		Body FeedbackRequest `json:"body"`
	}) (*struct{ Body FeedbackResult }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Body.Collection, "read")
		if err != nil {
			return nil, err
		}
		// Enforce row-level scope_filter on feedback target so scoped callers cannot probe or poison out-of-scope records.
		if dec.MandatoryFilter != nil {
			if _, gerr := s.Ingest.GetRecordScoped(ctx, col, in.Body.RecordExternalID, dec.MandatoryFilter); gerr != nil {
				if errors.Is(gerr, ingest.ErrNotFound) {
					return nil, huma.Error404NotFound("record not found")
				}
				return nil, huma.Error500InternalServerError(gerr.Error())
			}
		}
		iss, sub := "anonymous", "anonymous"
		if p, ok := auth.PrincipalFromContext(ctx); ok {
			iss, sub = p.Issuer, p.Subject
		}
		iid, ok, err := s.Eval.RecordFeedbackWithID(ctx, eval.FeedbackInput{
			InteractionID:    in.Body.InteractionID,
			SearchID:         in.Body.SearchID,
			CollectionID:     col.ID,
			RecordExternalID: in.Body.RecordExternalID,
			Issuer:           iss,
			Subject:          sub,
			Dimension:        in.Body.Dimension,
			Action:           in.Body.Action,
			Polarity:         in.Body.Polarity,
			Position:         in.Body.Position,
			Weight:           in.Body.Weight,
			ContextTags:      in.Body.ContextTags,
			ContextKey:       in.Body.ContextKey,
			ExpiresAt:        in.Body.ExpiresAt,
			SupersedesID:     in.Body.SupersedesID,
			Metadata:         in.Body.Metadata,
		})
		if errors.Is(err, eval.ErrNotFound) {
			return nil, huma.Error404NotFound(err.Error())
		}
		if errors.Is(err, eval.ErrBadRequest) {
			return nil, huma.Error422UnprocessableEntity(err.Error())
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body FeedbackResult }{Body: FeedbackResult{InteractionID: iid, Recorded: ok}}, nil
	})

	// 2b. Undo / Retract Feedback
	huma.Register(humaAPI, huma.Operation{
		OperationID: "retractFeedback",
		Method:      http.MethodPost,
		Path:        "/v1/feedback/{interaction_id}/retract",
		Summary:     "Retract feedback",
		Description: "Undo a previously recorded feedback event owned by the authenticated caller while preserving audit history.",
		Tags:        []string{"Eval & Feedback"},
	}, func(ctx context.Context, in *struct {
		InteractionID string `path:"interaction_id" minLength:"1" maxLength:"256"`
	}) (*struct{ Body RetractFeedbackResult }, error) {
		iss, sub := "anonymous", "anonymous"
		if p, ok := auth.PrincipalFromContext(ctx); ok {
			iss, sub = p.Issuer, p.Subject
		}
		retracted, err := s.Eval.RetractFeedback(ctx, iss, sub, in.InteractionID)
		if errors.Is(err, eval.ErrBadRequest) {
			return nil, huma.Error422UnprocessableEntity(err.Error())
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body RetractFeedbackResult }{Body: RetractFeedbackResult{InteractionID: in.InteractionID, Retracted: retracted}}, nil
	})

	// 2c. Correct / Supersede Feedback
	huma.Register(humaAPI, huma.Operation{
		OperationID: "correctFeedback",
		Method:      http.MethodPut,
		Path:        "/v1/feedback/{interaction_id}",
		Summary:     "Correct feedback",
		Description: "Atomically retract a prior feedback event and record a replacement event with supersedes_id set.",
		Tags:        []string{"Eval & Feedback"},
	}, func(ctx context.Context, in *struct {
		InteractionID string          `path:"interaction_id" minLength:"1" maxLength:"256"`
		Body          FeedbackRequest `json:"body"`
	}) (*struct{ Body FeedbackResult }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Body.Collection, "read")
		if err != nil {
			return nil, err
		}
		if dec.MandatoryFilter != nil {
			if _, gerr := s.Ingest.GetRecordScoped(ctx, col, in.Body.RecordExternalID, dec.MandatoryFilter); gerr != nil {
				if errors.Is(gerr, ingest.ErrNotFound) {
					return nil, huma.Error404NotFound("record not found")
				}
				return nil, huma.Error500InternalServerError(gerr.Error())
			}
		}
		iss, sub := "anonymous", "anonymous"
		if p, ok := auth.PrincipalFromContext(ctx); ok {
			iss, sub = p.Issuer, p.Subject
		}
		iid, ok, err := s.Eval.RecordFeedbackWithID(ctx, eval.FeedbackInput{
			InteractionID:    in.Body.InteractionID,
			SearchID:         in.Body.SearchID,
			CollectionID:     col.ID,
			RecordExternalID: in.Body.RecordExternalID,
			Issuer:           iss,
			Subject:          sub,
			Dimension:        in.Body.Dimension,
			Action:           in.Body.Action,
			Polarity:         in.Body.Polarity,
			Position:         in.Body.Position,
			Weight:           in.Body.Weight,
			ContextTags:      in.Body.ContextTags,
			ContextKey:       in.Body.ContextKey,
			ExpiresAt:        in.Body.ExpiresAt,
			SupersedesID:     in.InteractionID,
			Metadata:         in.Body.Metadata,
		})
		if errors.Is(err, eval.ErrNotFound) {
			return nil, huma.Error404NotFound(err.Error())
		}
		if errors.Is(err, eval.ErrBadRequest) {
			return nil, huma.Error422UnprocessableEntity(err.Error())
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body FeedbackResult }{Body: FeedbackResult{InteractionID: iid, Recorded: ok}}, nil
	})

	// 3. Golden Sets & Async P2 Evaluation
	huma.Register(humaAPI, huma.Operation{
		OperationID: "upsertGoldenSet",
		Method:      http.MethodPut,
		Path:        "/v1/collections/{col}/eval/sets/{name}",
		Summary:     "Upsert golden set",
		Description: "Create or update a server-side golden evaluation query set.",
		Tags:        []string{"Eval & Feedback"},
	}, func(ctx context.Context, in *struct {
		Col  string                 `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Name string                 `path:"name" pattern:"^[a-z0-9._-]{1,64}$"`
		Body UpsertGoldenSetRequest `json:"body"`
	}) (*struct{ Body eval.GoldenSet }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "write")
		if err != nil {
			return nil, err
		}
		gs, err := s.Eval.UpsertGoldenSet(ctx, col, in.Name, in.Body.Description, in.Body.Queries)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body eval.GoldenSet }{Body: *gs}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "startEvalRun",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/eval",
		Summary:     "Run evaluation",
		Description: "Run retrieval evaluation (Recall@10, Recall@120, nDCG@10, MRR, p95) against a golden set.",
		Tags:        []string{"Eval & Feedback"},
	}, func(ctx context.Context, in *struct {
		Col  string           `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body StartEvalRequest `json:"body"`
	}) (*struct{ Body EvalRunResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		var genID int64
		if in.Body.GenerationID != "" {
			genID, err = strconv.ParseInt(in.Body.GenerationID, 10, 64)
			if err != nil {
				return nil, huma.Error422UnprocessableEntity("invalid generation_id")
			}
		}
		run, err := s.Eval.StartEvalRun(ctx, col, in.Body.GoldenSetName, in.Body.Profile, genID, in.Body.Sync)
		if errors.Is(err, eval.ErrNotFound) {
			return nil, huma.Error404NotFound("golden set not found")
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body EvalRunResult }{Body: toEvalRunResult(run)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "listEvalRuns",
		Method:      http.MethodGet,
		Path:        "/v1/collections/{col}/eval",
		Summary:     "List eval runs",
		Description: "List recent evaluation runs for a collection.",
		Tags:        []string{"Eval & Feedback"},
	}, func(ctx context.Context, in *struct {
		Col string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
	}) (*struct{ Body ListEvalRunsResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		runs, err := s.Eval.ListEvalRuns(ctx, col, 25)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		out := make([]EvalRunResult, 0, len(runs))
		for i := range runs {
			out = append(out, toEvalRunResult(&runs[i]))
		}
		return &struct{ Body ListEvalRunsResult }{Body: ListEvalRunsResult{Runs: out}}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "getEvalRun",
		Method:      http.MethodGet,
		Path:        "/v1/collections/{col}/eval/{run_id}",
		Summary:     "Get eval run",
		Description: "Fetch a specific evaluation run result.",
		Tags:        []string{"Eval & Feedback"},
	}, func(ctx context.Context, in *struct {
		Col   string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		RunID string `path:"run_id"`
	}) (*struct{ Body EvalRunResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		rid, err := uuid.Parse(in.RunID)
		if err != nil {
			return nil, huma.Error422UnprocessableEntity("invalid run_id")
		}
		run, err := s.Eval.GetEvalRun(ctx, col, rid)
		if errors.Is(err, eval.ErrNotFound) {
			return nil, huma.Error404NotFound("eval run not found")
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body EvalRunResult }{Body: toEvalRunResult(run)}, nil
	})

	// 4. Blue/Green Embedding Generations & Declarative Auto-Taggers
	huma.Register(humaAPI, huma.Operation{
		OperationID: "listGenerations",
		Method:      http.MethodGet,
		Path:        "/v1/collections/{col}/generations",
		Summary:     "List generations",
		Description: "List embedding generations and backfill progress for a collection.",
		Tags:        []string{"Generations"},
	}, func(ctx context.Context, in *struct {
		Col string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
	}) (*struct{ Body ListGenerationsResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		gens, err := s.Store.ListGenerations(ctx, col)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		out := make([]GenerationResult, 0, len(gens))
		for i := range gens {
			out = append(out, toGenResult(&gens[i]))
		}
		return &struct{ Body ListGenerationsResult }{Body: ListGenerationsResult{Generations: out}}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "createGeneration",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/generations",
		Summary:     "Create generation",
		Description: "Create a blue/green embedding generation and enqueue P2 backfill.",
		Tags:        []string{"Generations"},
	}, func(ctx context.Context, in *struct {
		Col  string                  `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body CreateGenerationRequest `json:"body"`
	}) (*struct{ Body GenerationResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		embedModel := in.Body.EmbedModel
		if embedModel == "" {
			embedModel = s.EmbedModel
		}
		litellmModel := in.Body.LiteLLMModel
		if litellmModel == "" {
			litellmModel = s.LiteLLMMod
		}
		g, err := s.Store.CreateGeneration(ctx, col, embedModel, litellmModel, in.Body.ChunkerVersion)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body GenerationResult }{Body: toGenResult(g)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "promoteGeneration",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/generations/{gen}/promote",
		Summary:     "Promote generation",
		Description: "Atomically flip active_generation to a built generation (retains prior gen for rollback).",
		Tags:        []string{"Generations"},
	}, func(ctx context.Context, in *struct {
		Col   string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Gen   string `path:"gen" pattern:"^[0-9]+$"`
		Force bool   `query:"force" doc:"Allow promoting an incomplete building generation"`
	}) (*struct{ Body GenerationResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		genID, _ := strconv.ParseInt(in.Gen, 10, 64)
		g, err := s.Store.PromoteGeneration(ctx, col, genID, in.Force)
		if errors.Is(err, db.ErrNotFound) {
			return nil, huma.Error404NotFound("generation not found")
		}
		if errors.Is(err, db.ErrConflict) {
			return nil, huma.Error409Conflict(err.Error())
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body GenerationResult }{Body: toGenResult(g)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "retireGeneration",
		Method:      http.MethodDelete,
		Path:        "/v1/collections/{col}/generations/{gen}",
		Summary:     "Retire generation",
		Description: "Detach concurrently and drop an inactive generation's partitions.",
		Tags:        []string{"Generations"},
	}, func(ctx context.Context, in *struct {
		Col string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Gen string `path:"gen" pattern:"^[0-9]+$"`
	}) (*struct{ Body DeleteGenerationResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		genID, _ := strconv.ParseInt(in.Gen, 10, 64)
		err = s.Store.RetireGeneration(ctx, col, genID)
		if errors.Is(err, db.ErrNotFound) {
			return nil, huma.Error404NotFound("generation not found")
		}
		if errors.Is(err, db.ErrConflict) {
			return nil, huma.Error409Conflict(err.Error())
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body DeleteGenerationResult }{Body: DeleteGenerationResult{GenerationID: in.Gen, Retired: true}}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "setAutoTaggers",
		Method:      http.MethodPut,
		Path:        "/v1/collections/{col}/taggers",
		Summary:     "Configure taggers",
		Description: "Configure declarative async derived.* auto-taggers for a collection (admin only).",
		Tags:        []string{"Collections"},
	}, func(ctx context.Context, in *struct {
		Col  string                `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body SetAutoTaggersRequest `json:"body"`
	}) (*struct{ Body AutoTaggersResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		if err := s.Store.SetAutoTaggers(ctx, col.ID, in.Body.Taggers); err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		tgs := in.Body.Taggers
		if tgs == nil {
			tgs = []db.AutoTaggerConfig{}
		}
		return &struct{ Body AutoTaggersResult }{Body: AutoTaggersResult{Collection: col.Name, Taggers: tgs}}, nil
	})

	// 5. Federated Multi-Collection Search
	huma.Register(humaAPI, huma.Operation{
		OperationID: "searchFederated",
		Method:      http.MethodPost,
		Path:        "/v1/search/federated",
		Summary:     "Federated search",
		Description: "Search across multiple authorized collections with per-collection reserves and egress intersection.",
		Tags:        []string{"Search"},
	}, func(ctx context.Context, in *struct {
		Body FederatedSearchRequest `json:"body"`
	}) (*struct{ Body FederatedSearchResult }, error) {
		targets := make([]search.FederatedTarget, 0, len(in.Body.Collections))
		for _, tc := range in.Body.Collections {
			col, dec, err := s.resolveSearchAccess(ctx, tc.Name)
			if err != nil {
				return nil, err
			}
			wn, err := convertFilterNode(tc.Where)
			if err != nil {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			targets = append(targets, search.FederatedTarget{
				Collection:      col,
				Profile:         tc.Profile,
				Weight:          tc.Weight,
				Reserve:         tc.Reserve,
				FilterExpr:      tc.Filter,
				Where:           wn,
				MandatoryFilter: dec.MandatoryFilter,
				ScopeHash:       dec.ScopeHash,
			})
		}
		freq := search.FederatedRequest{
			Query:            in.Body.Query,
			Targets:          targets,
			Limit:            in.Body.Limit,
			MaxPerCollection: in.Body.MaxPerCollection,
			View:             in.Body.View,
			GlobalJudge:      in.Body.GlobalJudge,
			JudgeProvider:    in.Body.JudgeProvider,
			JudgeCriteria:    in.Body.JudgeCriteria,
			PartialFailure:   in.Body.PartialFailure,
			Explain:          in.Body.Explain,
		}
		if p, ok := auth.PrincipalFromContext(ctx); ok {
			freq.CallerIssuer, freq.CallerSubject = p.Issuer, p.Subject
		}
		resp, err := s.Search.SearchFederated(ctx, freq)
		if failed := searchError(ctx, err); failed != nil {
			return nil, failed
		}
		hits := make([]FederatedHitDTO, 0, len(resp.Hits))
		for _, h := range resp.Hits {
			hits = append(hits, FederatedHitDTO{
				Collection:       h.Collection,
				RecordExternalID: h.RecordExternalID,
				ChunkID:          h.ChunkID,
				Version:          strconv.FormatInt(h.Version, 10),
				Score:            h.Score,
				JudgeProb:        h.JudgeProb,
				Title:            h.Title,
				Snippet:          h.Snippet,
				Text:             h.Text,
				Fields:           h.Fields,
				Provenance:       h.Provenance,
			})
		}
		statuses := make([]CollectionStatusDTO, 0, len(resp.CollectionStatus))
		for _, st := range resp.CollectionStatus {
			statuses = append(statuses, CollectionStatusDTO{
				Collection: st.Collection,
				Status:     st.Status,
				HitCount:   st.HitCount,
				Error:      st.Error,
				LatencyMs:  st.LatencyMs,
			})
		}
		return &struct{ Body FederatedSearchResult }{
			Body: FederatedSearchResult{
				SearchID:         resp.SearchID,
				Hits:             hits,
				CollectionStatus: statuses,
				EgressPermitted:  resp.EgressPermitted,
				Judged:           resp.Judged,
				TimingTotalMs:    resp.TimingTotalMs,
			},
		}, nil
	})

	// 6. Unified Personal Recommendations
	huma.Register(humaAPI, huma.Operation{
		OperationID: "recommendCollection",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/recommend",
		Summary:     "Recommend",
		Description: "Personal recommendations using positive/negative seeds, feedback profile, MMR diversity, novelty, and optional taste rubric Judge.",
		Tags:        []string{"Search"},
	}, func(ctx context.Context, in *struct {
		Col  string           `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body RecommendRequest `json:"body"`
	}) (*struct{ Body recommend.RecommendResult }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		wn, err := convertFilterNode(in.Body.Where)
		if err != nil {
			return nil, huma.Error422UnprocessableEntity(err.Error())
		}
		iss, sub := "", ""
		if p, ok := auth.PrincipalFromContext(ctx); ok {
			iss, sub = p.Issuer, p.Subject
		}
		res, err := s.Recommend.Recommend(ctx, col, recommend.Request{
			PositiveExternalIDs: in.Body.PositiveExternalIDs,
			NegativeExternalIDs: in.Body.NegativeExternalIDs,
			UseFeedbackProfile:  in.Body.UseFeedbackProfile,
			Dimensions:          in.Body.Dimensions,
			ContextTags:         in.Body.ContextTags,
			ContextKey:          in.Body.ContextKey,
			Issuer:              iss,
			Subject:             sub,
			FilterExpr:          in.Body.Filter,
			Where:               wn,
			MandatoryFilter:     dec.MandatoryFilter,
			ScopeHash:           dec.ScopeHash,
			Limit:               in.Body.Limit,
			MMRDiversity:        in.Body.MMRDiversity,
			Novelty:             in.Body.Novelty,
			TasteRubric:         in.Body.TasteRubric,
			JudgeProvider:       in.Body.JudgeProvider,
			ExcludeSeeds:        in.Body.ExcludeSeeds,
			ExactCoverage:       in.Body.ExactCoverage,
			Modalities:          in.Body.Modalities,
		})
		if errors.Is(err, recommend.ErrBadRequest) {
			return nil, huma.Error422UnprocessableEntity(err.Error())
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body recommend.RecommendResult }{Body: *res}, nil
	})

	// 7. Delegated Namespace Grants (Global Admin Only)
	huma.Register(humaAPI, huma.Operation{
		OperationID: "listNamespaceGrants",
		Method:      http.MethodGet,
		Path:        "/v1/namespace-grants",
		Summary:     "List namespace grants",
		Description: "List delegated collection-prefix namespace grants (global admin only).",
		Tags:        []string{"Admin"},
	}, func(ctx context.Context, in *struct {
		Prefix string `query:"prefix" required:"false"`
	}) (*struct{ Body ListNamespaceGrantsResult }, error) {
		if err := s.requireGlobalAdmin(ctx); err != nil {
			return nil, err
		}
		grants, err := s.Store.ListNamespaceGrants(ctx, in.Prefix)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		out := make([]NamespaceGrantDTO, 0, len(grants))
		for _, g := range grants {
			out = append(out, NamespaceGrantDTO{
				Prefix:           g.Prefix,
				Issuer:           g.Issuer,
				PrincipalType:    g.PrincipalType,
				PrincipalValue:   g.PrincipalValue,
				Permission:       g.Permission,
				MaxEgressAllowed: g.MaxEgressAllowed,
				ScopeFilter:      decodeScopeFilterDTO(g.ScopeFilter),
			})
		}
		return &struct{ Body ListNamespaceGrantsResult }{Body: ListNamespaceGrantsResult{Grants: out}}, nil
	})

	type RedriveIngestDLQRequest struct {
		Collection string `json:"collection,omitempty" required:"false"`
		Limit      int    `json:"limit,omitempty" minimum:"1" maximum:"1000" required:"false"`
	}
	type RedriveIngestDLQResult struct {
		Redriven  int `json:"redriven"`
		Skipped   int `json:"skipped"`
		Remaining int `json:"remaining"`
	}

	huma.Register(humaAPI, huma.Operation{
		OperationID: "redriveIngestDLQ",
		Method:      http.MethodPost,
		Path:        "/v1/admin/ingest/dlq/redrive",
		Summary:     "Redrive JetStream ingest DLQ",
		Description: "Republish dead-lettered NATS JetStream ingest messages from DELPHI_INGEST_DLQ back to DELPHI_INGEST (global admin only).",
		Tags:        []string{"Admin"},
	}, func(ctx context.Context, in *struct {
		Body RedriveIngestDLQRequest `json:"body"`
	}) (*struct {
		Body RedriveIngestDLQResult
	}, error) {
		if err := s.requireGlobalAdmin(ctx); err != nil {
			return nil, err
		}
		if s.DLQRedriver == nil {
			return nil, huma.Error503ServiceUnavailable("NATS JetStream ingest consumer is not enabled")
		}
		res, err := s.DLQRedriver.RedriveDLQ(ctx, in.Body.Collection, in.Body.Limit)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body RedriveIngestDLQResult }{
			Body: RedriveIngestDLQResult{
				Redriven:  res.Redriven,
				Skipped:   res.Skipped,
				Remaining: res.Remaining,
			},
		}, nil
	})

	type CollectionIngestStatusResult struct {
		Collection   string     `json:"collection"`
		StorageClass string     `json:"storage_class"`
		RecordCount  int64      `json:"record_count"`
		WriteSeq     string     `json:"write_seq"`
		PendingJobs  int64      `json:"pending_jobs"`
		FailedJobs   int64      `json:"failed_jobs"`
		DLQCount     int64      `json:"dlq_count"`
		LastStream   string     `json:"last_stream,omitempty"`
		LastOp       string     `json:"last_op,omitempty"`
		LastSource   string     `json:"last_source,omitempty"`
		LastError    string     `json:"last_error,omitempty"`
		LastErrorAt  *time.Time `json:"last_error_at,omitempty"`
		UpdatedAt    *time.Time `json:"updated_at,omitempty"`
	}

	huma.Register(humaAPI, huma.Operation{
		OperationID: "getCollectionIngestStatus",
		Method:      http.MethodGet,
		Path:        "/v1/collections/{col}/ingest-status",
		Summary:     "Get collection ingest/control status",
		Description: "Return persisted DELPHI_INGEST / DELPHI_CONTROL error state, DLQ count, job backlog, and live record count for a collection.",
		Tags:        []string{"Collections"},
	}, func(ctx context.Context, in *struct {
		Col string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
	}) (*struct {
		Body CollectionIngestStatusResult
	}, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		st, err := s.Store.GetCollectionIngestStatus(ctx, col.Name)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		var recCount, pendingJobs, failedJobs int64
		_ = s.Store.Pool.QueryRow(ctx, "SELECT count(*) FROM public."+col.RecordsTable()+" WHERE NOT deleted").Scan(&recCount)
		_ = s.Store.Pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE collection_id = $1 AND status IN ('pending', 'processing')`, col.ID).Scan(&pendingJobs)
		_ = s.Store.Pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE collection_id = $1 AND status = 'failed'`, col.ID).Scan(&failedJobs)
		wseq, _ := s.Store.GetCollectionWriteSeq(ctx, col)
		return &struct{ Body CollectionIngestStatusResult }{
			Body: CollectionIngestStatusResult{
				Collection:   col.Name,
				StorageClass: col.EffectiveStorageClass(),
				RecordCount:  recCount,
				WriteSeq:     strconv.FormatInt(wseq, 10),
				PendingJobs:  pendingJobs,
				FailedJobs:   failedJobs,
				DLQCount:     st.DLQCount,
				LastStream:   st.Stream,
				LastOp:       st.LastOp,
				LastSource:   st.LastSource,
				LastError:    st.LastError,
				LastErrorAt:  st.LastErrorAt,
				UpdatedAt:    st.UpdatedAt,
			},
		}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "upsertNamespaceGrant",
		Method:      http.MethodPut,
		Path:        "/v1/namespace-grants",
		Summary:     "Upsert namespace grant",
		Description: "Create or update a delegated collection-prefix namespace grant (global admin only).",
		Tags:        []string{"Admin"},
	}, func(ctx context.Context, in *struct {
		Body UpsertNamespaceGrantRequest `json:"body"`
	}) (*struct{ Body NamespaceGrantDTO }, error) {
		if err := s.requireGlobalAdmin(ctx); err != nil {
			return nil, err
		}
		scopeJSON, err := encodeScopeFilter(in.Body.ScopeFilter)
		if err != nil {
			return nil, huma.Error422UnprocessableEntity(err.Error())
		}
		if err := s.Store.UpsertNamespaceGrant(ctx, db.NamespaceGrant{
			Prefix:           in.Body.Prefix,
			Issuer:           in.Body.Issuer,
			PrincipalType:    in.Body.PrincipalType,
			PrincipalValue:   in.Body.PrincipalValue,
			Permission:       in.Body.Permission,
			MaxEgressAllowed: in.Body.MaxEgressAllowed,
			ScopeFilter:      scopeJSON,
		}); err != nil {
			if errors.Is(err, db.ErrBadRequest) {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body NamespaceGrantDTO }{
			Body: NamespaceGrantDTO{
				Prefix:           in.Body.Prefix,
				Issuer:           in.Body.Issuer,
				PrincipalType:    in.Body.PrincipalType,
				PrincipalValue:   in.Body.PrincipalValue,
				Permission:       in.Body.Permission,
				MaxEgressAllowed: in.Body.MaxEgressAllowed,
				ScopeFilter:      in.Body.ScopeFilter,
			},
		}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "deleteNamespaceGrant",
		Method:      http.MethodDelete,
		Path:        "/v1/namespace-grants",
		Summary:     "Delete namespace grant",
		Description: "Revoke a delegated collection-prefix namespace grant (global admin only).",
		Tags:        []string{"Admin"},
	}, func(ctx context.Context, in *struct {
		Body DeleteNamespaceGrantRequest `json:"body"`
	}) (*struct{ Body DeleteNamespaceGrantResult }, error) {
		if err := s.requireGlobalAdmin(ctx); err != nil {
			return nil, err
		}
		deleted, err := s.Store.DeleteNamespaceGrant(ctx, db.NamespaceGrant{
			Prefix:         in.Body.Prefix,
			Issuer:         in.Body.Issuer,
			PrincipalType:  in.Body.PrincipalType,
			PrincipalValue: in.Body.PrincipalValue,
			Permission:     in.Body.Permission,
		})
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body DeleteNamespaceGrantResult }{
			Body: DeleteNamespaceGrantResult{Prefix: in.Body.Prefix, Deleted: deleted},
		}, nil
	})

	// 8. Safe Analytical SQL + Hybrid Search Macros
	huma.Register(humaAPI, huma.Operation{
		OperationID: "queryCollectionSQL",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/sql",
		Summary:     "Query collection SQL",
		Description: "Execute a safe read-only analytical PostgreSQL SELECT/WITH query over a collection's logical records & links views (supports delphi_score(...) hybrid search macros).",
		Tags:        []string{"SQL"},
	}, func(ctx context.Context, in *struct {
		Col  string          `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body SQLQueryRequest `json:"body"`
	}) (*struct{ Body SQLQueryResult }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		readable, err := s.listAuthorizedCollections(ctx)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		ac := sqlquery.AuthorizedCollection{
			Collection:      col,
			MandatoryFilter: dec.MandatoryFilter,
			ScopeHash:       dec.ScopeHash,
		}
		res, err := s.SQL.QueryCollection(ctx, ac, readable, sqlquery.QueryRequest{
			SQL:       in.Body.SQL,
			Params:    in.Body.Params,
			MaxRows:   in.Body.MaxRows,
			TimeoutMs: in.Body.TimeoutMs,
		})
		if err != nil {
			return nil, mapSQLErr(err)
		}
		return &struct{ Body SQLQueryResult }{Body: toSQLQueryResult(res)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "getCollectionSQLSchema",
		Method:      http.MethodGet,
		Path:        "/v1/collections/{col}/sql/schema",
		Summary:     "Get collection SQL schema",
		Description: "Inspect declared virtual tables, columns, types, and example analytical SQL queries for a collection.",
		Tags:        []string{"SQL"},
	}, func(ctx context.Context, in *struct {
		Col string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
	}) (*struct{ Body SQLSchemaResult }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		ac := sqlquery.AuthorizedCollection{
			Collection:      col,
			MandatoryFilter: dec.MandatoryFilter,
			ScopeHash:       dec.ScopeHash,
		}
		cat := sqlquery.BuildSingleCollectionCatalog(ac, []sqlquery.AuthorizedCollection{ac})
		return &struct{ Body SQLSchemaResult }{Body: toSQLSchemaResult(cat.Schema())}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "queryCrossCollectionSQL",
		Method:      http.MethodPost,
		Path:        "/v1/sql",
		Summary:     "Query cross-collection SQL",
		Description: "Execute a safe read-only analytical PostgreSQL SELECT/WITH query across all collections the authenticated caller is authorized to read.",
		Tags:        []string{"SQL"},
	}, func(ctx context.Context, in *struct {
		Body SQLQueryRequest `json:"body"`
	}) (*struct{ Body SQLQueryResult }, error) {
		readable, err := s.listAuthorizedCollections(ctx)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		res, err := s.SQL.QueryCrossCollection(ctx, readable, sqlquery.QueryRequest{
			SQL:       in.Body.SQL,
			Params:    in.Body.Params,
			MaxRows:   in.Body.MaxRows,
			TimeoutMs: in.Body.TimeoutMs,
		})
		if err != nil {
			return nil, mapSQLErr(err)
		}
		return &struct{ Body SQLQueryResult }{Body: toSQLQueryResult(res)}, nil
	})

	// 9. Pillar 5: Pure-Go Regularized LTR Training, Listing & Rollback/Promote
	huma.Register(humaAPI, huma.Operation{
		OperationID: "trainLTRModel",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/ltr/train",
		Summary:     "Train LTR model",
		Description: "Train a regularized pairwise linear LTR ranker from logged search features and feedback/agent signals, optionally gated by a golden eval set.",
		Tags:        []string{"Eval & Feedback"},
	}, func(ctx context.Context, in *struct {
		Col  string          `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body TrainLTRRequest `json:"body"`
	}) (*struct{ Body LTRModelDTO }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		if s.LTR == nil {
			return nil, huma.Error503ServiceUnavailable("LTR service not enabled")
		}
		m, err := s.LTR.TrainAndGate(ctx, col.ID, in.Body.Profile, in.Body.L2Lambda, in.Body.AutoPromote)
		if err != nil {
			return nil, huma.Error422UnprocessableEntity(err.Error())
		}
		return &struct{ Body LTRModelDTO }{Body: toLTRModelDTO(m)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "listLTRModels",
		Method:      http.MethodGet,
		Path:        "/v1/collections/{col}/ltr/models",
		Summary:     "List LTR models",
		Description: "List trained LTR model versions and their validation metrics for a collection.",
		Tags:        []string{"Eval & Feedback"},
	}, func(ctx context.Context, in *struct {
		Col string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
	}) (*struct{ Body ListLTRModelsResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		if s.LTR == nil {
			return &struct{ Body ListLTRModelsResult }{Body: ListLTRModelsResult{Models: []LTRModelDTO{}}}, nil
		}
		models, err := s.LTR.ListModels(ctx, col.ID)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		out := make([]LTRModelDTO, 0, len(models))
		for i := range models {
			out = append(out, toLTRModelDTO(&models[i]))
		}
		return &struct{ Body ListLTRModelsResult }{Body: ListLTRModelsResult{Models: out}}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "promoteLTRModel",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/ltr/models/{version}/promote",
		Summary:     "Promote or rollback LTR model",
		Description: "Atomically promote (or roll back to) a specific LTR model version for a collection.",
		Tags:        []string{"Eval & Feedback"},
	}, func(ctx context.Context, in *struct {
		Col     string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Version int    `path:"version" minimum:"1"`
		Profile string `query:"profile" required:"false" doc:"Target query profile (defaults to default)."`
	}) (*struct{ Body LTRModelDTO }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		if s.LTR == nil {
			return nil, huma.Error503ServiceUnavailable("LTR service not enabled")
		}
		prof := in.Profile
		if prof == "" {
			prof = "default"
		}
		m, err := s.LTR.PromoteOrRollback(ctx, col.ID, prof, in.Version)
		if errors.Is(err, db.ErrNotFound) {
			return nil, huma.Error404NotFound("LTR model version not found")
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body LTRModelDTO }{Body: toLTRModelDTO(m)}, nil
	})

	// 10. Field-Scoped Fuzzy Lexical Matching, Autocomplete & Canonical Entity Resolution
	huma.Register(humaAPI, huma.Operation{
		OperationID: "matchFieldValues",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/fields/{field}/match",
		Summary:     "Fuzzy match & autocomplete field values",
		Description: "Index-backed exact, prefix, substring, and pg_trgm similarity lookup over an indexed metadata field or alias set with canonical entity resolution, deduplication, and deterministic cursor pagination.",
		Tags:        []string{"Search"},
	}, func(ctx context.Context, in *struct {
		Col   string            `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Field string            `path:"field" pattern:"^[a-zA-Z0-9._-]{1,64}$"`
		Body  FieldMatchRequest `json:"body"`
	}) (*struct{ Body FieldMatchResult }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		if in.Body.Filter != nil && in.Body.Where != nil {
			return nil, huma.Error422UnprocessableEntity("filter and where are mutually exclusive")
		}
		var userFilter *filter.Node
		if in.Body.Where != nil {
			userFilter, err = convertFilterNode(in.Body.Where)
			if err != nil {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
		} else if in.Body.Filter != nil && *in.Body.Filter != "" {
			userFilter, err = filter.ParseExpression(*in.Body.Filter, col.FieldSchema)
			if err != nil {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
		}
		res, err := s.Fuzzy.MatchField(ctx, col, fuzzy.MatchRequest{
			Field:           in.Field,
			Query:           in.Body.Query,
			MatchMode:       in.Body.MatchMode,
			Threshold:       in.Body.Threshold,
			CaseFold:        in.Body.CaseFold,
			StripAccents:    in.Body.StripAccents,
			Deduplicate:     in.Body.Deduplicate,
			MaxCandidates:   in.Body.MaxCandidates,
			Limit:           in.Body.Limit,
			Cursor:          in.Body.Cursor,
			MandatoryFilter: dec.MandatoryFilter,
			UserFilter:      userFilter,
		})
		if err != nil {
			if errors.Is(err, fuzzy.ErrBadRequest) || errors.Is(err, filter.ErrInvalidFilter) {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			return nil, huma.Error500InternalServerError(err.Error())
		}
		items := make([]FieldMatchItemDTO, 0, len(res.Matches))
		for _, m := range res.Matches {
			items = append(items, FieldMatchItemDTO{
				Value:           m.Value,
				NormalizedValue: m.NormalizedValue,
				CanonicalID:     m.CanonicalID,
				DisplayValue:    m.DisplayValue,
				Similarity:      m.Similarity,
				MatchType:       m.MatchType,
				RecordCount:     m.RecordCount,
				Aliases:         m.Aliases,
			})
		}
		return &struct{ Body FieldMatchResult }{
			Body: FieldMatchResult{
				Field:           res.Field,
				NormalizedQuery: res.NormalizedQuery,
				Matches:         items,
				NextCursor:      res.NextCursor,
				TotalCandidates: res.TotalCandidates,
				FallbackUsed:    res.FallbackUsed,
				TimingMs:        res.TimingMs,
			},
		}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "upsertFieldEntities",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/entities/batch",
		Summary:     "Batch upsert canonical field entities & aliases",
		Description: "Register or update canonical entities and their multivalued aliases for collection-generic field-scoped fuzzy entity resolution.",
		Tags:        []string{"Records"},
	}, func(ctx context.Context, in *struct {
		Col  string                     `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body UpsertFieldEntitiesRequest `json:"body"`
	}) (*struct{ Body UpsertFieldEntitiesResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "write")
		if err != nil {
			return nil, err
		}
		inputs := make([]fuzzy.EntityInput, 0, len(in.Body.Entities))
		for _, e := range in.Body.Entities {
			inputs = append(inputs, fuzzy.EntityInput{
				FieldName:    e.FieldName,
				CanonicalID:  e.CanonicalID,
				DisplayValue: e.DisplayValue,
				Aliases:      e.Aliases,
				Metadata:     e.Metadata,
			})
		}
		n, err := s.Fuzzy.UpsertEntities(ctx, col, inputs)
		if err != nil {
			if errors.Is(err, fuzzy.ErrBadRequest) {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body UpsertFieldEntitiesResult }{
			Body: UpsertFieldEntitiesResult{Collection: col.Name, Upserted: n},
		}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "deleteFieldEntity",
		Method:      http.MethodDelete,
		Path:        "/v1/collections/{col}/entities/{field}/{canonical_id}",
		Summary:     "Delete canonical field entity",
		Description: "Remove a canonical entity and its aliases from a collection field.",
		Tags:        []string{"Records"},
	}, func(ctx context.Context, in *struct {
		Col         string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Field       string `path:"field" pattern:"^[a-zA-Z0-9._-]{1,64}$"`
		CanonicalID string `path:"canonical_id" minLength:"1" maxLength:"256"`
	}) (*struct{ Body DeleteFieldEntityResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "write")
		if err != nil {
			return nil, err
		}
		deleted, err := s.Fuzzy.DeleteEntity(ctx, col, in.Field, in.CanonicalID)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body DeleteFieldEntityResult }{
			Body: DeleteFieldEntityResult{
				Collection:  col.Name,
				FieldName:   in.Field,
				CanonicalID: in.CanonicalID,
				Deleted:     deleted,
			},
		}, nil
	})

	// 12. Search Quality & Zero-Hit Analytics (admin-only to protect cross-principal query privacy)
	huma.Register(humaAPI, huma.Operation{
		OperationID: "getCollectionAnalytics",
		Method:      http.MethodGet,
		Path:        "/v1/collections/{col}/analytics",
		Summary:     "Get search quality analytics",
		Description: "Return zero-hit rates, latency percentiles, degraded rates, low-score queries, top queries, and feedback summary for a collection.",
		Tags:        []string{"Analytics"},
	}, func(ctx context.Context, in *struct {
		Col               string  `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		WindowHours       int     `query:"window_hours" minimum:"1" maximum:"2160" required:"false"`
		Limit             int     `query:"limit" minimum:"1" maximum:"100" required:"false"`
		LowScoreThreshold float64 `query:"low_score_threshold" minimum:"0" maximum:"100" required:"false"`
	}) (*struct{ Body analytics.Report }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		svc := s.Analytics
		if svc == nil {
			svc = analytics.NewService(s.Store)
		}
		rep, err := svc.GetAnalytics(ctx, col, analytics.QueryOptions{
			WindowHours:       in.WindowHours,
			Limit:             in.Limit,
			LowScoreThreshold: in.LowScoreThreshold,
		})
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body analytics.Report }{Body: *rep}, nil
	})

	// 13. Online Field Reindex Jobs (resumable keyset-batched rebuild of record_field_terms_cN)
	huma.Register(humaAPI, huma.Operation{
		OperationID: "startFieldReindex",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/fields/reindex",
		Summary:     "Start online field reindex",
		Description: "Rebuild normalized record_field_terms for newly enabled or updated fuzzy metadata fields in non-blocking keyset batches.",
		Tags:        []string{"Fuzzy"},
	}, func(ctx context.Context, in *struct {
		Col  string                   `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body StartFieldReindexRequest `json:"body"`
	}) (*struct{ Body FieldReindexRunDTO }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		fe := s.Fuzzy
		if fe == nil {
			fe = fuzzy.NewEngine(s.Store, s.Metrics)
		}
		run, err := fe.EnqueueFieldReindex(ctx, col, in.Body.Fields, in.Body.BatchSize, in.Body.Sync)
		if err != nil {
			if errors.Is(err, fuzzy.ErrBadRequest) {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body FieldReindexRunDTO }{Body: toFieldReindexRunDTO(run)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "listFieldReindexRuns",
		Method:      http.MethodGet,
		Path:        "/v1/collections/{col}/fields/reindex",
		Summary:     "List field reindex runs",
		Description: "List recent online field reindex jobs and progress counters for a collection.",
		Tags:        []string{"Fuzzy"},
	}, func(ctx context.Context, in *struct {
		Col   string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Limit int    `query:"limit" minimum:"1" maximum:"100" required:"false"`
	}) (*struct{ Body ListFieldReindexRunsResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		fe := s.Fuzzy
		if fe == nil {
			fe = fuzzy.NewEngine(s.Store, s.Metrics)
		}
		runs, err := fe.ListReindexRuns(ctx, col, in.Limit)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		out := make([]FieldReindexRunDTO, 0, len(runs))
		for i := range runs {
			out = append(out, toFieldReindexRunDTO(&runs[i]))
		}
		return &struct{ Body ListFieldReindexRunsResult }{Body: ListFieldReindexRunsResult{Runs: out}}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "getFieldReindexRun",
		Method:      http.MethodGet,
		Path:        "/v1/collections/{col}/fields/reindex/{run_id}",
		Summary:     "Get field reindex run",
		Description: "Fetch live checkpoint progress and counts for one online field reindex job.",
		Tags:        []string{"Fuzzy"},
	}, func(ctx context.Context, in *struct {
		Col   string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		RunID string `path:"run_id"`
	}) (*struct{ Body FieldReindexRunDTO }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		rid, err := uuid.Parse(in.RunID)
		if err != nil {
			return nil, huma.Error422UnprocessableEntity("invalid run_id UUID")
		}
		fe := s.Fuzzy
		if fe == nil {
			fe = fuzzy.NewEngine(s.Store, s.Metrics)
		}
		run, err := fe.GetReindexRun(ctx, col, rid)
		if errors.Is(err, fuzzy.ErrRunNotFound) {
			return nil, huma.Error404NotFound("field reindex run not found")
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body FieldReindexRunDTO }{Body: toFieldReindexRunDTO(run)}, nil
	})

	// 14. Stateless, Egress-Controlled Transient Candidate Ranking (zero persistence, NoCache=true)
	huma.Register(humaAPI, huma.Operation{
		OperationID: "rankCandidates",
		Method:      http.MethodPost,
		Path:        "/v1/rank",
		Summary:      "Rank transient candidates",
		Description:  "Statelessly rank arbitrary unindexed candidates (text, inline base64 images, structured attributes) against personal preferences and a typed rubric. Never persists candidates, forces NoCache=true on model calls, enforces explicit egress controls (allow_external requires global admin), returns aggregate scores/uncertainty/explanations, and abstains gracefully on low confidence or provider failure.",
		MaxBodyBytes: 24 << 20, // allow up to 16 inline base64 images comfortably
		Tags:         []string{"Search"},
	}, func(ctx context.Context, in *struct {
		Body rank.Request `json:"body"`
	}) (*struct{ Body rank.Result }, error) {
		if s.Rank == nil {
			return nil, huma.Error503ServiceUnavailable("transient ranking engine not configured")
		}
		req := in.Body
		req.CallerCanEgress = false
		if s.Auth == nil {
			req.CallerCanEgress = true
		} else {
			p, ok := auth.PrincipalFromContext(ctx)
			if !ok {
				return nil, huma.Error401Unauthorized(auth.ErrUnauthenticated.Error())
			}
			// Fail closed: uncollected transient ranking grants external model egress strictly to global admins.
			req.CallerCanEgress = p.IsAdmin
			req.Issuer, req.Subject = p.Issuer, p.Subject
		}
		req.ResolveCollection = func(c context.Context, colName string) (*db.Collection, *filter.Node, error) {
			col, dec, err := s.resolveCollectionAccess(c, colName, "read")
			if err != nil {
				return nil, nil, err
			}
			return col, dec.MandatoryFilter, nil
		}
		res, err := s.Rank.Rank(ctx, req)
		if err != nil {
			if errors.Is(err, rank.ErrEgressForbidden) {
				return nil, huma.Error403Forbidden(err.Error())
			}
			if errors.Is(err, rank.ErrBadRequest) {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body rank.Result }{Body: *res}, nil
	})

	// 15. Permission-Aware, Cursor-Resumable Change Feed
	type changesPullRequest struct {
		AfterSeq   string   `json:"after_seq,omitempty" pattern:"^(0|[0-9]+:[0-9]+|[A-Za-z0-9-]+:[0-9]+:[0-9]+)$" required:"false" doc:"Resume strictly after this restore-safe cursor ('<epoch>:<txid>:<seq>'), legacy '<txid>:<seq>', or '0'."`
		EventKinds []string `json:"event_kinds,omitempty" maxItems:"5" doc:"Optional filter: upsert, delete, semantic_ready, derived_updated, rubric_invalidated."`
		Limit      int      `json:"limit,omitempty" minimum:"1" maximum:"500" required:"false"`
	}
	huma.Register(humaAPI, huma.Operation{
		OperationID: "listCollectionChanges",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/changes",
		Summary:     "List collection changes",
		Description: "Cursor-resumable, permission-aware change feed covering upsert, delete, semantic_ready, derived_updated, and rubric_invalidated events.",
		Tags:        []string{"Changes"},
	}, func(ctx context.Context, in *struct {
		Col  string             `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body changesPullRequest `json:"body"`
	}) (*struct{ Body changes.FeedResult }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		svc := s.Changes
		if svc == nil {
			svc = changes.NewService(s.Store)
		}
		res, err := svc.ListChanges(ctx, col, changes.Request{
			AfterCursor:     strings.TrimSpace(in.Body.AfterSeq),
			EventKinds:      in.Body.EventKinds,
			Limit:           in.Body.Limit,
			MandatoryFilter: dec.MandatoryFilter,
		})
		if err != nil {
			if errors.Is(err, changes.ErrResyncRequired) {
				return nil, huma.Error409Conflict(err.Error())
			}
			if errors.Is(err, changes.ErrBadRequest) {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body changes.FeedResult }{Body: *res}, nil
	})

	// 16. First-Class Permission-Aware Graph Exploration (per-hop MandatoryFilter + edge evidence)
	huma.Register(humaAPI, huma.Operation{
		OperationID: "graphNeighbors",
		Method:      http.MethodPost,
		Path:        "/v1/graph/neighbors",
		Summary:     "Traverse graph neighbors",
		Description: "Return direct incoming/outgoing/both edges with provenance evidence and authorized neighbor nodes.",
		Tags:        []string{"Graph"},
	}, func(ctx context.Context, in *struct {
		Body graph.NeighborsRequest `json:"body"`
	}) (*struct{ Body graph.NeighborsResult }, error) {
		authCols, err := s.graphAuthorizedCollections(ctx)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		svc := s.Graph
		if svc == nil {
			svc = graph.NewService(s.Store)
		}
		res, err := svc.Neighbors(ctx, authCols, in.Body)
		if err != nil {
			return nil, mapGraphErr(err)
		}
		return &struct{ Body graph.NeighborsResult }{Body: *res}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "graphPath",
		Method:      http.MethodPost,
		Path:        "/v1/graph/path",
		Summary:     "Find shortest graph path",
		Description: "Find the shortest bounded BFS path between two records while enforcing permissions and scope filters at every hop.",
		Tags:        []string{"Graph"},
	}, func(ctx context.Context, in *struct {
		Body graph.PathRequest `json:"body"`
	}) (*struct{ Body graph.PathResult }, error) {
		authCols, err := s.graphAuthorizedCollections(ctx)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		svc := s.Graph
		if svc == nil {
			svc = graph.NewService(s.Store)
		}
		res, err := svc.Path(ctx, authCols, in.Body)
		if err != nil {
			return nil, mapGraphErr(err)
		}
		return &struct{ Body graph.PathResult }{Body: *res}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "graphSubgraph",
		Method:      http.MethodPost,
		Path:        "/v1/graph/subgraph",
		Summary:     "Extract bounded subgraph",
		Description: "Extract a visualization-ready bounded subgraph around seed records with edge provenance evidence and honest truncation coverage.",
		Tags:        []string{"Graph"},
	}, func(ctx context.Context, in *struct {
		Body graph.SubgraphRequest `json:"body"`
	}) (*struct{ Body graph.SubgraphResult }, error) {
		authCols, err := s.graphAuthorizedCollections(ctx)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		svc := s.Graph
		if svc == nil {
			svc = graph.NewService(s.Store)
		}
		res, err := svc.Subgraph(ctx, authCols, in.Body)
		if err != nil {
			return nil, mapGraphErr(err)
		}
		return &struct{ Body graph.SubgraphResult }{Body: *res}, nil
	})

	// 17. Tagger Backfill Lifecycle, Stale Detection, Cancellation & Manual Override Protection
	huma.Register(humaAPI, huma.Operation{
		OperationID: "detectStaleTaggers",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/taggers/stale",
		Summary:     "Detect stale auto-tagger classifications",
		Description: "Inspect live records for missing or stale derived.* entries (rubric_rev, model_rev, source_version) while preserving manual judgments.",
		Tags:        []string{"Taggers"},
	}, func(ctx context.Context, in *struct {
		Col  string                    `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body DetectStaleTaggersRequest `json:"body"`
	}) (*struct{ Body tagger.StaleReport }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		var userFilter *filter.Node
		if in.Body.Where != nil {
			userFilter, err = convertFilterNode(in.Body.Where)
			if err != nil {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
		}
		svc := s.Tagger
		if svc == nil {
			svc = tagger.NewService(s.Store)
		}
		rep, err := svc.DetectStalePaged(ctx, col, tagger.DetectStaleRequest{
			Mandatory:         dec.MandatoryFilter,
			UserFilter:        userFilter,
			TaggerNames:       in.Body.Taggers,
			ExpectedModelRevs: in.Body.ExpectedModelRevs,
			Limit:             in.Body.Limit,
			AfterCursor:       in.Body.AfterCursor,
			ExactCount:        in.Body.ExactCount,
		})
		if err != nil {
			if errors.Is(err, tagger.ErrBadRequest) || errors.Is(err, filter.ErrInvalidFilter) {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body tagger.StaleReport }{Body: *rep}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "startTaggerBackfill",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/taggers/backfills",
		Summary:     "Start selective tagger backfill",
		Description: "Reclassify matching/stale records when a rubric or model changes. Preserves manual judgments (source='manual'), supports cancellation, and emits rubric_invalidated events.",
		Tags:        []string{"Taggers"},
	}, func(ctx context.Context, in *struct {
		Col  string                     `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body StartTaggerBackfillRequest `json:"body"`
	}) (*struct{ Body TaggerBackfillRunDTO }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		var userFilter *filter.Node
		if in.Body.Where != nil {
			userFilter, err = convertFilterNode(in.Body.Where)
			if err != nil {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
		}
		svc := s.Tagger
		if svc == nil {
			svc = tagger.NewService(s.Store)
		}
		run, err := svc.StartBackfill(ctx, col, tagger.StartRequest{
			Taggers:           in.Body.Taggers,
			Filter:            filter.Intersect(dec.MandatoryFilter, userFilter),
			StaleOnly:         in.Body.StaleOnly,
			ExpectedModelRevs: in.Body.ExpectedModelRevs,
			BatchSize:         in.Body.BatchSize,
			Sync:              in.Body.Sync,
		})
		if err != nil {
			if errors.Is(err, tagger.ErrBadRequest) || errors.Is(err, filter.ErrInvalidFilter) {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body TaggerBackfillRunDTO }{Body: toTaggerBackfillRunDTO(run)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "listTaggerBackfills",
		Method:      http.MethodGet,
		Path:        "/v1/collections/{col}/taggers/backfills",
		Summary:     "List tagger backfill runs",
		Description: "List recent selective tagger backfill runs and live counters for a collection.",
		Tags:        []string{"Taggers"},
	}, func(ctx context.Context, in *struct {
		Col   string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Limit int    `query:"limit" minimum:"1" maximum:"100" required:"false"`
	}) (*struct{ Body ListTaggerBackfillsResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		svc := s.Tagger
		if svc == nil {
			svc = tagger.NewService(s.Store)
		}
		runs, err := svc.ListRuns(ctx, col, in.Limit)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		out := make([]TaggerBackfillRunDTO, 0, len(runs))
		for i := range runs {
			out = append(out, toTaggerBackfillRunDTO(&runs[i]))
		}
		return &struct{ Body ListTaggerBackfillsResult }{Body: ListTaggerBackfillsResult{Runs: out}}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "getTaggerBackfill",
		Method:      http.MethodGet,
		Path:        "/v1/collections/{col}/taggers/backfills/{run_id}",
		Summary:     "Get tagger backfill run",
		Description: "Fetch live checkpoint progress and counters for one tagger backfill run.",
		Tags:        []string{"Taggers"},
	}, func(ctx context.Context, in *struct {
		Col   string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		RunID string `path:"run_id"`
	}) (*struct{ Body TaggerBackfillRunDTO }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		rid, err := uuid.Parse(in.RunID)
		if err != nil {
			return nil, huma.Error422UnprocessableEntity("invalid run_id UUID")
		}
		svc := s.Tagger
		if svc == nil {
			svc = tagger.NewService(s.Store)
		}
		run, err := svc.GetRun(ctx, col, rid)
		if errors.Is(err, tagger.ErrRunNotFound) {
			return nil, huma.Error404NotFound("tagger backfill run not found")
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body TaggerBackfillRunDTO }{Body: toTaggerBackfillRunDTO(run)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "cancelTaggerBackfill",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/taggers/backfills/{run_id}/cancel",
		Summary:     "Cancel tagger backfill run",
		Description: "Request cancellation of a pending or running tagger backfill run.",
		Tags:        []string{"Taggers"},
	}, func(ctx context.Context, in *struct {
		Col   string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		RunID string `path:"run_id"`
	}) (*struct{ Body TaggerBackfillRunDTO }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		rid, err := uuid.Parse(in.RunID)
		if err != nil {
			return nil, huma.Error422UnprocessableEntity("invalid run_id UUID")
		}
		svc := s.Tagger
		if svc == nil {
			svc = tagger.NewService(s.Store)
		}
		run, err := svc.CancelBackfill(ctx, col, rid)
		if errors.Is(err, tagger.ErrRunNotFound) {
			return nil, huma.Error404NotFound("tagger backfill run not found")
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body TaggerBackfillRunDTO }{Body: toTaggerBackfillRunDTO(run)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "setManualDerivedOverride",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/derived/override",
		Summary:     "Set manual derived classification override",
		Description: "Record a manual classification override at derived[key] with source='manual' so future auto-taggers and rubric backfills preserve it.",
		Tags:        []string{"Taggers"},
	}, func(ctx context.Context, in *struct {
		Col  string                       `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body ManualDerivedOverrideRequest `json:"body"`
	}) (*struct{ Body ManualDerivedOverrideResult }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Col, "write")
		if err != nil {
			return nil, err
		}
		svc := s.Tagger
		if svc == nil {
			svc = tagger.NewService(s.Store)
		}
		if err := svc.SetManualDerived(ctx, col, dec.MandatoryFilter, in.Body.ExternalID, in.Body.Key, in.Body.Label, in.Body.Note); err != nil {
			if errors.Is(err, tagger.ErrBadRequest) {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			if errors.Is(err, tagger.ErrNotFound) {
				return nil, huma.Error404NotFound(err.Error())
			}
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body ManualDerivedOverrideResult }{
			Body: ManualDerivedOverrideResult{
				Collection: col.Name,
				ExternalID: in.Body.ExternalID,
				Key:        in.Body.Key,
				Source:     "manual",
				Saved:      true,
			},
		}, nil
	})
}

func (s *Server) graphAuthorizedCollections(ctx context.Context) (map[int]graph.AuthorizedCollection, error) {
	readable, err := s.listAuthorizedCollections(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[int]graph.AuthorizedCollection, len(readable))
	for _, ac := range readable {
		out[ac.Collection.ID] = graph.AuthorizedCollection{
			Collection:      ac.Collection,
			MandatoryFilter: ac.MandatoryFilter,
		}
	}
	return out, nil
}

func mapGraphErr(err error) error {
	switch {
	case errors.Is(err, graph.ErrBadRequest):
		return huma.Error422UnprocessableEntity(err.Error())
	case errors.Is(err, graph.ErrNotFound):
		return huma.Error404NotFound(err.Error())
	default:
		return huma.Error500InternalServerError(err.Error())
	}
}

// --- Tagger Backfill & Manual Override DTOs (OpenAPI 3.0.3-safe) ---

type TaggerBackfillRunDTO struct {
	RunID                string     `json:"run_id"`
	Collection           string     `json:"collection"`
	Taggers              []string   `json:"taggers" nullable:"false"`
	StaleOnly            bool       `json:"stale_only"`
	Status               string     `json:"status" enum:"pending,running,retrying,completed,failed,cancelled"`
	CancelRequested      bool       `json:"cancel_requested"`
	LastRecordID         string     `json:"last_record_id"`
	RecordsEligible      string     `json:"records_eligible"`
	RecordsScanned       string     `json:"records_scanned"`
	RecordsEnqueued      string     `json:"records_enqueued"`
	RecordsSkippedManual string     `json:"records_skipped_manual"`
	RecordsCompleted     string     `json:"records_completed"`
	RecordsFailed        string     `json:"records_failed"`
	Error                string     `json:"error,omitempty"`
	CreatedAt            time.Time  `json:"created_at"`
	CompletedAt          *time.Time `json:"completed_at,omitempty"`
}

type ListTaggerBackfillsResult struct {
	Runs []TaggerBackfillRunDTO `json:"runs" nullable:"false"`
}

type StartTaggerBackfillRequest struct {
	Taggers           []string          `json:"taggers,omitempty" maxItems:"32"`
	Where             *FilterNode       `json:"where,omitempty"`
	StaleOnly         *bool             `json:"stale_only,omitempty"`
	ExpectedModelRevs map[string]string `json:"expected_model_revs,omitempty"`
	BatchSize         int               `json:"batch_size,omitempty" minimum:"10" maximum:"1000" required:"false"`
	Sync              bool              `json:"sync,omitempty" required:"false"`
}

type DetectStaleTaggersRequest struct {
	Taggers           []string          `json:"taggers,omitempty" maxItems:"32"`
	Where             *FilterNode       `json:"where,omitempty"`
	ExpectedModelRevs map[string]string `json:"expected_model_revs,omitempty"`
	Limit             int               `json:"limit,omitempty" minimum:"1" maximum:"1000" required:"false"`
	AfterCursor       string            `json:"after_cursor,omitempty" pattern:"^[0-9]+$" required:"false" doc:"Optional decimal record cursor from previous next_cursor for scanning past the first page."`
	ExactCount        bool              `json:"exact_count,omitempty" required:"false" doc:"Compute exact eligible count (default false to avoid full table scans on large collections)."`
}

type ManualDerivedOverrideRequest struct {
	ExternalID string `json:"external_id" minLength:"1"`
	Key        string `json:"key" minLength:"1" maxLength:"64"`
	Label      string `json:"label" minLength:"1" maxLength:"256"`
	Note       string `json:"note,omitempty" maxLength:"512"`
}

type ManualDerivedOverrideResult struct {
	Collection string `json:"collection"`
	ExternalID string `json:"external_id"`
	Key        string `json:"key"`
	Source     string `json:"source"`
	Saved      bool   `json:"saved"`
}

func toTaggerBackfillRunDTO(r *tagger.BackfillRun) TaggerBackfillRunDTO {
	tgs := r.Taggers
	if tgs == nil {
		tgs = []string{}
	}
	return TaggerBackfillRunDTO{
		RunID:                r.ID.String(),
		Collection:           r.Collection,
		Taggers:              tgs,
		StaleOnly:            r.StaleOnly,
		Status:               r.Status,
		CancelRequested:      r.CancelRequested,
		LastRecordID:         strconv.FormatInt(r.LastRecordID, 10),
		RecordsEligible:      strconv.FormatInt(r.RecordsEligible, 10),
		RecordsScanned:       strconv.FormatInt(r.RecordsScanned, 10),
		RecordsEnqueued:      strconv.FormatInt(r.RecordsEnqueued, 10),
		RecordsSkippedManual: strconv.FormatInt(r.RecordsSkippedManual, 10),
		RecordsCompleted:     strconv.FormatInt(r.RecordsCompleted, 10),
		RecordsFailed:        strconv.FormatInt(r.RecordsFailed, 10),
		Error:                r.Error,
		CreatedAt:            r.CreatedAt,
		CompletedAt:          r.CompletedAt,
	}
}

func (s *Server) handleChangesStream(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	colName := r.PathValue("col")
	col, dec, err := s.resolveCollectionAccess(ctx, colName, "read")
	if err != nil {
		status := http.StatusForbidden
		var se huma.StatusError
		if errors.As(err, &se) {
			status = se.GetStatus()
		}
		http.Error(w, err.Error(), status)
		return
	}
	cursor := strings.TrimSpace(r.Header.Get("Last-Event-ID"))
	if cursor == "" {
		cursor = strings.TrimSpace(r.URL.Query().Get("after_seq"))
	}
	cursorEpoch, _, _, verr := changes.ParseCursor(cursor)
	if verr != nil {
		http.Error(w, verr.Error(), http.StatusUnprocessableEntity)
		return
	}
	if cursorEpoch != "" {
		var feedEpoch string
		if eerr := s.Store.Pool.QueryRow(ctx, `SELECT change_feed_epoch FROM public.collections WHERE id = $1`, col.ID).Scan(&feedEpoch); eerr != nil {
			http.Error(w, eerr.Error(), http.StatusInternalServerError)
			return
		}
		if cursorEpoch != feedEpoch {
			http.Error(w, changes.ErrResyncRequired.Error(), http.StatusConflict)
			return
		}
	}
	var kinds []string
	if raw := strings.TrimSpace(r.URL.Query().Get("kinds")); raw != "" {
		kinds = strings.Split(raw, ",")
		if _, verr := changes.ValidateEventKinds(kinds); verr != nil {
			http.Error(w, verr.Error(), http.StatusUnprocessableEntity)
			return
		}
	}
	pollMs := 1000
	if raw := strings.TrimSpace(r.URL.Query().Get("poll_ms")); raw != "" {
		if v, perr := strconv.Atoi(raw); perr == nil && v >= 100 && v <= 10000 {
			pollMs = v
		}
	}
	maxEvents := 0
	if raw := strings.TrimSpace(r.URL.Query().Get("max_events")); raw != "" {
		if v, perr := strconv.Atoi(raw); perr == nil && v > 0 && v <= 1000 {
			maxEvents = v
		}
	}
	maxDur := 5 * time.Minute
	if raw := strings.TrimSpace(r.URL.Query().Get("max_duration_s")); raw != "" {
		if v, perr := strconv.Atoi(raw); perr == nil && v >= 1 && v <= 300 {
			maxDur = time.Duration(v) * time.Second
		}
	}
	streamCtx, streamCancel := context.WithTimeout(ctx, maxDur)
	defer streamCancel()

	tokenExpired := func(c context.Context) bool {
		p, ok := auth.PrincipalFromContext(c)
		if !ok || p.Claims == nil {
			return false
		}
		if rawExp, has := p.Claims["exp"]; has {
			switch exp := rawExp.(type) {
			case float64:
				return time.Now().Unix() >= int64(exp)
			case json.Number:
				if v, e := exp.Int64(); e == nil {
					return time.Now().Unix() >= v
				}
			}
		}
		return false
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	svc := s.Changes
	if svc == nil {
		svc = changes.NewService(s.Store)
	}
	emitted := 0
	ticker := time.NewTicker(time.Duration(pollMs) * time.Millisecond)
	defer ticker.Stop()

	sendBatch := func() bool {
		// Revalidate token expiry, collection grants, and current row-level scope on every batch.
		if tokenExpired(streamCtx) {
			_, _ = fmt.Fprintf(w, "event: stream_closed\ndata: {\"reason\":\"token_expired\"}\n\n")
			flusher.Flush()
			return false
		}
		curCol, curDec, aerr := s.resolveCollectionAccess(streamCtx, colName, "read")
		if aerr != nil {
			_, _ = fmt.Fprintf(w, "event: stream_closed\ndata: {\"reason\":\"access_revoked\"}\n\n")
			flusher.Flush()
			return false
		}
		col, dec = curCol, curDec
		prevCursor := cursor
		for {
			res, lerr := svc.ListChanges(streamCtx, col, changes.Request{
				AfterCursor:     cursor,
				EventKinds:      kinds,
				Limit:           100,
				MandatoryFilter: dec.MandatoryFilter,
			})
			if lerr != nil {
				reason := "internal_error"
				if errors.Is(lerr, changes.ErrResyncRequired) {
					reason = "resync_required"
				}
				_, _ = fmt.Fprintf(w, "event: stream_closed\ndata: {\"reason\":%q}\n\n", reason)
				flusher.Flush()
				return false
			}
			// Always advance cursor past filtered pages so scoped callers never stall on foreign traffic.
			if res.NextCursor != "" {
				cursor = res.NextCursor
			}
			for _, ev := range res.Events {
				b, _ := json.Marshal(ev)
				sseID := ev.Cursor
				if sseID == "" {
					sseID = ev.Seq
				}
				_, _ = fmt.Fprintf(w, "id: %s\nevent: %s\ndata: %s\n\n", sseID, ev.EventKind, b)
				cursor = sseID
				emitted++
				if maxEvents > 0 && emitted >= maxEvents {
					flusher.Flush()
					return false
				}
			}
			if len(res.Events) == 0 && cursor != "" && cursor != prevCursor {
				// Emit a lightweight cursor event so EventSource Last-Event-ID advances past filtered pages.
				_, _ = fmt.Fprintf(w, "id: %s\nevent: cursor\ndata: {\"cursor\":%q}\n\n", cursor, cursor)
			}
			prevCursor = cursor
			if !res.HasMore {
				if len(res.Events) == 0 {
					_, _ = fmt.Fprintf(w, ": heartbeat %s\n\n", cursor)
				}
				flusher.Flush()
				return true
			}
			flusher.Flush()
			if streamCtx.Err() != nil {
				return false
			}
		}
	}

	if !sendBatch() {
		return
	}
	for {
		select {
		case <-streamCtx.Done():
			_, _ = fmt.Fprintf(w, "event: stream_closed\ndata: {\"reason\":\"deadline_or_disconnect\"}\n\n")
			flusher.Flush()
			return
		case <-ticker.C:
			if !sendBatch() {
				return
			}
		}
	}
}

func toLTRModelDTO(m *ltr.Model) LTRModelDTO {
	w := append([]float64(nil), m.Weights...)
	if w == nil {
		w = []float64{}
	}
	fn := append([]string(nil), m.FeatureNames...)
	if fn == nil {
		fn = []string{}
	}
	return LTRModelDTO{
		ProfileName:     m.ProfileName,
		Version:         m.Version,
		Status:          m.Status,
		FeatureNames:    fn,
		Weights:         w,
		Bias:            m.Bias,
		TrainingPairs:   m.TrainingPairs,
		SourceCounts:    m.SourceCounts,
		BaselineNDCG10:  m.BaselineNDCG10,
		CandidateNDCG10: m.CandidateNDCG10,
		Notes:           m.Notes,
		CreatedAt:       m.CreatedAt,
	}
}

func mapSQLErr(err error) error {
	switch {
	case errors.Is(err, sqlquery.ErrInvalid):
		return huma.Error422UnprocessableEntity(err.Error())
	case errors.Is(err, sqlquery.ErrForbidden):
		return huma.Error403Forbidden(err.Error())
	case errors.Is(err, sqlquery.ErrTimeout):
		return huma.Error504GatewayTimeout(err.Error())
	default:
		return huma.Error500InternalServerError(err.Error())
	}
}

func toSQLQueryResult(r *sqlquery.Result) SQLQueryResult {
	cols := make([]SQLColumn, len(r.Columns))
	for i, c := range r.Columns {
		cols[i] = SQLColumn{Name: c.Name, Type: c.Type}
	}
	rows := make([]SQLRow, len(r.Rows))
	for i, row := range r.Rows {
		cells := make([]SQLCell, len(row))
		for j, c := range row {
			cells[j] = SQLCell{
				Kind:        c.Kind,
				StringValue: c.StringValue,
				IntValue:    c.IntValue,
				FloatValue:  c.FloatValue,
				BoolValue:   c.BoolValue,
				TimeValue:   c.TimeValue,
				Strings:     c.Strings,
				JSONValue:   c.JSONValue,
			}
		}
		rows[i] = SQLRow{Values: cells}
	}
	var covs []MacroCoverageDTO
	if len(r.Coverage) > 0 {
		covs = make([]MacroCoverageDTO, len(r.Coverage))
		for i, c := range r.Coverage {
			covs[i] = MacroCoverageDTO{
				Macro:        c.Macro,
				Collection:   c.Collection,
				Eligible:     c.Eligible,
				Processed:    c.Processed,
				Excluded:     c.Excluded,
				Unembedded:   c.Unembedded,
				Capped:       c.Capped,
				Limit:        c.Limit,
				Exhaustive:   c.Exhaustive,
				DegradedLegs: c.DegradedLegs,
			}
		}
	}
	return SQLQueryResult{
		Columns:    cols,
		Rows:       rows,
		RowCount:   r.RowCount,
		Truncated:  r.Truncated,
		Exhaustive: r.Exhaustive,
		Coverage:   covs,
		TimingMs:   r.TimingMs,
	}
}

func formatOptInt64(v *int64) *string {
	if v == nil {
		return nil
	}
	s := strconv.FormatInt(*v, 10)
	return &s
}

func toContextResultDTO(r *contextasm.ContextResult) ContextResultDTO {
	anc := r.Ancestors
	if anc == nil {
		anc = []contextasm.AncestorItem{}
	}
	ch := r.Chunks
	if ch == nil {
		ch = []contextasm.ChunkItem{}
	}
	return ContextResultDTO{
		Collection:          r.Collection,
		RecordExternalID:    r.RecordExternalID,
		Status:              r.Status,
		Version:             strconv.FormatInt(r.Version, 10),
		ContentHash:         r.ContentHash,
		ExpectedVersion:     formatOptInt64(r.ExpectedVersion),
		ExpectedContentHash: r.ExpectedContentHash,
		RequestedChunkID:    r.RequestedChunkID,
		MissingChunkID:      r.MissingChunkID,
		Title:               r.Title,
		Ancestors:           anc,
		Chunks:              ch,
		TotalTokens:         r.TotalTokens,
		Truncated:           r.Truncated,
	}
}

func toPackResultDTO(r *contextasm.PackResult) PackResultDTO {
	items := make([]PackedItemDTO, len(r.Items))
	for i, it := range r.Items {
		anc := it.Ancestors
		if anc == nil {
			anc = []contextasm.AncestorItem{}
		}
		ch := it.Chunks
		if ch == nil {
			ch = []contextasm.ChunkItem{}
		}
		items[i] = PackedItemDTO{
			RecordExternalID:    it.RecordExternalID,
			Status:              it.Status,
			Version:             strconv.FormatInt(it.Version, 10),
			ContentHash:         it.ContentHash,
			ExpectedVersion:     formatOptInt64(it.ExpectedVersion),
			ExpectedContentHash: it.ExpectedContentHash,
			RequestedChunkID:    it.RequestedChunkID,
			MissingChunkID:      it.MissingChunkID,
			Title:               it.Title,
			Ancestors:           anc,
			Chunks:              ch,
			UsedTokens:          it.UsedTokens,
			Truncated:           it.Truncated,
		}
	}
	return PackResultDTO{
		Collection:       r.Collection,
		Items:            items,
		TotalTokens:      r.TotalTokens,
		DedupedChunks:    r.DedupedChunks,
		DedupedAncestors: r.DedupedAncestors,
		SkippedRecords:   r.SkippedRecords,
		MissingPassages:  r.MissingPassages,
		StaleVersions:    r.StaleVersions,
		Truncated:        r.Truncated,
		TimingMs:         r.TimingMs,
	}
}

func toSQLSchemaResult(info sqlquery.SchemaInfo) SQLSchemaResult {
	tables := make([]SQLSchemaTable, len(info.Tables))
	for i, t := range info.Tables {
		cols := make([]SQLSchemaColumn, len(t.Columns))
		for j, c := range t.Columns {
			cols[j] = SQLSchemaColumn{Name: c.Name, Type: c.Type, Description: c.Description}
		}
		tables[i] = SQLSchemaTable{
			Name:    t.Name,
			Aliases: t.Aliases,
			Columns: cols,
		}
	}
	examples := info.Examples
	if examples == nil {
		examples = []string{}
	}
	return SQLSchemaResult{
		Collection: info.Collection,
		Tables:     tables,
		Examples:   examples,
	}
}

func toFieldReindexRunDTO(r *fuzzy.ReindexRun) FieldReindexRunDTO {
	fields := r.Fields
	if fields == nil {
		fields = []string{}
	}
	return FieldReindexRunDTO{
		RunID:          r.ID.String(),
		Collection:     r.Collection,
		Fields:         fields,
		Status:         r.Status,
		LastRecordID:   strconv.FormatInt(r.LastRecordID, 10),
		RecordsScanned: strconv.FormatInt(r.RecordsScanned, 10),
		RecordsUpdated: strconv.FormatInt(r.RecordsUpdated, 10),
		TermsWritten:   strconv.FormatInt(r.TermsWritten, 10),
		Error:          r.Error,
		CreatedAt:      r.CreatedAt,
		CompletedAt:    r.CompletedAt,
	}
}

func toEvalRunResult(r *eval.EvalRun) EvalRunResult {
	return EvalRunResult{
		RunID:         r.ID.String(),
		Collection:    r.Collection,
		GoldenSetName: r.GoldenSetName,
		GenerationID:  strconv.FormatInt(r.GenerationID, 10),
		ProfileName:   r.ProfileName,
		Status:        r.Status,
		QueryCount:    r.QueryCount,
		RecallAt10:    r.RecallAt10,
		RecallAt120:   r.RecallAt120,
		NDCGAt10:      r.NDCGAt10,
		MRR:           r.MRR,
		ZeroHitRate:   r.ZeroHitRate,
		P50Ms:         r.P50Ms,
		P95Ms:         r.P95Ms,
		Error:         r.Error,
		CreatedAt:     r.CreatedAt,
		CompletedAt:   r.CompletedAt,
	}
}

func toGenResult(g *db.Generation) GenerationResult {
	return GenerationResult{
		GenerationID:   strconv.FormatInt(g.ID, 10),
		Collection:     g.Collection,
		EmbedModel:     g.EmbedModel,
		LiteLLMModel:   g.LiteLLMModel,
		Dimensions:     g.Dimensions,
		ChunkerVersion: g.ChunkerVersion,
		Status:         g.Status,
		TotalPassages:  strconv.FormatInt(g.TotalPassages, 10),
		EmbeddedCount:  strconv.FormatInt(g.EmbeddedCount, 10),
		PendingJobs:    strconv.FormatInt(g.PendingJobs, 10),
		FailedJobs:     strconv.FormatInt(g.FailedJobs, 10),
		CreatedAt:      g.CreatedAt,
	}
}
