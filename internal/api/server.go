package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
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
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/rank"
	"github.com/shedrachokonofua/delphi/internal/recommend"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/sqlquery"
	"github.com/shedrachokonofua/delphi/internal/tagger"
	"github.com/shedrachokonofua/delphi/internal/telemetry"
	"github.com/shedrachokonofua/delphi/internal/ui"
)

// --- Collection, Grant, Epoch, Record Details & Stats DTOs (OpenAPI 3.0.3-safe) ---

type CollectionSummary struct {
	Vector               *db.RecordVectorConfig     `json:"vector,omitempty"`
	Name                 string                     `json:"name"`
	TrustDomain          string                     `json:"trust_domain"`
	Description          string                     `json:"description"`
	EgressAllowed        bool                       `json:"egress_allowed"`
	ValidTimeDefault     string                     `json:"valid_time_default"`
	SourceEpoch          string                     `json:"source_epoch"`
	EpochSeq             string                     `json:"epoch_seq"`
	WriteSeq             string                     `json:"write_seq"`
	ProfileVersion       int                        `json:"profile_version"`
	ActiveGeneration     string                     `json:"active_generation"`
	StorageClass         string                     `json:"storage_class"`
	TextConfig           string                     `json:"text_config"`
	FieldTermsFastupdate bool                       `json:"field_terms_fastupdate"`
	FieldSchema          map[string]db.FieldDef     `json:"field_schema"`
	Profiles             map[string]db.QueryProfile `json:"profiles"`
	Enrichment           *db.EnrichmentConfig       `json:"enrichment,omitempty"`
	Synonyms             map[string][]string        `json:"synonyms,omitempty"`
}

type ListCollectionsResult struct {
	Collections []CollectionSummary `json:"collections" nullable:"false"`
}

type UpsertCollectionRequest struct {
	Vector               *db.RecordVectorConfig     `json:"vector,omitempty" doc:"Immutable caller-provided vector space. Omit for the default embedding policy."`
	TrustDomain          string                     `json:"trust_domain,omitempty" required:"false"`
	Description          string                     `json:"description,omitempty" required:"false"`
	EgressAllowed        *bool                      `json:"egress_allowed,omitempty"`
	ValidTimeDefault     string                     `json:"valid_time_default,omitempty" enum:"all,current" required:"false"`
	SourceEpoch          string                     `json:"source_epoch,omitempty" required:"false"`
	FieldSchema          map[string]db.FieldDef     `json:"field_schema,omitempty"`
	Profiles             map[string]db.QueryProfile `json:"profiles,omitempty"`
	Enrichment           *db.EnrichmentConfig       `json:"enrichment,omitempty"`
	Synonyms             map[string][]string        `json:"synonyms,omitempty"`
	TextConfig           string                     `json:"text_config,omitempty" required:"false"`
	StorageClass         string                     `json:"storage_class,omitempty" enum:"full,lexical_only,metadata" required:"false"`
	FieldTermsFastupdate *bool                      `json:"field_terms_fastupdate,omitempty"`
}

type GrantRequest struct {
	Issuer         string      `json:"issuer" minLength:"1"`
	PrincipalType  string      `json:"principal_type" enum:"subject,role"`
	PrincipalValue string      `json:"principal_value" minLength:"1"`
	Permission     string      `json:"permission" enum:"read,write,admin"`
	ScopeFilter    *FilterNode `json:"scope_filter,omitempty" doc:"Optional row-level scope filter AST supporting ${jwt.*} and ${iss.*} claim templates."`
}

type GrantResult struct {
	Collection     string      `json:"collection"`
	Issuer         string      `json:"issuer"`
	PrincipalType  string      `json:"principal_type"`
	PrincipalValue string      `json:"principal_value"`
	Permission     string      `json:"permission"`
	ScopeFilter    *FilterNode `json:"scope_filter,omitempty"`
}

type DeleteGrantRequest struct {
	Issuer         string `json:"issuer" minLength:"1"`
	PrincipalType  string `json:"principal_type" enum:"subject,role"`
	PrincipalValue string `json:"principal_value" minLength:"1"`
	Permission     string `json:"permission" enum:"read,write,admin"`
}

type DeleteGrantResult struct {
	Collection string `json:"collection"`
	Deleted    bool   `json:"deleted"`
}

type DeleteCollectionResult struct {
	Collection string `json:"collection"`
	Deleted    bool   `json:"deleted"`
}

type RotateEpochRequest struct {
	SourceEpoch string `json:"source_epoch" minLength:"1"`
}

type RecordResult struct {
	ExternalID       string            `json:"external_id"`
	ParentExternalID *string           `json:"parent_external_id,omitempty"`
	EpochSeq         string            `json:"epoch_seq"`
	Version          string            `json:"version"`
	WriteSeq         string            `json:"write_seq"`
	ContentHash      string            `json:"content_hash"`
	MetaHash         string            `json:"meta_hash"`
	Deleted          bool              `json:"deleted"`
	Title            *string           `json:"title,omitempty"`
	Text             *string           `json:"text,omitempty"`
	Fields           map[string]string `json:"fields,omitempty"`
	Tags             []string          `json:"tags" nullable:"false"`
	ChunkCount       int               `json:"chunk_count"`
	EmbeddedCount    int               `json:"embedded_count"`
	UpdatedAt        time.Time         `json:"updated_at"`
}

type StatsResult struct {
	Collections int `json:"collections"`
	PendingJobs int `json:"pending_jobs"`
	FailedJobs  int `json:"failed_jobs"`
	RunningJobs int `json:"running_jobs"`
}

// DLQRedriver abstracts JetStream dead-letter redrive for admin HTTP endpoints.
type DLQRedriver interface {
	RedriveDLQ(ctx context.Context, collection string, limit int) (*ingest.DLQRedriveResult, error)
}

// Server wires Huma v2 HTTP routes + OIDC auth + CORS + optional MCP handler.
type Server struct {
	Store       *db.Store
	Auth        *auth.Authorizer
	Ingest      *ingest.Service
	DLQRedriver DLQRedriver
	Search      *search.Engine
	Context     *contextasm.Assembler
	Eval        *eval.Service
	LTR         *ltr.Service
	Fuzzy       *fuzzy.Engine
	Analytics   *analytics.Service
	Changes     *changes.Service
	Graph       *graph.Service
	Tagger      *tagger.Service
	Recommend   *recommend.Engine
	Rank        *rank.Engine
	SQL         *sqlquery.Executor
	EmbedModel  string
	LiteLLMMod  string
	MaxBatchB   int64
	BatchConc   int
	batchSem    chan struct{}
	CORSOrigins []string
	MCPHandler  http.Handler
	Metrics     *metrics.Registry
}

func (s *Server) Handler() (http.Handler, huma.API) {
	if s.SQL == nil && s.Store != nil {
		s.SQL = sqlquery.NewExecutor(s.Store, s.Search)
	}
	if s.Fuzzy == nil && s.Store != nil {
		s.Fuzzy = fuzzy.NewEngine(s.Store, s.Metrics)
	}
	if s.Analytics == nil && s.Store != nil {
		s.Analytics = analytics.NewService(s.Store)
	}
	if s.Changes == nil && s.Store != nil {
		s.Changes = changes.NewService(s.Store)
	}
	if s.Graph == nil && s.Store != nil {
		s.Graph = graph.NewService(s.Store)
	}
	if s.Tagger == nil && s.Store != nil {
		s.Tagger = tagger.NewService(s.Store)
	}
	if s.batchSem == nil {
		n := s.BatchConc
		if n <= 0 {
			n = 6
		}
		s.batchSem = make(chan struct{}, n)
	}
	if s.MaxBatchB <= 0 {
		s.MaxBatchB = 8 * 1024 * 1024
	}

	mux := http.NewServeMux()
	cfg := huma.DefaultConfig("Delphi Search & RAG API", "0.1.0")
	delete(cfg.Formats, "application/cbor")
	delete(cfg.Formats, "cbor")
	cfg.OpenAPIPath = ""
	cfg.DocsPath = ""
	cfg.Components.SecuritySchemes = map[string]*huma.SecurityScheme{
		"bearerAuth": {
			Type:         "http",
			Scheme:       "bearer",
			BearerFormat: "JWT",
			Description:  "Multi-issuer OIDC JWT (standard Bearer JWT or RFC 8693 exchanged token).",
		},
	}
	cfg.Security = []map[string][]string{{"bearerAuth": {}}}
	humaAPI := humago.New(mux, cfg)

	s.registerRoutes(humaAPI)
	s.registerPlatformRoutes(humaAPI)

	// Embedded Search Playground, Recommend Explorer & Eval/Generations UI
	mux.Handle("GET /{$}", ui.Handler())
	// SSE cursor-resumable permission-aware change stream (inherits OIDC Auth + CORS middleware).
	mux.HandleFunc("GET /v1/collections/{col}/changes/stream", s.handleChangesStream)
	registerSSEOpenAPI(humaAPI.OpenAPI())

	// Health & readiness probes
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if s.Store != nil {
			if err := s.Store.Pool.Ping(r.Context()); err != nil {
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = w.Write([]byte(`{"title":"Service Unavailable","status":503,"detail":"database unreachable"}`))
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ready"}`))
	})

	// OpenAPI 3.1 (JSON + YAML), progenitor-safe OpenAPI 3.0.3, and Stoplight Elements /docs.
	mux.HandleFunc("GET /openapi.json", func(w http.ResponseWriter, r *http.Request) {
		raw, err := humaAPI.OpenAPI().MarshalJSON()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(raw)
	})
	mux.HandleFunc("GET /openapi.yaml", func(w http.ResponseWriter, r *http.Request) {
		raw, err := humaAPI.OpenAPI().YAML()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/yaml")
		_, _ = w.Write(raw)
	})
	mux.HandleFunc("GET /openapi-3.0.json", func(w http.ResponseWriter, r *http.Request) {
		raw, err := humaAPI.OpenAPI().Downgrade()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		norm, err := NormalizeOpenAPI30(raw)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(norm)
	})
	mux.HandleFunc("GET /docs", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(`<!doctype html>
<html lang="en">
  <head>
    <meta charset="utf-8">
    <meta name="referrer" content="no-referrer">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <title>Delphi Search &amp; RAG API Reference</title>
    <link rel="stylesheet" href="https://unpkg.com/@stoplight/elements@9.0.29/styles.min.css">
    <script src="https://unpkg.com/@stoplight/elements@9.0.29/web-components.min.js"></script>
  </head>
  <body style="height: 100vh; margin: 0;">
    <elements-api
      apiDescriptionUrl="/openapi.json"
      router="hash"
      layout="sidebar"
      tryItCredentialsPolicy="same-origin"
    ></elements-api>
  </body>
</html>`))
	})

	if s.MCPHandler != nil {
		mux.Handle("/mcp", s.MCPHandler)
	}

	h := telemetry.NameSpansByRoute(mux)
	if s.Auth != nil {
		h = s.Auth.Middleware(h)
	}
	if len(s.CORSOrigins) > 0 {
		h = auth.CORSMiddleware(s.CORSOrigins)(h)
	}
	if s.Metrics != nil {
		h = s.Metrics.HTTPMiddleware(h)
	}
	return h, humaAPI
}

// registerSSEOpenAPI documents the raw net/http SSE change stream route in both OpenAPI 3.1 and 3.0.3 specs.
func registerSSEOpenAPI(oa *huma.OpenAPI) {
	if oa == nil {
		return
	}
	if oa.Paths == nil {
		oa.Paths = map[string]*huma.PathItem{}
	}
	minPoll := 100.0
	maxPoll := 10000.0
	minEv := 1.0
	maxEv := 1000.0
	minDur := 1.0
	maxDur := 300.0
	oa.Paths["/v1/collections/{col}/changes/stream"] = &huma.PathItem{
		Get: &huma.Operation{
			OperationID: "streamCollectionChanges",
			Summary:     "Stream collection changes (SSE)",
			Description: "Permission-aware, cursor-resumable Server-Sent Events stream over committed change events. Supports Last-Event-ID header (takes precedence over after_seq), composite restore-safe cursor '<epoch>:<txid>:<seq>', emits 'event: cursor' on filtered pages so EventSource advances past foreign traffic, and emits 'event: stream_closed' (reason: token_expired | access_revoked | resync_required | internal_error | deadline_or_disconnect) when terminating.",
			Tags:        []string{"Changes"},
			Parameters: []*huma.Param{
				{
					Name:        "col",
					In:          "path",
					Required:    true,
					Description: "Collection name.",
					Schema:      &huma.Schema{Type: huma.TypeString, Pattern: "^[a-z0-9][a-z0-9._-]{0,62}$"},
				},
				{
					Name:        "Last-Event-ID",
					In:          "header",
					Required:    false,
					Description: "Optional composite cursor '<epoch>:<txid>:<seq>' (takes precedence over after_seq).",
					Schema:      &huma.Schema{Type: huma.TypeString},
				},
				{
					Name:        "after_seq",
					In:          "query",
					Required:    false,
					Description: "Resume strictly after '0' or composite cursor '<epoch>:<txid>:<seq>'.",
					Schema:      &huma.Schema{Type: huma.TypeString, Default: "0"},
				},
				{
					Name:        "kinds",
					In:          "query",
					Required:    false,
					Description: "Comma-separated event kinds: upsert,delete,semantic_ready,derived_updated,rubric_invalidated.",
					Schema:      &huma.Schema{Type: huma.TypeString},
				},
				{
					Name:        "poll_ms",
					In:          "query",
					Required:    false,
					Description: "Polling interval in milliseconds (100-10000, default 1000).",
					Schema:      &huma.Schema{Type: huma.TypeInteger, Minimum: &minPoll, Maximum: &maxPoll, Default: 1000},
				},
				{
					Name:        "max_events",
					In:          "query",
					Required:    false,
					Description: "Optional maximum number of emitted events before closing (1-1000).",
					Schema:      &huma.Schema{Type: huma.TypeInteger, Minimum: &minEv, Maximum: &maxEv},
				},
				{
					Name:        "max_duration_s",
					In:          "query",
					Required:    false,
					Description: "Maximum stream duration in seconds (1-300, default 300).",
					Schema:      &huma.Schema{Type: huma.TypeInteger, Minimum: &minDur, Maximum: &maxDur, Default: 300},
				},
			},
			Responses: map[string]*huma.Response{
				"200": {
					Description: "text/event-stream yielding change events, 'cursor' checkpoints, heartbeats, and 'stream_closed' termination events.",
					Content: map[string]*huma.MediaType{
						"text/event-stream": {
							Schema: &huma.Schema{Type: huma.TypeString},
						},
					},
				},
				"401": {Description: "Unauthenticated."},
				"403": {Description: "Forbidden."},
				"404": {Description: "Collection not found."},
				"409": {Description: "Change feed epoch mismatch; resync from cursor 0."},
				"422": {Description: "Invalid cursor or event kind filter."},
			},
		},
	}
}

// NormalizeOpenAPI30 converts Huma's default problem+json response into explicit 4XX/5XX
// so all 5 generators (including Rust progenitor) compile from /openapi-3.0.json.
func NormalizeOpenAPI30(raw []byte) ([]byte, error) {
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, err
	}
	if paths, ok := doc["paths"].(map[string]any); ok {
		for _, pv := range paths {
			pm, ok := pv.(map[string]any)
			if !ok {
				continue
			}
			for _, ov := range pm {
				om, ok := ov.(map[string]any)
				if !ok {
					continue
				}
				resps, ok := om["responses"].(map[string]any)
				if !ok {
					continue
				}
				if def, hasDef := resps["default"].(map[string]any); hasDef {
					delete(resps, "default")
					if content, ok := def["content"].(map[string]any); ok {
						if prob, ok := content["application/problem+json"]; ok {
							delete(content, "application/problem+json")
							content["application/json"] = prob
						}
					}
					resps["4XX"] = def
					resps["5XX"] = def
				}
			}
		}
	}
	return json.MarshalIndent(doc, "", "  ")
}

func (s *Server) requireGlobalAdmin(ctx context.Context) error {
	if s.Auth == nil {
		return nil
	}
	if _, err := s.Auth.RequireGlobalAdmin(ctx); err != nil {
		if errors.Is(err, auth.ErrUnauthenticated) {
			return huma.Error401Unauthorized(err.Error())
		}
		return huma.Error403Forbidden(err.Error())
	}
	return nil
}

func (s *Server) resolveCollectionAccess(ctx context.Context, colName, perm string) (*db.Collection, *auth.AccessDecision, error) {
	col, err := s.Store.GetCollection(ctx, colName)
	if errors.Is(err, db.ErrNotFound) {
		return nil, nil, huma.Error404NotFound("collection not found")
	}
	if err != nil {
		return nil, nil, huma.Error500InternalServerError(err.Error())
	}
	if s.Auth != nil {
		dec, err := s.Auth.ResolveCollectionAccess(ctx, col, perm)
		if err != nil {
			if errors.Is(err, auth.ErrUnauthenticated) {
				return nil, nil, huma.Error401Unauthorized(err.Error())
			}
			return nil, nil, huma.Error403Forbidden(err.Error())
		}
		return col, dec, nil
	}
	return col, &auth.AccessDecision{MaxEgressAllowed: true}, nil
}

func (s *Server) requireCollectionPerm(ctx context.Context, colName, perm string) (*db.Collection, error) {
	col, _, err := s.resolveCollectionAccess(ctx, colName, perm)
	return col, err
}

func (s *Server) listAuthorizedCollections(ctx context.Context) ([]sqlquery.AuthorizedCollection, error) {
	all, err := s.Store.ListCollections(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]sqlquery.AuthorizedCollection, 0, len(all))
	for i := range all {
		c := all[i]
		colCopy := c
		if s.Auth != nil {
			dec, err := s.Auth.ResolveCollectionAccess(ctx, &colCopy, "read")
			if err != nil {
				continue
			}
			out = append(out, sqlquery.AuthorizedCollection{
				Collection:      &colCopy,
				MandatoryFilter: dec.MandatoryFilter,
				ScopeHash:       dec.ScopeHash,
			})
		} else {
			out = append(out, sqlquery.AuthorizedCollection{Collection: &colCopy})
		}
	}
	return out, nil
}

// statusClientClosedRequest is the de facto status for a request whose caller went away before the answer.
const statusClientClosedRequest = 499

// searchError is the response to a search that ran under ctx and returned err, or nil if the search can be
// answered. Searches fail open in places, so a cancelled request is checked even when err is nil.
func searchError(ctx context.Context, err error) error {
	switch {
	case errors.Is(ctx.Err(), context.Canceled):
		return huma.NewError(statusClientClosedRequest, "client closed request")
	case err == nil:
		return nil
	case errors.Is(err, search.ErrBadRequest), errors.Is(err, filter.ErrInvalidFilter):
		return huma.Error422UnprocessableEntity(err.Error())
	default:
		return huma.Error500InternalServerError(err.Error())
	}
}

// resolveSearchAccess is resolveCollectionAccess for the search routes. A lookup cut short because the request
// ended is reported as that, not as a denial.
func (s *Server) resolveSearchAccess(ctx context.Context, colName string) (*db.Collection, *auth.AccessDecision, error) {
	col, dec, err := s.resolveCollectionAccess(ctx, colName, "read")
	if err != nil && ctx.Err() != nil {
		return nil, nil, searchError(ctx, ctx.Err())
	}
	return col, dec, err
}

func (s *Server) registerRoutes(humaAPI huma.API) {
	// 1. Collections & Grants
	huma.Register(humaAPI, huma.Operation{
		OperationID: "listCollections",
		Method:      http.MethodGet,
		Path:        "/v1/collections",
		Summary:     "List collections",
		Description: "List collections the authenticated caller is authorized to read.",
		Tags:        []string{"Collections"},
	}, func(ctx context.Context, _ *struct{}) (*struct{ Body ListCollectionsResult }, error) {
		all, err := s.Store.ListCollections(ctx)
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		out := make([]CollectionSummary, 0, len(all))
		for i := range all {
			c := &all[i]
			if s.Auth != nil {
				if err := s.Auth.RequireCollection(ctx, c, "read"); err != nil {
					continue
				}
			}
			out = append(out, toCollectionSummary(c))
		}
		return &struct{ Body ListCollectionsResult }{Body: ListCollectionsResult{Collections: out}}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "upsertCollection",
		Method:      http.MethodPut,
		Path:        "/v1/collections/{col}",
		Summary:     "Upsert collection",
		Description: "Create or update a collection schema, query profiles, and admin egress settings.",
		Tags:        []string{"Collections"},
	}, func(ctx context.Context, in *struct {
		Col  string                  `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body UpsertCollectionRequest `json:"body"`
	}) (*struct{ Body CollectionSummary }, error) {
		existing, err := s.Store.GetCollection(ctx, in.Col)
		if err != nil && !errors.Is(err, db.ErrNotFound) {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		if existing == nil {
			if s.Auth != nil {
				reqEgress := in.Body.EgressAllowed != nil && *in.Body.EgressAllowed
				if _, err := s.Auth.RequireCreateCollection(ctx, in.Col, reqEgress); err != nil {
					if errors.Is(err, auth.ErrUnauthenticated) {
						return nil, huma.Error401Unauthorized(err.Error())
					}
					return nil, huma.Error403Forbidden(err.Error())
				}
			}
		} else {
			if s.Auth != nil {
				if _, err := s.Auth.RequireCollectionAdmin(ctx, existing, in.Body.EgressAllowed); err != nil {
					if errors.Is(err, auth.ErrUnauthenticated) {
						return nil, huma.Error401Unauthorized(err.Error())
					}
					return nil, huma.Error403Forbidden(err.Error())
				}
			}
		}

		c, err := s.Store.UpsertCollection(ctx, db.UpsertCollectionParams{
			Name:                 in.Col,
			TrustDomain:          in.Body.TrustDomain,
			Description:          in.Body.Description,
			EgressAllowed:        in.Body.EgressAllowed,
			ValidTimeDefault:     in.Body.ValidTimeDefault,
			SourceEpoch:          in.Body.SourceEpoch,
			FieldSchema:          in.Body.FieldSchema,
			Profiles:             in.Body.Profiles,
			Enrichment:           in.Body.Enrichment,
			Synonyms:             in.Body.Synonyms,
			EmbedModel:           s.EmbedModel,
			LiteLLMModel:         s.LiteLLMMod,
			TextConfig:           in.Body.TextConfig,
			StorageClass:         in.Body.StorageClass,
			Vector:               in.Body.Vector,
			FieldTermsFastupdate: in.Body.FieldTermsFastupdate,
		})
		if err != nil {
			return nil, huma.Error422UnprocessableEntity(err.Error())
		}
		return &struct{ Body CollectionSummary }{Body: toCollectionSummary(c)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "deleteCollection",
		Method:      http.MethodDelete,
		Path:        "/v1/collections/{col}",
		Summary:     "Delete collection",
		Description: "Drop a collection, its leaf partitions, embedding generations, and metadata (global admin or delegated collection/namespace admin).",
		Tags:        []string{"Collections"},
	}, func(ctx context.Context, in *struct {
		Col string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
	}) (*struct{ Body DeleteCollectionResult }, error) {
		existing, err := s.Store.GetCollection(ctx, in.Col)
		if errors.Is(err, db.ErrNotFound) {
			return nil, huma.Error404NotFound("collection not found")
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		if s.Auth != nil {
			if _, err := s.Auth.RequireCollectionAdmin(ctx, existing, nil); err != nil {
				if errors.Is(err, auth.ErrUnauthenticated) {
					return nil, huma.Error401Unauthorized(err.Error())
				}
				return nil, huma.Error403Forbidden(err.Error())
			}
		}
		if err := s.Store.DeleteCollection(ctx, existing.Name); err != nil {
			if errors.Is(err, db.ErrNotFound) {
				return nil, huma.Error404NotFound("collection not found")
			}
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body DeleteCollectionResult }{Body: DeleteCollectionResult{Collection: existing.Name, Deleted: true}}, nil
	})

	upsertGrantHandler := func(ctx context.Context, in *struct {
		Col  string       `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body GrantRequest `json:"body"`
	}) (*struct{ Body GrantResult }, error) {
		col, err := s.Store.GetCollection(ctx, in.Col)
		if errors.Is(err, db.ErrNotFound) {
			return nil, huma.Error404NotFound("collection not found")
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		if s.Auth != nil {
			if _, err := s.Auth.RequireCollectionAdmin(ctx, col, nil); err != nil {
				if errors.Is(err, auth.ErrUnauthenticated) {
					return nil, huma.Error401Unauthorized(err.Error())
				}
				return nil, huma.Error403Forbidden(err.Error())
			}
		}
		scopeJSON, err := encodeScopeFilter(in.Body.ScopeFilter)
		if err != nil {
			return nil, huma.Error422UnprocessableEntity(err.Error())
		}
		if err := s.Store.UpsertGrant(ctx, col.ID, db.Grant{
			Issuer:         in.Body.Issuer,
			PrincipalType:  in.Body.PrincipalType,
			PrincipalValue: in.Body.PrincipalValue,
			Permission:     in.Body.Permission,
			ScopeFilter:    scopeJSON,
		}); err != nil {
			if errors.Is(err, db.ErrBadRequest) {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body GrantResult }{
			Body: GrantResult{
				Collection:     col.Name,
				Issuer:         in.Body.Issuer,
				PrincipalType:  in.Body.PrincipalType,
				PrincipalValue: in.Body.PrincipalValue,
				Permission:     in.Body.Permission,
				ScopeFilter:    in.Body.ScopeFilter,
			},
		}, nil
	}

	huma.Register(humaAPI, huma.Operation{
		OperationID: "upsertCollectionGrant",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/grants",
		Summary:     "Grant access",
		Description: "Grant read, write, or admin permission (with optional row-level scope_filter) on a collection to an OIDC subject or role.",
		Tags:        []string{"Collections"},
	}, upsertGrantHandler)

	huma.Register(humaAPI, huma.Operation{
		OperationID: "putCollectionGrant",
		Method:      http.MethodPut,
		Path:        "/v1/collections/{col}/grants",
		Summary:     "Put collection grant",
		Description: "Create or update a collection grant (including optional row-level scope_filter).",
		Tags:        []string{"Collections"},
	}, upsertGrantHandler)

	huma.Register(humaAPI, huma.Operation{
		OperationID: "deleteCollectionGrant",
		Method:      http.MethodDelete,
		Path:        "/v1/collections/{col}/grants",
		Summary:     "Revoke collection grant",
		Description: "Delete a collection grant for an OIDC subject or role.",
		Tags:        []string{"Collections"},
	}, func(ctx context.Context, in *struct {
		Col  string             `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body DeleteGrantRequest `json:"body"`
	}) (*struct{ Body DeleteGrantResult }, error) {
		col, err := s.Store.GetCollection(ctx, in.Col)
		if errors.Is(err, db.ErrNotFound) {
			return nil, huma.Error404NotFound("collection not found")
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		if s.Auth != nil {
			if _, err := s.Auth.RequireCollectionAdmin(ctx, col, nil); err != nil {
				if errors.Is(err, auth.ErrUnauthenticated) {
					return nil, huma.Error401Unauthorized(err.Error())
				}
				return nil, huma.Error403Forbidden(err.Error())
			}
		}
		deleted, err := s.Store.DeleteGrant(ctx, col.ID, db.Grant{
			Issuer:         in.Body.Issuer,
			PrincipalType:  in.Body.PrincipalType,
			PrincipalValue: in.Body.PrincipalValue,
			Permission:     in.Body.Permission,
		})
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body DeleteGrantResult }{Body: DeleteGrantResult{Collection: col.Name, Deleted: deleted}}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "rotateCollectionEpoch",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/epochs",
		Summary:     "Rotate epoch",
		Description: "Explicitly rotate source_epoch after a source database restore.",
		Tags:        []string{"Collections"},
	}, func(ctx context.Context, in *struct {
		Col  string             `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body RotateEpochRequest `json:"body"`
	}) (*struct{ Body CollectionSummary }, error) {
		if _, err := s.requireCollectionPerm(ctx, in.Col, "admin"); err != nil {
			return nil, err
		}
		c, err := s.Store.RotateEpoch(ctx, in.Col, in.Body.SourceEpoch)
		if err != nil {
			return nil, huma.Error422UnprocessableEntity(err.Error())
		}
		return &struct{ Body CollectionSummary }{Body: toCollectionSummary(c)}, nil
	})

	// 2. Record Lifecycle (Body-keyed routes support arbitrary IDs including '/' paths for Orion)
	huma.Register(humaAPI, huma.Operation{
		OperationID: "upsertRecordByBody",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/records/upsert",
		Summary:     "Upsert record",
		Description: "Idempotent versioned record upsert (body external_id; supports arbitrary paths).",
		Tags:        []string{"Records"},
	}, func(ctx context.Context, in *struct {
		Col  string        `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body RecordPayload `json:"body"`
	}) (*struct{ Body UpsertResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "write")
		if err != nil {
			return nil, err
		}
		res, err := s.handleUpsert(ctx, col, in.Body)
		if err != nil {
			return nil, err
		}
		return &struct{ Body UpsertResult }{Body: *res}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "upsertRecord",
		Method:      http.MethodPut,
		Path:        "/v1/collections/{col}/records/{external_id}",
		Summary:     "Upsert record by ID",
		Description: "Idempotent versioned record upsert addressed by path external_id.",
		Tags:        []string{"Records"},
	}, func(ctx context.Context, in *struct {
		Col        string        `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		ExternalID string        `path:"external_id" pattern:"^[A-Za-z0-9._~-]{1,256}$"`
		Body       RecordPayload `json:"body"`
	}) (*struct{ Body UpsertResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "write")
		if err != nil {
			return nil, err
		}
		payload := in.Body
		payload.ExternalID = in.ExternalID
		res, err := s.handleUpsert(ctx, col, payload)
		if err != nil {
			return nil, err
		}
		return &struct{ Body UpsertResult }{Body: *res}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "batchRecords",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/records/batch",
		Summary:     "Batch upsert",
		Description: "Bulk record upsert (typed JSON array, max 250 items, bounded concurrency).",
		Tags:        []string{"Records"},
	}, func(ctx context.Context, in *struct {
		Col  string              `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body BatchRecordsRequest `json:"body"`
	}) (*struct{ Body BatchRecordsResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "write")
		if err != nil {
			return nil, err
		}
		select {
		case s.batchSem <- struct{}{}:
			defer func() { <-s.batchSem }()
		case <-ctx.Done():
			return nil, huma.Error503ServiceUnavailable("batch concurrency saturated")
		}
		out := make([]BatchItemStatus, len(in.Body.Items))
		inputs := make([]ingest.UpsertInput, 0, len(in.Body.Items))
		inputIdxs := make([]int, 0, len(in.Body.Items))
		for i, item := range in.Body.Items {
			ui, err := toUpsertInput(item)
			if err != nil {
				msg := err.Error()
				out[i] = BatchItemStatus{
					ExternalID: item.ExternalID,
					HTTPStatus: http.StatusUnprocessableEntity,
					Status:     "error",
					Error:      &msg,
				}
				continue
			}
			inputs = append(inputs, ui)
			inputIdxs = append(inputIdxs, i)
		}
		if len(inputs) > 0 {
			batchRes := s.Ingest.BatchUpsertRecords(ctx, col, inputs)
			for k, r := range batchRes {
				origIdx := inputIdxs[k]
				item := in.Body.Items[origIdx]
				if r.Err != nil {
					mapped := mapIngestErr(r.Err)
					msg := mapped.Error()
					code := http.StatusUnprocessableEntity
					var se huma.StatusError
					if errors.As(mapped, &se) {
						code = se.GetStatus()
					}
					out[origIdx] = BatchItemStatus{
						ExternalID: item.ExternalID,
						HTTPStatus: code,
						Status:     "error",
						Error:      &msg,
					}
					continue
				}
				ws := strconv.FormatInt(r.Output.WriteSeq, 10)
				out[origIdx] = BatchItemStatus{
					ExternalID: r.Output.ExternalID,
					HTTPStatus: http.StatusAccepted,
					Status:     r.Output.Status,
					WriteSeq:   &ws,
				}
			}
		}
		return &struct{ Body BatchRecordsResult }{Body: BatchRecordsResult{Results: out}}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "lookupRecordByBody",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/records/lookup",
		Summary:     "Lookup record",
		Description: "Fetch stored record details by body external_id (supports arbitrary paths).",
		Tags:        []string{"Records"},
	}, func(ctx context.Context, in *struct {
		Col  string           `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body RecordKeyRequest `json:"body"`
	}) (*struct{ Body RecordResult }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		d, err := s.Ingest.GetRecordScoped(ctx, col, in.Body.ExternalID, dec.MandatoryFilter)
		if errors.Is(err, ingest.ErrNotFound) {
			return nil, huma.Error404NotFound("record not found")
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body RecordResult }{Body: toRecordResult(d)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "getRecord",
		Method:      http.MethodGet,
		Path:        "/v1/collections/{col}/records/{external_id}",
		Summary:     "Get record",
		Description: "Fetch stored record details by path external_id.",
		Tags:        []string{"Records"},
	}, func(ctx context.Context, in *struct {
		Col        string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		ExternalID string `path:"external_id" pattern:"^[A-Za-z0-9._~-]{1,256}$"`
	}) (*struct{ Body RecordResult }, error) {
		col, dec, err := s.resolveCollectionAccess(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		d, err := s.Ingest.GetRecordScoped(ctx, col, in.ExternalID, dec.MandatoryFilter)
		if errors.Is(err, ingest.ErrNotFound) {
			return nil, huma.Error404NotFound("record not found")
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body RecordResult }{Body: toRecordResult(d)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "deleteRecordByBody",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/records/delete",
		Summary:     "Delete record",
		Description: "Tombstone delete by body external_id (supports arbitrary paths).",
		Tags:        []string{"Records"},
	}, func(ctx context.Context, in *struct {
		Col  string           `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body RecordKeyRequest `json:"body"`
	}) (*struct{ Body UpsertResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "write")
		if err != nil {
			return nil, err
		}
		var ver *int64
		if in.Body.Version != nil {
			v, err := strconv.ParseInt(*in.Body.Version, 10, 64)
			if err != nil {
				return nil, huma.Error422UnprocessableEntity("invalid version")
			}
			ver = &v
		}
		res, err := s.Ingest.DeleteRecord(ctx, col, in.Body.ExternalID, in.Body.SourceEpoch, ver)
		if err != nil {
			return nil, mapIngestErr(err)
		}
		return &struct{ Body UpsertResult }{Body: toUpsertResult(res)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "deleteRecord",
		Method:      http.MethodDelete,
		Path:        "/v1/collections/{col}/records/{external_id}",
		Summary:     "Delete record by ID",
		Description: "Tombstone delete addressed by path external_id.",
		Tags:        []string{"Records"},
	}, func(ctx context.Context, in *struct {
		Col        string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		ExternalID string `path:"external_id" pattern:"^[A-Za-z0-9._~-]{1,256}$"`
	}) (*struct{ Body UpsertResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "write")
		if err != nil {
			return nil, err
		}
		res, err := s.Ingest.DeleteRecord(ctx, col, in.ExternalID, nil, nil)
		if err != nil {
			return nil, mapIngestErr(err)
		}
		return &struct{ Body UpsertResult }{Body: toUpsertResult(res)}, nil
	})

	// 3. Safe 3-Step Sorted-Range Reconciliation
	huma.Register(humaAPI, huma.Operation{
		OperationID: "openReconcileSession",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/reconcile/sessions",
		Summary:     "Start reconcile",
		Description: "Open a write-seq fenced reconciliation session.",
		Tags:        []string{"Reconcile"},
	}, func(ctx context.Context, in *struct {
		Col  string               `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body ReconcileOpenRequest `json:"body"`
	}) (*struct{ Body ReconcileSession }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "write")
		if err != nil {
			return nil, err
		}
		st, err := s.Ingest.OpenReconcileSession(ctx, col, in.Body.SourceEpoch, in.Body.MaxDeletePct)
		if err != nil {
			return nil, mapIngestErr(err)
		}
		return &struct{ Body ReconcileSession }{Body: toReconcileSession(st)}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "uploadReconcilePage",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/reconcile/sessions/{session_id}/pages",
		Summary:     "Upload reconcile page",
		Description: "Upload one sorted COLLATE C page for incremental range-diff.",
		Tags:        []string{"Reconcile"},
	}, func(ctx context.Context, in *struct {
		Col       string               `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		SessionID string               `path:"session_id"`
		Body      ReconcilePageRequest `json:"body"`
	}) (*struct{ Body ReconcilePageResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "write")
		if err != nil {
			return nil, err
		}
		sid, err := uuid.Parse(in.SessionID)
		if err != nil {
			return nil, huma.Error422UnprocessableEntity("invalid session_id UUID")
		}
		entries := make([]ingest.ReconcileEntryInput, 0, len(in.Body.Entries))
		for _, e := range in.Body.Entries {
			v, err := strconv.ParseInt(e.Version, 10, 64)
			if err != nil {
				return nil, huma.Error422UnprocessableEntity("invalid entry version")
			}
			entries = append(entries, ingest.ReconcileEntryInput{
				ExternalID:  e.ExternalID,
				Version:     v,
				ContentHash: e.ContentHash,
				MetaHash:    e.MetaHash,
			})
		}
		out, err := s.Ingest.UploadReconcilePage(ctx, col, sid, in.Body.PageSeq, in.Body.PageDigest, entries)
		if err != nil {
			return nil, mapIngestErr(err)
		}
		return &struct{ Body ReconcilePageResult }{
			Body: ReconcilePageResult{
				PageSeq:       out.PageSeq,
				ReceivedCount: strconv.FormatInt(out.ReceivedCount, 10),
				MissingCount:  out.MissingCount,
				StaleCount:    out.StaleCount,
				OrphanDelta:   out.OrphanDelta,
			},
		}, nil
	})

	huma.Register(humaAPI, huma.Operation{
		OperationID: "commitReconcileSession",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/reconcile/sessions/{session_id}/commit",
		Summary:     "Commit reconcile",
		Description: "Commit reconciliation session with expected_count and mass-delete guard.",
		Tags:        []string{"Reconcile"},
	}, func(ctx context.Context, in *struct {
		Col       string                 `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		SessionID string                 `path:"session_id"`
		Body      ReconcileCommitRequest `json:"body"`
	}) (*struct{ Body ReconcileSession }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "write")
		if err != nil {
			return nil, err
		}
		sid, err := uuid.Parse(in.SessionID)
		if err != nil {
			return nil, huma.Error422UnprocessableEntity("invalid session_id UUID")
		}
		exp, err := strconv.ParseInt(in.Body.ExpectedCount, 10, 64)
		if err != nil {
			return nil, huma.Error422UnprocessableEntity("invalid expected_count")
		}
		st, err := s.Ingest.CommitReconcileSession(ctx, col, sid, exp, in.Body.OverrideMassDelete)
		if err != nil {
			return nil, mapIngestErr(err)
		}
		return &struct{ Body ReconcileSession }{Body: toReconcileSession(st)}, nil
	})

	// 4. Unified Search
	huma.Register(humaAPI, huma.Operation{
		OperationID: "searchCollection",
		Method:      http.MethodPost,
		Path:        "/v1/collections/{col}/search",
		Summary:     "Search collection",
		Description: "Single-collection hybrid, lexical, semantic, similar_to, or associative-graph search with facets, group_by, and pluggable Judge.",
		Tags:        []string{"Search"},
	}, func(ctx context.Context, in *struct {
		Col  string        `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Body SearchRequest `json:"body"`
	}) (*struct{ Body SearchResult }, error) {
		col, dec, err := s.resolveSearchAccess(ctx, in.Col)
		if err != nil {
			return nil, err
		}
		sreq, err := convertSearchRequest(in.Body)
		if err != nil {
			return nil, huma.Error422UnprocessableEntity(err.Error())
		}
		sreq.MandatoryFilter = dec.MandatoryFilter
		sreq.ScopeHash = dec.ScopeHash
		if p, ok := auth.PrincipalFromContext(ctx); ok {
			sreq.CallerIssuer = p.Issuer
			sreq.CallerSubject = p.Subject
		}
		if sreq.Graph != nil && sreq.Graph.CrossCollection {
			if readable, lerr := s.listAuthorizedCollections(ctx); lerr == nil {
				authMap := make(map[int]search.AuthorizedCollection, len(readable))
				for _, ac := range readable {
					authMap[ac.Collection.ID] = search.AuthorizedCollection{
						Collection:      ac.Collection,
						MandatoryFilter: ac.MandatoryFilter,
					}
				}
				sreq.AuthorizedCollections = authMap
			}
		}
		resp, err := s.Search.Search(ctx, col, sreq)
		if failed := searchError(ctx, err); failed != nil {
			return nil, failed
		}
		return &struct{ Body SearchResult }{Body: convertSearchResult(resp)}, nil
	})

	// 5. Stats (global admin only)
	huma.Register(humaAPI, huma.Operation{
		OperationID: "getStats",
		Method:      http.MethodGet,
		Path:        "/v1/stats",
		Summary:     "Get stats",
		Description: "Inspect collection counts and async embedding queue status (global admin only).",
		Tags:        []string{"Admin"},
	}, func(ctx context.Context, _ *struct{}) (*struct{ Body StatsResult }, error) {
		if err := s.requireGlobalAdmin(ctx); err != nil {
			return nil, err
		}
		var st StatsResult
		_ = s.Store.Pool.QueryRow(ctx, `SELECT count(*) FROM collections`).Scan(&st.Collections)
		_ = s.Store.Pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE status = 'pending'`).Scan(&st.PendingJobs)
		_ = s.Store.Pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE status = 'processing'`).Scan(&st.RunningJobs)
		_ = s.Store.Pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE status = 'failed'`).Scan(&st.FailedJobs)
		return &struct{ Body StatsResult }{Body: st}, nil
	})
}

func toUpsertInput(body RecordPayload) (ingest.UpsertInput, error) {
	ver, err := strconv.ParseInt(body.Version, 10, 64)
	if err != nil {
		return ingest.UpsertInput{}, huma.Error422UnprocessableEntity("invalid version")
	}
	chunks := make([]ingest.ExplicitChunkInput, 0, len(body.Chunks))
	for _, c := range body.Chunks {
		chunks = append(chunks, ingest.ExplicitChunkInput{ChunkID: c.ChunkID, Text: c.Text, Provenance: c.Provenance})
	}
	links := make([]ingest.LinkInput, 0, len(body.Links))
	for _, l := range body.Links {
		links = append(links, ingest.LinkInput{
			TargetCollection: l.TargetCollection,
			TargetExternalID: l.TargetExternalID,
			Relation:         l.Relation,
			Weight:           l.Weight,
			Evidence:         l.Evidence,
		})
	}
	media := make([]ingest.MediaInput, 0, len(body.Media))
	for _, m := range body.Media {
		media = append(media, ingest.MediaInput{
			MediaID:    m.MediaID,
			URI:        m.URI,
			MimeType:   m.MimeType,
			SHA256:     m.SHA256,
			Modality:   m.Modality,
			Enrich:     m.Enrich,
			Caption:    m.Caption,
			Transcript: m.Transcript,
			DurationMs: m.DurationMs,
			PageCount:  m.PageCount,
			Width:      m.Width,
			Height:     m.Height,
		})
	}
	fieldTerms := make([]ingest.FieldTermInput, 0, len(body.FieldTerms))
	for _, ft := range body.FieldTerms {
		fieldTerms = append(fieldTerms, ingest.FieldTermInput{
			Field:       ft.Field,
			Value:       ft.Value,
			CanonicalID: ft.CanonicalID,
		})
	}
	return ingest.UpsertInput{
		ExternalID:       body.ExternalID,
		ParentExternalID: body.ParentExternalID,
		SourceEpoch:      body.SourceEpoch,
		Version:          ver,
		ContentHash:      body.ContentHash,
		MetaHash:         body.MetaHash,
		Vector:           body.Vector,
		ValidFrom:        body.ValidFrom,
		ValidUntil:       body.ValidUntil,
		Title:            body.Title,
		Text:             body.Text,
		Fields:           body.Fields,
		FieldTerms:       fieldTerms,
		Tags:             body.Tags,
		Chunks:           chunks,
		Links:            links,
		Media:            media,
		Chunking:         body.Chunking,
		SkipEmbedding:    body.SkipEmbedding,
	}, nil
}

func (s *Server) handleUpsert(ctx context.Context, col *db.Collection, body RecordPayload) (*UpsertResult, error) {
	ui, err := toUpsertInput(body)
	if err != nil {
		return nil, err
	}
	out, err := s.Ingest.UpsertRecord(ctx, col, ui)
	if err != nil {
		return nil, mapIngestErr(err)
	}
	res := toUpsertResult(out)
	return &res, nil
}

func mapIngestErr(err error) error {
	switch {
	case errors.Is(err, ingest.ErrNotFound):
		return huma.Error404NotFound(err.Error())
	case errors.Is(err, ingest.ErrConflict), errors.Is(err, ingest.ErrMassDeleteStop):
		return huma.Error409Conflict(err.Error())
	case errors.Is(err, ingest.ErrBadRequest):
		return huma.Error422UnprocessableEntity(err.Error())
	default:
		return huma.Error500InternalServerError(err.Error())
	}
}

func toCollectionSummary(c *db.Collection) CollectionSummary {
	tc := c.TextConfig
	if tc == "" {
		tc = "english"
	}
	return CollectionSummary{
		Name:                 c.Name,
		TrustDomain:          c.TrustDomain,
		Description:          c.Description,
		EgressAllowed:        c.EgressAllowed,
		ValidTimeDefault:     c.ValidTimeDefault,
		SourceEpoch:          c.SourceEpoch,
		EpochSeq:             strconv.FormatInt(c.EpochSeq, 10),
		WriteSeq:             strconv.FormatInt(c.WriteSeq, 10),
		ProfileVersion:       c.ProfileVersion,
		ActiveGeneration:     strconv.FormatInt(c.ActiveGeneration, 10),
		StorageClass:         c.EffectiveStorageClass(),
		Vector:               c.Vector,
		TextConfig:           tc,
		FieldTermsFastupdate: c.FieldTermsFastupdate,
		FieldSchema:          c.FieldSchema,
		Profiles:             c.Profiles,
		Enrichment:           &c.Enrichment,
		Synonyms:             c.Synonyms,
	}
}

func toUpsertResult(o *ingest.UpsertOutput) UpsertResult {
	return UpsertResult{
		ExternalID:     o.ExternalID,
		Status:         o.Status,
		Version:        strconv.FormatInt(o.Version, 10),
		WriteSeq:       strconv.FormatInt(o.WriteSeq, 10),
		LexicalVisible: o.LexicalVisible,
		SemanticStatus: o.SemanticStatus,
		GenerationID:   strconv.FormatInt(o.GenerationID, 10),
	}
}

func toRecordResult(d *ingest.RecordDetails) RecordResult {
	tags := d.Tags
	if tags == nil {
		tags = []string{}
	}
	return RecordResult{
		ExternalID:       d.ExternalID,
		ParentExternalID: d.ParentExternalID,
		EpochSeq:         strconv.FormatInt(d.EpochSeq, 10),
		Version:          strconv.FormatInt(d.Version, 10),
		WriteSeq:         strconv.FormatInt(d.WriteSeq, 10),
		ContentHash:      d.ContentHash,
		MetaHash:         d.MetaHash,
		Deleted:          d.Deleted,
		Title:            d.Title,
		Text:             d.Text,
		Fields:           d.Fields,
		Tags:             tags,
		ChunkCount:       d.ChunkCount,
		EmbeddedCount:    d.EmbeddedCount,
		UpdatedAt:        d.UpdatedAt,
	}
}

func toReconcileSession(st *ingest.ReconcileSessionState) ReconcileSession {
	return ReconcileSession{
		SessionID:     st.SessionID.String(),
		Collection:    st.Collection,
		EpochSeq:      strconv.FormatInt(st.EpochSeq, 10),
		StartWriteSeq: strconv.FormatInt(st.StartWriteSeq, 10),
		Status:        st.Status,
		ReceivedCount: strconv.FormatInt(st.ReceivedCount, 10),
		PendingDelete: strconv.FormatInt(st.PendingDeletes, 10),
		ExpiresAt:     st.ExpiresAt,
	}
}

func convertFilterNode(in *FilterNode) (*filter.Node, error) {
	if in == nil {
		return nil, nil
	}
	out := &filter.Node{
		Field:       in.Field,
		Op:          string(in.Op),
		StringValue: in.StringValue,
		BoolValue:   in.BoolValue,
		TimeValue:   in.TimeValue,
		Threshold:   in.Threshold,
		Strings:     in.Strings,
	}
	if in.IntValue != nil {
		v, err := strconv.ParseInt(*in.IntValue, 10, 64)
		if err != nil {
			return nil, err
		}
		out.IntValue = &v
	}
	for _, s := range in.Ints {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, err
		}
		out.Ints = append(out.Ints, v)
	}
	for i := range in.And {
		ch, err := convertFilterNode(&in.And[i])
		if err != nil {
			return nil, err
		}
		out.And = append(out.And, *ch)
	}
	for i := range in.Or {
		ch, err := convertFilterNode(&in.Or[i])
		if err != nil {
			return nil, err
		}
		out.Or = append(out.Or, *ch)
	}
	if in.Not != nil {
		ch, err := convertFilterNode(in.Not)
		if err != nil {
			return nil, err
		}
		out.Not = ch
	}
	return out, nil
}

func encodeScopeFilter(in *FilterNode) (json.RawMessage, error) {
	if in == nil {
		return nil, nil
	}
	node, err := convertFilterNode(in)
	if err != nil {
		return nil, err
	}
	if err := filter.ValidateStructure(node); err != nil {
		return nil, err
	}
	raw, err := filter.MarshalNodeJSON(node)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(raw), nil
}

func decodeScopeFilterDTO(raw json.RawMessage) *FilterNode {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	node, err := filter.UnmarshalNodeJSON(raw)
	if err != nil || node == nil {
		return nil
	}
	return filterNodeToDTO(node)
}

func filterNodeToDTO(n *filter.Node) *FilterNode {
	if n == nil {
		return nil
	}
	out := &FilterNode{
		Field:       n.Field,
		Op:          FilterOp(n.Op),
		StringValue: n.StringValue,
		BoolValue:   n.BoolValue,
		TimeValue:   n.TimeValue,
		Threshold:   n.Threshold,
	}
	if n.IntValue != nil {
		s := strconv.FormatInt(*n.IntValue, 10)
		out.IntValue = &s
	}
	if len(n.Strings) > 0 {
		out.Strings = append([]string(nil), n.Strings...)
	}
	if len(n.Ints) > 0 {
		out.Ints = make([]string, len(n.Ints))
		for i, v := range n.Ints {
			out.Ints[i] = strconv.FormatInt(v, 10)
		}
	}
	if len(n.And) > 0 {
		out.And = make([]FilterNode, len(n.And))
		for i := range n.And {
			out.And[i] = *filterNodeToDTO(&n.And[i])
		}
	}
	if len(n.Or) > 0 {
		out.Or = make([]FilterNode, len(n.Or))
		for i := range n.Or {
			out.Or[i] = *filterNodeToDTO(&n.Or[i])
		}
	}
	if n.Not != nil {
		out.Not = filterNodeToDTO(n.Not)
	}
	return out
}

func convertSearchRequest(b SearchRequest) (search.Request, error) {
	wn, err := convertFilterNode(b.Where)
	if err != nil {
		return search.Request{}, err
	}
	req := search.Request{
		VectorQuery:     b.VectorQuery,
		Profile:         b.Profile,
		Query:           b.Query,
		Queries:         b.Queries,
		Modalities:      b.Modalities,
		IncludeMedia:    b.IncludeMedia,
		Mode:            b.Mode,
		Target:          b.Target,
		Limit:           b.Limit,
		Cursor:          b.Cursor,
		View:            b.View,
		FilterExpr:      b.Filter,
		Where:           wn,
		Refinements:     b.Refinements,
		AsOf:            b.AsOf,
		Route:           b.Route,
		Explain:         b.Explain,
		TypoTolerance:   b.TypoTolerance,
		Prefix:          b.Prefix,
		ExpandNeighbors: b.ExpandNeighbors,
		MMRDiversity:    b.MMRDiversity,
		MaxPerSource:    b.MaxPerSource,
		Stance:          b.Stance,
		UseLTR:          b.UseLTR,
		WaitMs:          b.WaitMs,
	}
	if b.MinWriteSeq != nil {
		v, err := strconv.ParseInt(*b.MinWriteSeq, 10, 64)
		if err != nil {
			return search.Request{}, err
		}
		req.MinWriteSeq = v
	}
	for _, qm := range b.QueryMedia {
		req.QueryMedia = append(req.QueryMedia, search.QueryMediaInput{
			URI:        qm.URI,
			MimeType:   qm.MimeType,
			DataBase64: qm.DataBase64,
		})
	}
	for _, ff := range b.Filters {
		req.Filters = append(req.Filters, search.FieldFilter{
			Field:         ff.Field,
			Op:            ff.Op,
			Value:         ff.Value,
			Threshold:     ff.Threshold,
			MatchMode:     ff.MatchMode,
			CaseFold:      ff.CaseFold,
			StripAccents:  ff.StripAccents,
			MaxCandidates: ff.MaxCandidates,
		})
	}
	if b.SimilarTo != nil {
		req.SimilarTo = &search.SimilarToSpec{
			RecordExternalID: b.SimilarTo.RecordExternalID,
			ExcludeSelf:      b.SimilarTo.ExcludeSelf,
		}
	}
	for _, s := range b.Sort {
		req.Sort = append(req.Sort, search.SortSpec{Field: s.Field, Dir: s.Dir})
	}
	for _, f := range b.Facets {
		req.Facets = append(req.Facets, search.FacetSpec{Field: f.Field, Limit: f.Limit, Disjunctive: f.Disjunctive, Scope: f.Scope})
	}
	if b.GroupBy != nil {
		req.GroupBy = &search.GroupBySpec{Field: b.GroupBy.Field, MaxPerGroup: b.GroupBy.MaxPerGroup}
	}
	if b.Graph != nil {
		req.Graph = &search.GraphSpec{
			Hops:            b.Graph.Hops,
			PPRAlpha:        b.Graph.PPRAlpha,
			Boost:           b.Graph.Boost,
			CrossCollection: b.Graph.CrossCollection,
		}
	}
	if b.Judge != nil {
		req.Judge = &search.JudgeSpec{
			Mode:           b.Judge.Mode,
			Criteria:       b.Judge.Criteria,
			MaxCandidates:  b.Judge.MaxCandidates,
			MaxTokens:      b.Judge.MaxTokens,
			DeadlineMs:     b.Judge.DeadlineMs,
			MinProbability: b.Judge.MinProbability,
			AbstainBelow:   b.Judge.AbstainBelow,
		}
	}
	return req, nil
}

func convertSearchResult(resp *search.Response) SearchResult {
	hits := make([]SearchHit, 0, len(resp.Hits))
	for _, h := range resp.Hits {
		sh := SearchHit{
			Collection:       h.Collection,
			RecordExternalID: h.RecordExternalID,
			ChunkID:          h.ChunkID,
			Version:          strconv.FormatInt(h.Version, 10),
			Score:            h.Score,
			VectorScore:      h.VectorScore,
			JudgeProb:        h.JudgeProb,
			Modality:         h.Modality,
			MediaURI:         h.MediaURI,
			MediaMime:        h.MediaMime,
			Locator:          h.Locator,
			Citation:         h.Citation,
			Title:            h.Title,
			Snippet:          h.Snippet,
			Text:             h.Text,
			Fields:           h.Fields,
			Provenance:       h.Provenance,
		}
		for _, fm := range h.FieldMatches {
			sh.FieldMatches = append(sh.FieldMatches, FieldMatchDTO{
				Field:        fm.Field,
				MatchedValue: fm.MatchedValue,
				CanonicalID:  fm.CanonicalID,
				Similarity:   fm.Similarity,
				MatchType:    fm.MatchType,
			})
		}
		for _, ec := range h.ExpandedChunks {
			sh.ExpandedChunks = append(sh.ExpandedChunks, ExpandedChunkDTO{
				ChunkID:    ec.ChunkID,
				ChunkIndex: ec.ChunkIndex,
				Modality:   ec.Modality,
				Text:       ec.Text,
			})
		}
		if h.Explain != nil {
			sh.Explain = &HitExplain{
				LexicalRank:   h.Explain.LexicalRank,
				LexicalBM25:   h.Explain.LexicalBM25,
				VectorRank:    h.Explain.VectorRank,
				FP16Cosine:    h.Explain.FP16Cosine,
				RRFScore:      h.Explain.RRFScore,
				GraphBoost:    h.Explain.GraphBoost,
				JudgeRaw:      h.Explain.JudgeRaw,
				JudgeProb:     h.Explain.JudgeProb,
				DecisionType:  h.Explain.DecisionType,
				LTRScore:      h.Explain.LTRScore,
				TitleCoverage: h.Explain.TitleCoverage,
			}
		}
		hits = append(hits, sh)
	}
	var facets map[string]FacetResult
	if len(resp.Facets) > 0 {
		facets = make(map[string]FacetResult, len(resp.Facets))
		for k, f := range resp.Facets {
			bks := make([]FacetBucket, 0, len(f.Buckets))
			for _, b := range f.Buckets {
				bks = append(bks, FacetBucket{Value: b.Value, Count: b.Count})
			}
			facets[k] = FacetResult{Domain: f.Domain, Exact: f.Exact, Truncated: f.Truncated, Buckets: bks}
		}
	}
	var routing *RoutingInfo
	if resp.Execution.Routing != nil {
		rt := resp.Execution.Routing
		routing = &RoutingInfo{
			Provider:             rt.Provider,
			ModelRev:             rt.ModelRev,
			Strategy:             rt.Strategy,
			StrategyConfidence:   rt.StrategyConfidence,
			NeedsRecencyProb:     rt.NeedsRecencyProb,
			NeedsGraphProb:       rt.NeedsGraphProb,
			NeedsJudgeProb:       rt.NeedsJudgeProb,
			AppliedMode:          rt.AppliedMode,
			AppliedRecencyWeight: rt.AppliedRecencyWeight,
			AppliedGraph:         rt.AppliedGraph,
			SkippedJudge:         rt.SkippedJudge,
		}
	}
	var stance *StanceSummaryDTO
	if resp.Stance != nil {
		stance = &StanceSummaryDTO{
			Label:            resp.Stance.Label,
			SupportingCount:  resp.Stance.SupportingCount,
			ConflictingCount: resp.Stance.ConflictingCount,
			UniqueSources:    resp.Stance.UniqueSources,
			TemporalSpan:     resp.Stance.TemporalSpan,
			Notes:            resp.Stance.Notes,
		}
	}
	var fuzzyDTO *FuzzyExecutionDTO
	if resp.Execution.Fuzzy != nil {
		fuzzyDTO = &FuzzyExecutionDTO{
			TimingMs:         resp.Execution.Fuzzy.TimingMs,
			CandidateCount:   resp.Execution.Fuzzy.CandidateCount,
			ResolvedEntities: resp.Execution.Fuzzy.ResolvedEntities,
			FallbackUsed:     resp.Execution.Fuzzy.FallbackUsed,
		}
	}
	var writeSeqStr string
	if resp.Execution.WriteSeq > 0 {
		writeSeqStr = strconv.FormatInt(resp.Execution.WriteSeq, 10)
	}
	return SearchResult{
		Hits:          hits,
		Facets:        facets,
		Stance:        stance,
		NextCursor:    resp.NextCursor,
		TotalEstimate: resp.TotalEstimate,
		Execution: ExecutionInfo{
			SearchID:         resp.Execution.SearchID,
			Outcome:          resp.Execution.Outcome,
			Mode:             resp.Execution.Mode,
			Degraded:         resp.Execution.Degraded,
			DegradedReason:   resp.Execution.DegradedReason,
			VectorPath:       resp.Execution.VectorPath,
			CalibrationState: resp.Execution.CalibrationState,
			CalibrationRev:   resp.Execution.CalibrationRev,
			JudgedCount:      resp.Execution.JudgedCount,
			Underfilled:      resp.Execution.Underfilled,
			ResolvedProfile:  resp.Execution.ResolvedProfile,
			ProfileVersion:   resp.Execution.ProfileVersion,
			GenerationID:     strconv.FormatInt(resp.Execution.GenerationID, 10),
			LTRModelVersion:  resp.Execution.LTRModelVersion,
			WriteSeq:         writeSeqStr,
			WaitedMs:         resp.Execution.WaitedMs,
			Fresh:            resp.Execution.Fresh,
			Freshness: FreshnessInfo{
				IndexedWriteSeq:    strconv.FormatInt(resp.Execution.Freshness.IndexedWriteSeq, 10),
				PendingEmbedJobs:   resp.Execution.Freshness.PendingEmbedJobs,
				GenerationCoverage: resp.Execution.Freshness.GenerationCoverage,
			},
			Routing: routing,
			Fuzzy:   fuzzyDTO,
			TimingMs: TimingMs{
				Route:      resp.Execution.TimingRouteMs,
				Lexical:    resp.Execution.TimingLexicalMs,
				QueryEmbed: resp.Execution.TimingEmbedMs,
				Vector:     resp.Execution.TimingVectorMs,
				Graph:      resp.Execution.TimingGraphMs,
				Load:       resp.Execution.TimingLoadMs,
				Judge:      resp.Execution.TimingJudgeMs,
				Rank:       resp.Execution.TimingRankMs,
				Facets:     resp.Execution.TimingFacetsMs,
				Total:      resp.Execution.TimingTotalMs,
			},
		},
	}
}
