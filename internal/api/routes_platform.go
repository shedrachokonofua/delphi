package api

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/google/uuid"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/eval"
	"github.com/shedrachokonofua/delphi/internal/recommend"
	"github.com/shedrachokonofua/delphi/internal/search"
)

// --- Context Assembly DTOs ---

type ContextRequest struct {
	RecordExternalID string  `json:"record_external_id" minLength:"1"`
	ChunkID          *string `json:"chunk_id,omitempty"`
	ExpandNeighbors  int     `json:"expand_neighbors,omitempty" minimum:"0" maximum:"5" required:"false"`
	IncludeParent    bool    `json:"include_parent,omitempty" required:"false"`
	MaxParentDepth   int     `json:"max_parent_depth,omitempty" minimum:"1" maximum:"4" required:"false"`
	MaxTokens        int     `json:"max_tokens,omitempty" minimum:"128" maximum:"32000" required:"false"`
}

// --- Feedback & Eval DTOs ---

type FeedbackRequest struct {
	InteractionID    string            `json:"interaction_id,omitempty" required:"false"`
	SearchID         *string           `json:"search_id,omitempty"`
	Collection       string            `json:"collection" minLength:"1"`
	RecordExternalID string            `json:"record_external_id" minLength:"1"`
	Action           string            `json:"action" enum:"impression,click,save,read,skip,dismiss,thumbs_up,thumbs_down"`
	Position         *int              `json:"position,omitempty"`
	Weight           float64           `json:"weight,omitempty" required:"false"`
	Metadata         map[string]string `json:"metadata,omitempty"`
}

type FeedbackResult struct {
	Recorded bool `json:"recorded"`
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
	Filter              *string     `json:"filter,omitempty"`
	Where               *FilterNode `json:"where,omitempty"`
	Limit               int         `json:"limit,omitempty" minimum:"1" maximum:"50" required:"false"`
	MMRDiversity        float64     `json:"mmr_diversity,omitempty" minimum:"0" maximum:"1" required:"false"`
	Novelty             float64     `json:"novelty,omitempty" minimum:"0" maximum:"1" required:"false"`
	TasteRubric         *string     `json:"taste_rubric,omitempty"`
	JudgeProvider       string      `json:"judge_provider,omitempty" required:"false"`
	ExcludeSeeds        bool        `json:"exclude_seeds,omitempty" required:"false"`
}

type DeleteGenerationResult struct {
	GenerationID string `json:"generation_id"`
	Retired      bool   `json:"retired"`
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
	}) (*struct{ Body contextasm.ContextResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "read")
		if err != nil {
			return nil, err
		}
		res, err := s.Context.Assemble(ctx, col, contextasm.Request{
			RecordExternalID: in.Body.RecordExternalID,
			ChunkID:          in.Body.ChunkID,
			ExpandNeighbors:  in.Body.ExpandNeighbors,
			IncludeParent:    in.Body.IncludeParent,
			MaxParentDepth:   in.Body.MaxParentDepth,
			MaxTokens:        in.Body.MaxTokens,
		})
		if errors.Is(err, contextasm.ErrNotFound) {
			return nil, huma.Error404NotFound("record not found")
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body contextasm.ContextResult }{Body: *res}, nil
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
		col, err := s.requireCollectionPerm(ctx, in.Body.Collection, "read")
		if err != nil {
			return nil, err
		}
		iss, sub := "anonymous", "anonymous"
		if p, ok := auth.PrincipalFromContext(ctx); ok {
			iss, sub = p.Issuer, p.Subject
		}
		ok, err := s.Eval.RecordFeedback(ctx, eval.FeedbackInput{
			InteractionID:    in.Body.InteractionID,
			SearchID:         in.Body.SearchID,
			CollectionID:     col.ID,
			RecordExternalID: in.Body.RecordExternalID,
			Issuer:           iss,
			Subject:          sub,
			Action:           in.Body.Action,
			Position:         in.Body.Position,
			Weight:           in.Body.Weight,
			Metadata:         in.Body.Metadata,
		})
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body FeedbackResult }{Body: FeedbackResult{Recorded: ok}}, nil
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
		g, err := s.Store.CreateGeneration(ctx, col, in.Body.EmbedModel, in.Body.LiteLLMModel, in.Body.ChunkerVersion)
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
		Col string `path:"col" pattern:"^[a-z0-9][a-z0-9._-]{0,62}$"`
		Gen string `path:"gen" pattern:"^[0-9]+$"`
	}) (*struct{ Body GenerationResult }, error) {
		col, err := s.requireCollectionPerm(ctx, in.Col, "admin")
		if err != nil {
			return nil, err
		}
		genID, _ := strconv.ParseInt(in.Gen, 10, 64)
		g, err := s.Store.PromoteGeneration(ctx, col, genID)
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
			col, err := s.requireCollectionPerm(ctx, tc.Name, "read")
			if err != nil {
				return nil, err
			}
			wn, err := convertFilterNode(tc.Where)
			if err != nil {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			targets = append(targets, search.FederatedTarget{
				Collection: col,
				Profile:    tc.Profile,
				Weight:     tc.Weight,
				Reserve:    tc.Reserve,
				FilterExpr: tc.Filter,
				Where:      wn,
			})
		}
		resp, err := s.Search.SearchFederated(ctx, search.FederatedRequest{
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
		})
		if err != nil {
			if errors.Is(err, search.ErrBadRequest) {
				return nil, huma.Error422UnprocessableEntity(err.Error())
			}
			return nil, huma.Error500InternalServerError(err.Error())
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
		col, err := s.requireCollectionPerm(ctx, in.Col, "read")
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
			Issuer:              iss,
			Subject:             sub,
			FilterExpr:          in.Body.Filter,
			Where:               wn,
			Limit:               in.Body.Limit,
			MMRDiversity:        in.Body.MMRDiversity,
			Novelty:             in.Body.Novelty,
			TasteRubric:         in.Body.TasteRubric,
			JudgeProvider:       in.Body.JudgeProvider,
			ExcludeSeeds:        in.Body.ExcludeSeeds,
		})
		if errors.Is(err, recommend.ErrBadRequest) {
			return nil, huma.Error422UnprocessableEntity(err.Error())
		}
		if err != nil {
			return nil, huma.Error500InternalServerError(err.Error())
		}
		return &struct{ Body recommend.RecommendResult }{Body: *res}, nil
	})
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
