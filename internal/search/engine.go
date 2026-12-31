package search

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	pgvector "github.com/pgvector/pgvector-go"
	"github.com/shedrachokonofua/delphi/internal/analytics"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/fuzzy"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/judge"
	"github.com/shedrachokonofua/delphi/internal/lru"
	"github.com/shedrachokonofua/delphi/internal/ltr"
	"github.com/shedrachokonofua/delphi/internal/media"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/nearest"
	"github.com/shedrachokonofua/delphi/internal/telemetry"
	"github.com/shedrachokonofua/delphi/internal/worker"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"
)

var ErrBadRequest = errors.New("bad request")

type SortSpec struct {
	Field string
	Dir   string // asc | desc
}

type FacetSpec struct {
	Field       string
	Limit       int
	Disjunctive bool
	Scope       string // "" / "filter" | "query"
}

type GroupBySpec struct {
	Field       string
	MaxPerGroup int
}

type SimilarToSpec struct {
	RecordExternalID string
	ExcludeSelf      bool
}

type GraphSpec struct {
	Hops            int
	PPRAlpha        float64
	Boost           float64
	CrossCollection bool
}

type JudgeSpec struct {
	Mode           string
	Criteria       *string
	MaxCandidates  int
	MaxTokens      int
	DeadlineMs     int
	MinProbability *float64
	AbstainBelow   *float64
}

type Request struct {
	VectorQuery           []float32
	Profile               string
	Query                 *string
	Queries               []string
	QueryMedia            []QueryMediaInput
	Modalities            []string
	IncludeMedia          bool
	SimilarTo             *SimilarToSpec
	Mode                  string // hybrid | lexical | semantic
	Target                string // passages | records
	Limit                 int
	Cursor                *string
	View                  string // compact | full | ids_only
	FilterExpr            *string
	Where                 *filter.Node
	Filters               []FieldFilter // Mandatory field-scoped fuzzy/exact/prefix/substring filters (ANDed independently of ranking)
	MandatoryFilter       *filter.Node  // Authz row-level scope filter; unconditionally ANDed with user filter
	ScopeHash             string        // Deterministic SHA-256 hex digest of MandatoryFilter for cache isolation
	CallerIssuer          string        // Verified caller issuer for scoping personal LTR click priors
	CallerSubject         string        // Verified caller subject for scoping personal LTR click priors
	Refinements           map[string][]string
	AsOf                  *time.Time
	Sort                  []SortSpec
	Facets                []FacetSpec
	GroupBy               *GroupBySpec
	Graph                 *GraphSpec
	Judge                 *JudgeSpec
	Route                 *bool
	Explain               bool
	TypoTolerance         bool
	Prefix                bool
	ExpandNeighbors       int
	MMRDiversity          float64
	MaxPerSource          int
	Stance                bool
	UseLTR                *bool
	MinWriteSeq           int64
	WaitMs                *int
	AuthorizedCollections map[int]AuthorizedCollection
}

type RoutingInfo struct {
	Provider             string
	ModelRev             string
	Strategy             string
	StrategyConfidence   float64
	NeedsRecencyProb     float64
	NeedsGraphProb       float64
	NeedsJudgeProb       float64
	AppliedMode          string
	AppliedRecencyWeight float64
	AppliedGraph         bool
	SkippedJudge         bool
}

type HitExplain struct {
	LexicalRank   *int
	LexicalBM25   *float64
	VectorRank    *int
	FP16Cosine    *float64
	RRFScore      *float64
	GraphBoost    *float64
	JudgeRaw      *float64
	JudgeProb     *float64
	DecisionType  *string
	LTRScore      *float64
	TitleCoverage *float64
}

type Hit struct {
	VectorScore      *float64
	Collection       string
	RecordExternalID string
	ChunkID          *string
	Version          int64
	Score            float64
	JudgeProb        *float64
	Modality         string
	MediaURI         *string
	MediaMime        *string
	Locator          map[string]string
	Citation         string
	Title            *string
	Snippet          *string
	Text             *string
	Fields           map[string]string
	Provenance       map[string]string
	FieldMatches     []FieldMatch
	ExpandedChunks   []ExpandedChunk
	Explain          *HitExplain
}

type FacetBucket struct {
	Value string
	Count int
}

type FacetResult struct {
	Domain    string // lexical_match | filter_eligible
	Exact     bool
	Truncated bool
	Buckets   []FacetBucket
}

type Execution struct {
	SearchID         string
	Outcome          string // ok | no_hits | abstain | degraded | unjudged
	Mode             string
	Degraded         bool
	DegradedReason   *string
	VectorPath       string // none | exact_fp16 | split_bits_exact
	CalibrationState string // none | calibrated
	CalibrationRev   *string
	JudgedCount      int
	Underfilled      bool
	ResolvedProfile  string
	ProfileVersion   int
	GenerationID     int64
	LTRModelVersion  *int
	WriteSeq         int64
	WaitedMs         int
	Fresh            *bool
	Freshness        db.Freshness
	Routing          *RoutingInfo
	Fuzzy            *FuzzyExecution
	TimingRouteMs    int
	TimingLexicalMs  int
	TimingEmbedMs    int
	TimingVectorMs   int
	TimingGraphMs    int
	TimingLoadMs     int // reading the text and fields of candidates and hits
	TimingJudgeMs    int
	TimingRankMs     int // learned ranking and diversity
	TimingFacetsMs   int
	TimingTotalMs    int
}

type Response struct {
	Hits          []Hit
	Facets        map[string]FacetResult
	Stance        *StanceSummary
	NextCursor    *string
	TotalEstimate *int
	Execution     Execution
}

// defaultHybridEmbedWait leaves callers that give up after 10 s time to receive the keyword results.
const defaultHybridEmbedWait = 5 * time.Second

var errEmbedWaitExceeded = errors.New("query embedding exceeded the hybrid wait")

type Engine struct {
	// HybridEmbedWait is how long a hybrid search waits, in total for all its queries, for their embeddings
	// before it answers with keyword results only.
	HybridEmbedWait time.Duration

	Store        *db.Store
	Scheduler    *worker.Scheduler
	Judges       map[string]judge.Judge
	Metrics      *metrics.Registry
	MediaFetcher *media.Fetcher
	LTR          *ltr.Service
	Fuzzy        *fuzzy.Engine
	Analytics    *analytics.Recorder
	EmbedL2      L2Cache
	RouteL2      L2Cache
	embedCache   *lru.Cache[string, []float32]
	routeCache   *lru.Cache[string, *judge.RouteDecision]
	lexemeCache  *lru.Cache[string, []string]
}

func NewEngine(store *db.Store, sched *worker.Scheduler, judges ...judge.Judge) *Engine {
	jm := map[string]judge.Judge{}
	for _, j := range judges {
		if j != nil {
			jm[j.Name()] = j
		}
	}
	return &Engine{
		HybridEmbedWait: defaultHybridEmbedWait,

		Store:       store,
		Scheduler:   sched,
		Judges:      jm,
		embedCache:  lru.New[string, []float32](1024, 15*time.Minute),
		routeCache:  lru.New[string, *judge.RouteDecision](512, 10*time.Minute),
		lexemeCache: lru.New[string, []string](lexemeCacheSize, lexemeCacheTTL),
	}
}

type candItem struct {
	recordScore    *float64
	key            string // passage_id or record_id string key
	collectionID   int
	collectionName string
	recordID       int64
	passageID      int64
	setID          int64
	chunkIndex     int
	externalID     string
	chunkID        *string
	version        int64
	modality       string
	mediaURI       *string
	mediaMime      *string
	derivedText    *string
	locator        map[string]string
	title          *string
	text           string
	tokenCount     int
	fields         map[string]string
	provenance     map[string]string
	expandedChunks []ExpandedChunk
	groupVal       string
	occurredAt     *time.Time
	hydrated       bool
	lexRank        int
	lexBM25        float64
	hasLex         bool
	vecRank        int
	fp16Cosine     float64
	hasVec         bool
	rrfScore       float64
	graphBoost     float64
	titleCoverage  float64
	bodyCoverage   float64
	exactPhrase    bool
	judgeRaw       *float64
	judgeProb      *float64
	decisionType   *string
	ltrScore       *float64
	finalScore     float64
}

func (e *Engine) Search(ctx context.Context, col *db.Collection, req Request) (resp *Response, retErr error) {
	tTotal := time.Now()
	searchID := uuid.NewString()
	profileForMetrics := "unknown"
	ctx, span := telemetry.Tracer(tracerName).Start(ctx, "search")
	defer func() {
		endSearchSpan(span, searchID, col, profileForMetrics, req, resp, retErr)
	}()
	defer func() {
		reranked := false
		status := "ok"
		if retErr != nil {
			status = "error"
		} else if resp != nil {
			reranked = resp.Execution.JudgedCount > 0
			if resp.Execution.Degraded {
				status = "degraded"
			}
		}
		e.Metrics.ObserveSearch(profileForMetrics, reranked, status, time.Since(tTotal))
		if e.Analytics != nil && col != nil && resp != nil && retErr == nil {
			qText := ""
			if req.Query != nil {
				qText = *req.Query
			} else if len(req.Queries) > 0 {
				qText = req.Queries[0]
			}
			var topScore *float64
			if len(resp.Hits) > 0 {
				sc := resp.Hits[0].Score
				topScore = &sc
			}
			degReason := ""
			if resp.Execution.DegradedReason != nil {
				degReason = *resp.Execution.DegradedReason
			}
			e.Analytics.Record(analytics.QueryEvent{
				SearchID:       resp.Execution.SearchID,
				CollectionID:   col.ID,
				ProfileName:    resp.Execution.ResolvedProfile,
				QueryText:      qText,
				Mode:           resp.Execution.Mode,
				Outcome:        resp.Execution.Outcome,
				HitCount:       len(resp.Hits),
				TopScore:       topScore,
				Degraded:       resp.Execution.Degraded,
				DegradedReason: degReason,
				LatencyMs:      resp.Execution.TimingTotalMs,
				LexicalMs:      resp.Execution.TimingLexicalMs,
				VectorMs:       resp.Execution.TimingVectorMs,
				JudgeMs:        resp.Execution.TimingJudgeMs,
				ScopeHash:      req.ScopeHash,
				HadFuzzyFilter: len(req.Filters) > 0,
			})
		}
	}()

	if req.FilterExpr != nil && req.Where != nil {
		return nil, fmt.Errorf("%w: filter and where are mutually exclusive", ErrBadRequest)
	}

	profileName, prof, err := col.ResolveProfile(req.Profile)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	profileForMetrics = profileName

	mode := req.Mode
	if mode == "" {
		mode = prof.Mode
	}
	target := req.Target
	if target == "" {
		target = prof.Target
	}
	mode, target, err = req.resolveRetrieval(col, mode, target)
	if err != nil {
		return nil, err
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 10
	}
	if limit > 250 {
		limit = 250
	}
	view := req.View
	if view == "" {
		view = "full"
	}

	// Build normalized query variants (max 4, deduplicated)
	var queries []string
	seenQ := map[string]bool{}
	addQ := func(q string) {
		q = strings.TrimSpace(q)
		if q != "" && !seenQ[q] && len(queries) < 4 {
			seenQ[q] = true
			queries = append(queries, q)
		}
	}
	if req.Query != nil {
		addQ(*req.Query)
	}
	for _, q := range req.Queries {
		addQ(q)
	}
	if req.SimilarTo != nil {
		mode = "semantic"
	}
	hasQueryMedia := len(req.QueryMedia) > 0
	var queryMMInput *worker.EmbedInput
	var queryImageDataURI string
	if hasQueryMedia {
		mmIn, imgURI, err := e.prepareQueryMedia(ctx, req.QueryMedia)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrBadRequest, err)
		}
		queryMMInput = mmIn
		queryImageDataURI = imgURI
		if len(queries) == 0 {
			mode = "semantic"
		}
	}
	if len(queries) == 0 && !hasQueryMedia && req.SimilarTo == nil && req.VectorQuery == nil {
		// Filter/sort-only browse mode (Algolia / Mnemo inbox browse)
		mode = "lexical"
	}

	// Pillar 2: Parse exact "phrases", NEAR/n proximity, CamelCase/snake_case identifiers, and collection synonyms
	var lexOps LexicalOps
	var lexQueries []string
	if len(queries) > 0 {
		lexOps = ParseLexicalOperators(queries[0])
		baseQ := lexOps.CleanQuery
		if baseQ == "" {
			baseQ = queries[0]
		}
		lexQueries = append(lexQueries, ExpandIdentifierQuery(baseQ))
		for _, q := range queries[1:] {
			lexQueries = append(lexQueries, ExpandIdentifierQuery(q))
		}
		for _, synQ := range ExpandSynonyms(baseQ, col.Synonyms) {
			if len(lexQueries) < 6 {
				lexQueries = append(lexQueries, ExpandIdentifierQuery(synQ))
			}
		}
	}

	// Parse filter expression if provided
	rootFilter := req.Where
	if req.FilterExpr != nil && strings.TrimSpace(*req.FilterExpr) != "" {
		parsed, err := filter.ParseExpression(*req.FilterExpr, col.FieldSchema)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrBadRequest, err)
		}
		rootFilter = parsed
	}

	// Fire async Judge prewarm right at request start if profile uses a judge!
	activeJudge := e.Judges[prof.JudgeProvider]
	if activeJudge != nil && activeJudge.RequiresEgress() && !col.EgressAllowed {
		return nil, fmt.Errorf("%w: collection %s has egress_allowed=false for judge %s", ErrBadRequest, col.Name, activeJudge.Name())
	}

	var waitedMs int
	var freshPtr *bool
	var currentWriteSeq int64
	if req.MinWriteSeq > 0 {
		maxWait := 500
		if req.WaitMs != nil {
			maxWait = *req.WaitMs
		}
		var fresh bool
		currentWriteSeq, waitedMs, fresh = waitForWriteSeq(ctx, req.MinWriteSeq, maxWait, func(qctx context.Context) (int64, error) {
			return e.Store.GetCollectionWriteSeqAtLeast(qctx, col, req.MinWriteSeq)
		})
		freshPtr = &fresh
	}

	freshness := e.startFreshness(ctx, col)
	execInfo := Execution{
		SearchID:         searchID,
		Outcome:          "ok",
		Mode:             mode,
		VectorPath:       "none",
		CalibrationState: "none",
		ResolvedProfile:  profileName,
		ProfileVersion:   col.ProfileVersion,
		GenerationID:     col.ActiveGeneration,
		WriteSeq:         currentWriteSeq,
		WaitedMs:         waitedMs,
		Fresh:            freshPtr,
	}

	// --- Mandatory Field-Scoped Fuzzy Filters (evaluated independently of full-text ranking!) ---
	var (
		allowedRecIDs []int64
		fuzzyMatches  map[int64][]FieldMatch
	)
	if len(req.Filters) > 0 {
		ids, matches, fExec, err := e.resolveMandatoryFieldFilters(ctx, col, req.Filters, req.MandatoryFilter)
		if err != nil {
			return nil, err
		}
		execInfo.Fuzzy = fExec
		allowedRecIDs = ids
		fuzzyMatches = matches
		// Unmatched mandatory filter MUST return zero results immediately (and empty scoped facet buckets)!
		if len(allowedRecIDs) == 0 {
			zero := 0
			execInfo.Outcome = "no_hits"
			var emptyFacets map[string]FacetResult
			if len(req.Facets) > 0 {
				emptyFacets = make(map[string]FacetResult, len(req.Facets))
				for _, fs := range req.Facets {
					dom := "filter_eligible"
					if strings.EqualFold(fs.Scope, "query") {
						dom = "query_match"
					}
					emptyFacets[fs.Field] = FacetResult{
						Domain:  dom,
						Exact:   true,
						Buckets: []FacetBucket{},
					}
				}
			}
			execInfo.Freshness, _ = freshness()
			execInfo.TimingTotalMs = int(time.Since(tTotal).Milliseconds())
			return &Response{
				Hits:          []Hit{},
				Facets:        emptyFacets,
				TotalEstimate: &zero,
				Execution:     execInfo,
			}, nil
		}
	}

	// Explicit sort browse/lexical mode (supports deterministic keyset pagination for Mnemo inbox!)
	if len(req.Sort) > 0 && req.SimilarTo == nil && (mode == "lexical" || len(queries) == 0) {
		stepCtx, endStep := startStep(ctx, "search.sorted")
		resp, err := e.searchSortedRecords(stepCtx, col, req, req.MandatoryFilter, rootFilter, queries, allowedRecIDs, fuzzyMatches, limit, view, execInfo, tTotal)
		endStep(err)
		return resp, err
	}

	// Pure mandatory-fuzzy-filter mode with no full-text/media/similar query
	if len(queries) == 0 && !hasQueryMedia && req.SimilarTo == nil && req.VectorQuery == nil && len(allowedRecIDs) > 0 {
		return e.searchFuzzyOnlyRecords(ctx, col, req, rootFilter, allowedRecIDs, fuzzyMatches, limit, view, execInfo, tTotal)
	}

	effRecencyWeight := prof.RecencyWeight
	effRecencyHalfLife := prof.RecencyHalfLife
	effGraph := req.Graph
	skippedJudge := false

	// --- Optional Pre-Retrieval Query Routing + Speculative Parallel Retrieval ---
	// When routing is enabled, run the cloud /v1/decisions route call in parallel with
	// lexical BM25 and (query_embed -> vector) using isolated per-leg candidate maps,
	// hiding the entire 50-430ms retrieval stage behind the ~300ms route RTT while
	// applying 100% of the router's exact decision afterward (cancelling any unused leg).
	wantRoute := (prof.RouterProvider != "" && prof.RouterProvider != "none")
	if req.Route != nil {
		wantRoute = *req.Route
	}
	var activeRouter judge.Router
	routerName := ""
	if wantRoute && len(queries) > 0 && req.SimilarTo == nil && req.VectorQuery == nil && len(req.Sort) == 0 {
		routerName = prof.RouterProvider
		if routerName == "" || routerName == "none" {
			routerName = "decision"
		}
		if rj, ok := e.Judges[routerName].(judge.Router); ok && rj != nil {
			if rj.RequiresEgress() && !col.EgressAllowed {
				return nil, fmt.Errorf("%w: collection %s has egress_allowed=false for router %s", ErrBadRequest, col.Name, rj.Name())
			}
			activeRouter = rj
		} else if req.Route != nil && *req.Route {
			return nil, fmt.Errorf("%w: unknown router provider %q", ErrBadRequest, routerName)
		}
	}

	candLimit := max(40, min(max(120, limit), max(limit*4, prof.JudgeMaxCand*2)))

	// Determine which legs can run speculatively in parallel right now.
	specLex := len(lexQueries) > 0 && (mode == "hybrid" || mode == "lexical" || (activeRouter != nil && req.Mode == ""))
	specVec := col.HasManagedVectors() && col.ActiveGeneration > 0 && req.SimilarTo == nil && (len(queries) > 0 || hasQueryMedia) && e.Scheduler != nil && (mode == "hybrid" || mode == "semantic" || (activeRouter != nil && req.Mode == ""))

	// Launch Goroutine 0: Pre-retrieval Decision Router (with pure profile-versioned LRU cache).
	var (
		routeDec   *judge.RouteDecision
		routeErr   error
		routeDurMs int
		routeWG    sync.WaitGroup
	)
	if activeRouter != nil {
		routeCacheKey := ScopedCacheKey(req.ScopeHash, col.Name, strconv.Itoa(col.ProfileVersion), routerName, col.Description, queries[0])
		if cached, ok := e.routeCache.Get(routeCacheKey); ok {
			e.Metrics.IncSearchCache("route", true)
			routeDec = cached
			routeDurMs = 0
		} else if e.RouteL2 != nil {
			l2Key := HashCacheKey(routeCacheKey)
			if raw, ok := e.RouteL2.Get(ctx, l2Key); ok {
				var dec judge.RouteDecision
				if err := json.Unmarshal(raw, &dec); err == nil {
					e.Metrics.IncSearchCacheTier("route", "l2_hit")
					e.routeCache.Set(routeCacheKey, &dec)
					routeDec = &dec
					routeDurMs = 0
				}
			}
		}
		if routeDec == nil {
			e.Metrics.IncSearchCache("route", false)
			routeWG.Add(1)
			go func() {
				defer routeWG.Done()
				tRoute := time.Now()
				stepCtx, endStep := startStep(ctx, "search.route")
				dec, rerr := activeRouter.Route(stepCtx, judge.RouteRequest{
					CollectionName:        col.Name,
					CollectionDescription: col.Description,
					Query:                 queries[0],
					DeadlineMs:            prof.RouterDeadlineMs,
				})
				endStep(rerr)
				routeDurMs = int(time.Since(tRoute).Milliseconds())
				routeDec = dec
				routeErr = rerr
				if rerr == nil && dec != nil {
					if dec.LatencyMs > 0 {
						routeDurMs = dec.LatencyMs
					}
					e.routeCache.Set(routeCacheKey, dec)
					if e.RouteL2 != nil {
						if raw, err := json.Marshal(dec); err == nil {
							e.RouteL2.Set(HashCacheKey(routeCacheKey), raw)
						}
					}
				}
			}()
		}
	}

	// Launch Goroutine 1: Lexical BM25 into its own isolated map.
	lexCtx, lexCancel := context.WithCancel(ctx)
	defer lexCancel()
	lexCands := map[string]*candItem{}
	var (
		lexList  [][]string
		lexErr   error
		lexDurMs int
		lexWG    sync.WaitGroup
	)
	if specLex {
		lexWG.Add(1)
		go func() {
			defer lexWG.Done()
			tLex := time.Now()
			stepCtx, endStep := startStep(lexCtx, "search.lexical")
			defer func() { endStep(lexErr, attribute.Int("delphi.candidates", len(lexCands))) }()
			for _, q := range lexQueries {
				ids, err := e.runLexicalLeg(stepCtx, col, target, q, req.Modalities, allowedRecIDs, candLimit, req.MandatoryFilter, rootFilter, req.Refinements, req.AsOf, lexCands)
				if err != nil {
					lexErr = err
					return
				}
				lexList = append(lexList, ids)
			}
			// Pillar 2: Run pg_trgm typo/prefix leg when explicitly requested or when BM25 is sparse
			needTypoOrPrefix := req.Prefix || req.TypoTolerance || (len(lexCands) < min(3, limit) && len(lexOps.Phrases) == 0 && len(lexOps.Near) == 0)
			if needTypoOrPrefix && lexOps.CleanQuery != "" {
				if ids, err := e.runTypoAndPrefixLeg(stepCtx, col, lexOps.CleanQuery, req.Prefix, req.Modalities, allowedRecIDs, candLimit, req.MandatoryFilter, rootFilter, req.Refinements, req.AsOf, lexCands); err == nil && len(ids) > 0 {
					lexList = append(lexList, ids)
				}
			}
			lexDurMs = int(time.Since(tLex).Milliseconds())
		}()
	}

	// Launch Goroutine 2: Query Embedding (pure LRU cache) -> Split Exact Vector Leg into its own isolated map.
	vecCtx, vecCancel := context.WithCancel(ctx)
	defer vecCancel()
	// The embedding step can be abandoned on its own, so it has its own context. The router may still change
	// the mode, so no deadline is set here.
	embedCtx, abandonEmbed := context.WithCancelCause(vecCtx)
	defer abandonEmbed(nil)
	embedded := make(chan struct{})
	vecCands := map[string]*candItem{}
	var (
		vecList    [][]string
		vecPath    = "none"
		embedStart time.Time
		embedTook  time.Duration
		embedErr   error
		vecErr     error
		vecDurMs   int
		vecWG      sync.WaitGroup
	)
	if specVec {
		litellmModel := e.Store.GetGenerationLiteLLMModel(ctx, col.ActiveGeneration)
		vecWG.Add(1)
		embedStart = time.Now()
		go func() {
			defer vecWG.Done()
			stepCtx, endEmbed := startStep(embedCtx, "search.embed")
			vecs, cachedVecs, err := e.embedQueries(stepCtx, litellmModel, prof.QueryInstruct, req.ScopeHash, queries, queryMMInput)
			embedTook = time.Since(embedStart)
			if err != nil && errors.Is(context.Cause(embedCtx), errEmbedWaitExceeded) {
				err = errEmbedWaitExceeded
			}
			embedErr = err
			endEmbed(err, attribute.Int("delphi.embed.vectors", len(vecs)), attribute.Int("delphi.embed.cached", cachedVecs))
			close(embedded)
			if err != nil || len(vecs) == 0 {
				return
			}
			tVec := time.Now()
			stepCtx, endStep := startStep(vecCtx, "search.vector")
			defer func() { endStep(vecErr, attribute.Int("delphi.candidates", len(vecCands))) }()
			for _, qv := range vecs {
				ids, vp, err := e.runVectorLeg(stepCtx, col, prof, qv, req.Modalities, allowedRecIDs, candLimit, nil, req.MandatoryFilter, rootFilter, req.Refinements, req.AsOf, vecCands)
				if err != nil {
					vecErr = err
					return
				}
				vecPath = vp
				vecList = append(vecList, ids)
			}
			vecDurMs = int(time.Since(tVec).Milliseconds())
		}()
	}

	// Wait for Pre-Retrieval Router first and apply 100% of its decision.
	if activeRouter != nil {
		routeWG.Wait()
		execInfo.TimingRouteMs = routeDurMs
		if routeErr != nil {
			// Fail-open to static profile defaults on router timeout/transient error.
			execInfo.Degraded = true
			reason := "router_unavailable"
			execInfo.DegradedReason = &reason
		} else if routeDec != nil {
			if req.Mode == "" {
				switch {
				case routeDec.Strategy == "lexical" && routeDec.StrategyConfidence >= 0.65:
					mode = "lexical"
				case routeDec.Strategy == "semantic" && routeDec.StrategyConfidence >= 0.70:
					if !col.HasManagedVectors() || col.ActiveGeneration == 0 {
						mode = "lexical"
					} else if fr, ferr := freshness(); ferr == nil && fr.GenerationCoverage >= 0.90 {
						mode = "semantic"
					} else {
						mode = "hybrid"
					}
				default:
					if !col.HasManagedVectors() || col.ActiveGeneration == 0 {
						mode = "lexical"
					} else {
						mode = "hybrid"
					}
				}
				execInfo.Mode = mode
			}
			if routeDec.NeedsRecencyProb >= 0.65 {
				rw := prof.RouterRecencyWeight
				if rw <= 0 {
					rw = 0.18
				}
				if rw > effRecencyWeight {
					effRecencyWeight = rw
				}
				if effRecencyHalfLife == "" {
					effRecencyHalfLife = "30d"
				}
			}
			appliedGraph := effGraph != nil && effGraph.Hops > 0
			if (effGraph == nil || effGraph.Hops == 0) && routeDec.NeedsGraphProb >= 0.65 && prof.RouterGraphHops > 0 {
				hops := prof.RouterGraphHops
				if hops > 2 {
					hops = 2
				}
				effGraph = &GraphSpec{Hops: hops, PPRAlpha: 0.15, Boost: 0.25}
				appliedGraph = true
			}
			canSkipJudge := prof.RouterSkipJudge == nil || *prof.RouterSkipJudge
			if activeJudge != nil && canSkipJudge && req.Judge == nil && routeDec.NeedsJudgeProb < 0.45 {
				activeJudge = nil
				skippedJudge = true
			}
			execInfo.Routing = &RoutingInfo{
				Provider:             routeDec.Provider,
				ModelRev:             routeDec.ModelRev,
				Strategy:             routeDec.Strategy,
				StrategyConfidence:   routeDec.StrategyConfidence,
				NeedsRecencyProb:     routeDec.NeedsRecencyProb,
				NeedsGraphProb:       routeDec.NeedsGraphProb,
				NeedsJudgeProb:       routeDec.NeedsJudgeProb,
				AppliedMode:          mode,
				AppliedRecencyWeight: effRecencyWeight,
				AppliedGraph:         appliedGraph,
				SkippedJudge:         skippedJudge,
			}
		}
	}

	if activeJudge != nil && len(queries) > 0 && view != "ids_only" && len(req.Sort) == 0 {
		activeJudge.Prewarm(ctx)
	}

	// Cancel any speculative leg that the router decided not to use, and drain cleanly (zero goroutine leaks).
	wantLex := (mode == "hybrid" || mode == "lexical") && len(queries) > 0
	wantVec := mode == "hybrid" || mode == "semantic"
	if !wantLex {
		lexCancel()
	}
	if !wantVec {
		vecCancel()
	}
	// Only now is the mode final: a hybrid search can do without its embeddings, a semantic one cannot.
	if specVec && mode == "hybrid" {
		timeout := time.NewTimer(e.HybridEmbedWait - time.Since(embedStart))
		select {
		case <-embedded:
		case <-timeout.C:
			abandonEmbed(errEmbedWaitExceeded)
		}
		timeout.Stop()
	}
	lexWG.Wait()
	vecWG.Wait()

	cands := map[string]*candItem{}
	if wantLex {
		if lexErr != nil {
			return nil, fmt.Errorf("lexical leg: %w", lexErr)
		}
		execInfo.TimingLexicalMs = lexDurMs
		cands = lexCands
	} else {
		lexList = nil
	}

	if wantVec {
		if col.Vector != nil {
			start := time.Now()
			stepCtx, endStep := startStep(ctx, "search.vector")
			ids, err := e.runRecordVectorLeg(stepCtx, col, req, rootFilter, allowedRecIDs, candLimit, cands)
			endStep(err, attribute.Int("delphi.candidates", len(ids)))
			if err != nil {
				return nil, fmt.Errorf("record vector leg: %w", err)
			}
			execInfo.VectorPath = "record_exact"
			execInfo.TimingVectorMs = int(time.Since(start).Milliseconds())
			vecList = append(vecList, ids)
		} else if req.SimilarTo != nil {
			tEmb := time.Now()
			stepCtx, endStep := startStep(ctx, "search.embed")
			sv, err := e.loadSimilarVector(stepCtx, col, req.SimilarTo.RecordExternalID, req.MandatoryFilter)
			endStep(err)
			if err != nil {
				return nil, err
			}
			execInfo.TimingEmbedMs = int(time.Since(tEmb).Milliseconds())
			tVec := time.Now()
			stepCtx, endStep = startStep(ctx, "search.vector")
			ids, vp, err := e.runVectorLeg(stepCtx, col, prof, sv, req.Modalities, allowedRecIDs, candLimit, req.SimilarTo, req.MandatoryFilter, rootFilter, req.Refinements, req.AsOf, cands)
			endStep(err, attribute.Int("delphi.candidates", len(ids)))
			if err != nil {
				return nil, fmt.Errorf("vector leg: %w", err)
			}
			execInfo.VectorPath = vp
			execInfo.TimingVectorMs = int(time.Since(tVec).Milliseconds())
			vecList = append(vecList, ids)
		} else if specVec {
			execInfo.TimingEmbedMs = int(embedTook.Milliseconds())
			// Embeddings that arrived late while the router was still deciding do not count either.
			if mode == "hybrid" && embedTook > e.HybridEmbedWait {
				embedErr = errEmbedWaitExceeded
			}
			if embedErr != nil {
				// A caller that is gone gets no degraded answer.
				if mode == "hybrid" && ctx.Err() == nil {
					execInfo.Degraded = true
					reason := "embed_unavailable"
					execInfo.DegradedReason = &reason
					execInfo.Outcome = "degraded"
					vecList = nil
				} else {
					return nil, fmt.Errorf("query embed: %w", embedErr)
				}
			} else if vecErr != nil {
				return nil, fmt.Errorf("vector leg: %w", vecErr)
			} else {
				execInfo.VectorPath = vecPath
				execInfo.TimingVectorMs = vecDurMs
				for k, vc := range vecCands {
					if existing, ok := cands[k]; ok {
						existing.hasVec = true
						existing.vecRank = vc.vecRank
						existing.fp16Cosine = vc.fp16Cosine
					} else {
						cands[k] = vc
					}
				}
			}
		}
	} else {
		vecList = nil
	}

	// --- RRF Fusion (k=60) + Pre-Rerank Recency Boost ---
	rrfK := float64(prof.RRFK)
	if rrfK <= 0 {
		rrfK = 60
	}
	for _, list := range lexList {
		for rank, k := range list {
			c := cands[k]
			c.rrfScore += 1.0 / (rrfK + float64(rank+1))
		}
	}
	for _, list := range vecList {
		for rank, k := range list {
			c := cands[k]
			c.rrfScore += 1.0 / (rrfK + float64(rank+1))
		}
	}

	// Apply pre-rerank recency boost if configured in profile or activated by pre-retrieval router
	if effRecencyWeight > 0 && effRecencyHalfLife != "" {
		if halfLife, err := parseDurationDays(effRecencyHalfLife); err == nil && halfLife > 0 {
			now := time.Now().UTC()
			for _, c := range cands {
				if c.occurredAt != nil {
					age := now.Sub(c.occurredAt.UTC())
					if age < 0 {
						age = 0
					}
					decay := math.Pow(0.5, age.Seconds()/halfLife.Seconds())
					c.rrfScore *= (1.0 + effRecencyWeight*decay)
				}
			}
		}
	}

	ordered := make([]*candItem, 0, len(cands))
	for _, c := range cands {
		c.finalScore = c.rrfScore
		ordered = append(ordered, c)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].finalScore != ordered[j].finalScore {
			return ordered[i].finalScore > ordered[j].finalScore
		}
		return candidateOrder(ordered[i], ordered[j])
	})

	// --- Associative Graph Boost (HippoRAG 2 style 1-2 hop PPR over record_links in <2ms!) ---
	if effGraph != nil && effGraph.Hops > 0 && len(ordered) > 0 {
		tGraph := time.Now()
		stepCtx, endStep := startStep(ctx, "search.graph")
		var gErr error
		if effGraph.CrossCollection && len(req.AuthorizedCollections) > 0 {
			gErr = e.applyCrossCollectionPPR(stepCtx, col, effGraph, req.AuthorizedCollections, ordered, cands)
		} else {
			gErr = e.applyGraphPPR(stepCtx, col, effGraph, req.MandatoryFilter, rootFilter, req.Refinements, req.AsOf, ordered, cands)
		}
		endStep(gErr)
		if gErr == nil {
			ordered = ordered[:0]
			for _, c := range cands {
				ordered = append(ordered, c)
			}
			sort.Slice(ordered, func(i, j int) bool {
				if ordered[i].finalScore != ordered[j].finalScore {
					return ordered[i].finalScore > ordered[j].finalScore
				}
				return candidateOrder(ordered[i], ordered[j])
			})
		}
		execInfo.TimingGraphMs = int(time.Since(tGraph).Milliseconds())
	}

	var loadTime, rankTime time.Duration

	// --- Two-Phase PK Hydration (fetch TOASTed text & fields ONLY for top winners, not all 120-240 candidates!) ---
	if len(ordered) > 0 {
		hydrateN := limit
		if req.GroupBy != nil || target == "records" || req.MMRDiversity > 0 || req.MaxPerSource > 0 {
			hydrateN = max(hydrateN, limit*3)
		}
		if len(lexOps.Phrases) > 0 || len(lexOps.Near) > 0 {
			hydrateN = max(hydrateN, min(len(ordered), 80))
		}
		if activeJudge != nil && (len(queries) > 0 || queryImageDataURI != "") && view != "ids_only" {
			jc := prof.JudgeMaxCand
			if req.Judge != nil && req.Judge.MaxCandidates > 0 {
				jc = min(req.Judge.MaxCandidates, prof.JudgeMaxCand)
			}
			hydrateN = max(hydrateN, jc)
		}
		if e.LTR != nil {
			hydrateN = max(hydrateN, min(len(ordered), 30))
		}
		if hydrateN > len(ordered) {
			hydrateN = len(ordered)
		}
		needText := view != "ids_only" || len(lexOps.Phrases) > 0 || len(lexOps.Near) > 0 || len(lexOps.Terms) > 0
		tLoad := time.Now()
		stepCtx, endStep := startStep(ctx, "search.load", attribute.Int("delphi.candidates", hydrateN))
		err := e.hydrateCandidates(stepCtx, col, ordered[:hydrateN], needText)
		endStep(err)
		if err != nil {
			return nil, fmt.Errorf("hydrate candidates: %w", err)
		}
		loadTime += time.Since(tLoad)

		// Pillar 2: Exact "phrase" / NEAR/n verification & field-weighted title boost
		if len(lexOps.Phrases) > 0 || len(lexOps.Near) > 0 {
			filtered := make([]*candItem, 0, len(ordered))
			for _, c := range ordered {
				if !c.hydrated {
					continue
				}
				tStr := ""
				if c.title != nil {
					tStr = *c.title
				}
				if MatchesLexicalOps(tStr, c.text, lexOps) {
					filtered = append(filtered, c)
				}
			}
			ordered = filtered
		}
		if len(lexOps.Terms) > 0 && len(ordered) > 0 {
			for _, c := range ordered {
				if !c.hydrated {
					continue
				}
				tStr := ""
				if c.title != nil {
					tStr = *c.title
				}
				tc, bc, ep, boost := TitleAndLexicalBoost(tStr, c.text, lexOps)
				c.titleCoverage = tc
				c.bodyCoverage = bc
				c.exactPhrase = ep
				if boost > 0 {
					c.rrfScore += boost
					c.finalScore = c.rrfScore + c.graphBoost
				}
			}
			sort.Slice(ordered, func(i, j int) bool {
				if ordered[i].finalScore != ordered[j].finalScore {
					return ordered[i].finalScore > ordered[j].finalScore
				}
				return candidateOrder(ordered[i], ordered[j])
			})
		}
	}

	// --- Pluggable Judge Stage (DB connections already released back to pool!) ---
	if activeJudge != nil && len(ordered) > 0 && (len(queries) > 0 || queryImageDataURI != "") && view != "ids_only" {
		tJudge := time.Now()
		stepCtx, endStep := startStep(ctx, "search.judge", attribute.String("delphi.judge", activeJudge.Name()))
		jQuery := "visual similarity"
		if len(queries) > 0 {
			jQuery = queries[0]
		}
		jReq := judge.ScoreRequest{
			Query:             jQuery,
			QueryImageDataURI: queryImageDataURI,
			Criteria:          prof.JudgeCriteria,
			Mode:              "relevance",
			MaxCandidates:     prof.JudgeMaxCand,
			MaxTokens:         prof.JudgeMaxTokens,
			MaxImages:         8,
			DeadlineMs:        prof.JudgeDeadlineMs,
			CacheScope:        req.ScopeHash,
		}
		if req.Judge != nil {
			if req.Judge.Mode != "" {
				jReq.Mode = req.Judge.Mode
			}
			if req.Judge.Criteria != nil && *req.Judge.Criteria != "" {
				jReq.Criteria = *req.Judge.Criteria
			}
			if req.Judge.MaxCandidates > 0 {
				jReq.MaxCandidates = min(req.Judge.MaxCandidates, prof.JudgeMaxCand)
			}
			if req.Judge.MaxTokens > 0 {
				jReq.MaxTokens = min(req.Judge.MaxTokens, prof.JudgeMaxTokens)
			}
			if req.Judge.DeadlineMs > 0 {
				jReq.DeadlineMs = min(req.Judge.DeadlineMs, prof.JudgeDeadlineMs)
			}
		}
		judgeSlice := ordered
		if len(judgeSlice) > jReq.MaxCandidates {
			judgeSlice = judgeSlice[:jReq.MaxCandidates]
		}
		imagesAttached := 0
		for _, c := range judgeSlice {
			txt := c.text
			if c.title != nil && *c.title != "" {
				txt = *c.title + "\n" + txt
			}
			cand := judge.Candidate{
				Key:        c.key,
				Text:       txt,
				TokenCount: c.tokenCount,
			}
			// Pillar 1: Attach resized thumbnail for visual hits (bounded by MaxImages).
			// Defense-in-depth: never fetch or forward media thumbnails to an external judge unless egress is permitted.
			if e.MediaFetcher != nil && imagesAttached < jReq.MaxImages &&
				judge.SupportsImages(activeJudge) &&
				(!activeJudge.RequiresEgress() || col.EgressAllowed) &&
				(c.modality == "image" || c.modality == "pdf_page") &&
				c.mediaURI != nil && *c.mediaURI != "" &&
				e.MediaFetcher.IsAllowed(*c.mediaURI) {
				if fetched, ferr := e.MediaFetcher.Fetch(stepCtx, *c.mediaURI, "", ""); ferr == nil {
					if norm, nmime, _, _, nerr := media.NormalizeImage(fetched.Data, fetched.MimeType, 768); nerr == nil {
						cand.ImageDataURI = media.ToDataURI(nmime, norm)
						imagesAttached++
					}
				}
			}
			jReq.Candidates = append(jReq.Candidates, cand)
		}
		jResp, err := activeJudge.Score(stepCtx, jReq)
		endStep(err, attribute.Int("delphi.candidates", len(jReq.Candidates)))
		judgeStatus := "ok"
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				judgeStatus = "timeout"
			} else {
				judgeStatus = "error"
			}
		}
		judgeTime := time.Since(tJudge)
		execInfo.TimingJudgeMs = int(judgeTime.Milliseconds())
		e.Metrics.ObserveJudge(activeJudge.Name(), judgeStatus, judgeTime)
		if err != nil {
			if prof.JudgeOnFailure == "error" {
				return nil, fmt.Errorf("judge failed (on_failure=error): %w", err)
			}
			execInfo.Degraded = true
			reason := "judge_failed"
			if errors.Is(err, context.DeadlineExceeded) {
				reason = "judge_timeout"
			}
			execInfo.DegradedReason = &reason
			execInfo.Outcome = "degraded"
		} else {
			execInfo.CalibrationState = jResp.CalibrationState
			execInfo.CalibrationRev = jResp.CalibrationRev
			execInfo.JudgedCount = jResp.JudgedCount
			for _, c := range ordered {
				if sc, ok := jResp.Scores[c.key]; ok {
					raw := sc.RawScore
					dt := sc.DecisionType
					c.judgeRaw = &raw
					c.judgeProb = sc.Prob
					c.decisionType = &dt
					c.finalScore = raw
				}
			}
			sort.Slice(ordered, func(i, j int) bool {
				if ordered[i].finalScore != ordered[j].finalScore {
					return ordered[i].finalScore > ordered[j].finalScore
				}
				return candidateOrder(ordered[i], ordered[j])
			})
			// Calibrated cutoff & abstention ONLY when calibrated and full budgeted set was judged!
			if jResp.CalibrationState == "calibrated" && jResp.JudgedCount == jResp.BudgetedCount && req.Judge != nil {
				if req.Judge.MinProbability != nil {
					filtered := ordered[:0]
					for _, c := range ordered {
						if c.judgeProb != nil && *c.judgeProb >= *req.Judge.MinProbability {
							filtered = append(filtered, c)
						}
					}
					ordered = filtered
				}
				if req.Judge.AbstainBelow != nil {
					maxP := 0.0
					for _, c := range ordered {
						if c.judgeProb != nil && *c.judgeProb > maxP {
							maxP = *c.judgeProb
						}
					}
					if maxP < *req.Judge.AbstainBelow {
						execInfo.Outcome = "abstain"
					}
				}
			}
		}
	} else if activeJudge == nil && !skippedJudge && len(ordered) > 0 && execInfo.Outcome != "degraded" {
		execInfo.Outcome = "unjudged"
	}

	// --- Pillar 5: Pure-Go Regularized LTR Scoring & Feature Logging (<0.1ms inference) ---
	if e.LTR != nil && len(ordered) > 0 && view != "ids_only" {
		tLTR := time.Now()
		wantLTR := req.UseLTR == nil || *req.UseLTR
		var activeLTR *ltr.Model
		if wantLTR {
			if m, merr := e.LTR.GetActiveModel(ctx, col.ID, profileName); merr == nil && m != nil {
				activeLTR = m
			}
		}
		topN := min(len(ordered), 40)
		var clickPriors map[string]float64
		if activeLTR != nil {
			extIDs := make([]string, 0, topN)
			for _, c := range ordered[:topN] {
				extIDs = append(extIDs, c.externalID)
			}
			clickPriors = e.LTR.LoadClickPriorsForCaller(ctx, col.ID, req.CallerIssuer, req.CallerSubject, extIDs)
		}
		now := time.Now().UTC()
		logEntries := make([]ltr.LoggedCandidate, 0, min(len(ordered), 20))
		for i, c := range ordered[:topN] {
			jRaw, jProb := 0.0, 0.0
			if c.judgeRaw != nil {
				jRaw = *c.judgeRaw
			}
			if c.judgeProb != nil {
				jProb = *c.judgeProb
			}
			prior := 0.0
			if clickPriors != nil {
				prior = clickPriors[c.externalID]
			}
			feats := ltr.ExtractFeatures(ltr.FeatureInput{
				LexicalBM25:    c.lexBM25,
				LexicalRank:    c.lexRank,
				TitleCoverage:  c.titleCoverage,
				BodyCoverage:   c.bodyCoverage,
				ExactPhrase:    c.exactPhrase,
				FP16Cosine:     c.fp16Cosine,
				RRFScore:       c.rrfScore,
				GraphBoost:     c.graphBoost,
				JudgeRaw:       jRaw,
				JudgeProb:      jProb,
				OccurredAt:     c.occurredAt,
				Now:            now,
				Modality:       c.modality,
				HasDerivedText: c.derivedText != nil && *c.derivedText != "",
				TokenCount:     c.tokenCount,
				ClickPrior:     prior,
			})
			if i < 20 {
				logEntries = append(logEntries, ltr.LoggedCandidate{
					RecordExternalID: c.externalID,
					Position:         i + 1,
					Features:         feats,
				})
			}
			if activeLTR != nil {
				sc := activeLTR.Score(feats)
				c.ltrScore = &sc
				c.finalScore = sc
			}
		}
		if activeLTR != nil {
			v := activeLTR.Version
			execInfo.LTRModelVersion = &v
			sort.Slice(ordered, func(i, j int) bool {
				if ordered[i].finalScore != ordered[j].finalScore {
					return ordered[i].finalScore > ordered[j].finalScore
				}
				return candidateOrder(ordered[i], ordered[j])
			})
		}
		if len(logEntries) > 0 {
			qText := ""
			if len(queries) > 0 {
				qText = queries[0]
			}
			e.LTR.LogSearchFeatures(ctx, searchID, col.ID, profileName, qText, logEntries)
		}
		rankTime += time.Since(tLTR)
	}

	// --- Optional group_by Collapse (e.g. conversation_id max_per_group: 1) ---
	if req.GroupBy != nil && req.GroupBy.Field != "" {
		maxPer := req.GroupBy.MaxPerGroup
		if maxPer <= 0 {
			maxPer = 1
		}
		counts := map[string]int{}
		grouped := make([]*candItem, 0, len(ordered))
		for _, c := range ordered {
			gk := c.fields[req.GroupBy.Field]
			if gk == "" {
				gk = c.groupVal
			}
			if gk == "" {
				gk = c.externalID
			}
			if counts[gk] < maxPer {
				counts[gk]++
				grouped = append(grouped, c)
			}
		}
		ordered = grouped
	}

	// Record-level deduplication when target=records or multiple chunks from same record matched
	if target == "records" {
		seenRec := map[int64]bool{}
		dedup := make([]*candItem, 0, len(ordered))
		for _, c := range ordered {
			if !seenRec[c.recordID] {
				seenRec[c.recordID] = true
				dedup = append(dedup, c)
			}
		}
		ordered = dedup
	}

	// --- Pillar 4: MMR Diversity & max_per_source Cap ---
	if (req.MMRDiversity > 0 || req.MaxPerSource > 0) && len(ordered) > 1 {
		tMMR := time.Now()
		stepCtx, endStep := startStep(ctx, "search.diversify")
		ordered = e.applyMMRDiversity(stepCtx, col, ordered, limit, req.MMRDiversity, req.MaxPerSource)
		endStep(nil)
		rankTime += time.Since(tMMR)
	}

	totalEst := len(ordered)
	if len(ordered) > limit {
		ordered = ordered[:limit]
	}
	if len(ordered) > 0 {
		tLoad := time.Now()
		stepCtx, endStep := startStep(ctx, "search.load", attribute.Int("delphi.candidates", len(ordered)))
		err := e.hydrateCandidates(stepCtx, col, ordered, view != "ids_only")
		if err == nil && req.ExpandNeighbors > 0 && view != "ids_only" && col.HasPassages() {
			_ = e.expandHitNeighbors(stepCtx, col, ordered, req.ExpandNeighbors)
		}
		endStep(err)
		if err != nil {
			return nil, fmt.Errorf("hydrate final hits: %w", err)
		}
		loadTime += time.Since(tLoad)
	}
	if len(ordered) == 0 && !execInfo.Degraded {
		execInfo.Outcome = "no_hits"
	}

	// --- Format Hits according to `view` (compact | full | ids_only) ---
	hits := make([]Hit, 0, len(ordered))
	highlightQ := ""
	if len(queries) > 0 {
		highlightQ = queries[0]
	}
	for _, c := range ordered {
		colName := c.collectionName
		if colName == "" {
			colName = col.Name
		}
		mod := c.modality
		if mod == "" {
			mod = "text"
		}
		h := Hit{
			Collection:       colName,
			RecordExternalID: c.externalID,
			Version:          c.version,
			Score:            c.finalScore,
			VectorScore:      c.recordScore,
			JudgeProb:        c.judgeProb,
			Modality:         mod,
			Citation:         buildVersionedCitation(colName, c.externalID, c.version, c.chunkID),
			FieldMatches:     fuzzyMatches[c.recordID],
		}
		if view != "ids_only" {
			h.ChunkID = c.chunkID
			h.Title = c.title
			h.Fields = c.fields
			h.Provenance = c.provenance
			h.MediaURI = c.mediaURI
			h.MediaMime = c.mediaMime
			h.Locator = c.locator
			h.ExpandedChunks = c.expandedChunks
			snip := makeSnippet(c.text, highlightQ, 240)
			h.Snippet = &snip
		}
		if view == "full" {
			txt := c.text
			h.Text = &txt
		}
		if req.Explain {
			ex := &HitExplain{
				JudgeRaw:     c.judgeRaw,
				JudgeProb:    c.judgeProb,
				DecisionType: c.decisionType,
				LTRScore:     c.ltrScore,
			}
			if c.titleCoverage > 0 {
				tc := c.titleCoverage
				ex.TitleCoverage = &tc
			}
			if c.hasLex {
				r := c.lexRank
				b := c.lexBM25
				ex.LexicalRank = &r
				ex.LexicalBM25 = &b
			}
			if c.hasVec {
				r := c.vecRank
				ex.VectorRank = &r
				if c.recordScore == nil {
					cos := c.fp16Cosine
					ex.FP16Cosine = &cos
				}
			}
			rrf := c.rrfScore
			ex.RRFScore = &rrf
			if c.graphBoost > 0 {
				gb := c.graphBoost
				ex.GraphBoost = &gb
			}
			h.Explain = ex
		}
		hits = append(hits, h)
	}

	var stance *StanceSummary
	if req.Stance {
		stance = computeStanceSummary(ordered)
	}

	// --- Explicit-Domain & Query/Fuzzy-Scoped Facets (with max 2 disjunctive refinements) ---
	var facets map[string]FacetResult
	if len(req.Facets) > 0 {
		tFacets := time.Now()
		var matchedRecIDs []int64
		needQueryScope := false
		for _, fs := range req.Facets {
			if strings.EqualFold(fs.Scope, "query") {
				needQueryScope = true
				break
			}
		}
		if needQueryScope && (len(queries) > 0 || hasQueryMedia || req.SimilarTo != nil || req.VectorQuery != nil) {
			seenRec := make(map[int64]bool, len(ordered))
			matchedRecIDs = make([]int64, 0, len(ordered))
			for _, c := range ordered {
				if !seenRec[c.recordID] {
					seenRec[c.recordID] = true
					matchedRecIDs = append(matchedRecIDs, c.recordID)
				}
			}
		}
		queryTruncated := len(lexCands) >= candLimit || len(vecCands) >= candLimit
		stepCtx, endStep := startStep(ctx, "search.facets")
		facets, err = e.computeFacets(stepCtx, col, req.Facets, req.MandatoryFilter, rootFilter, req.Refinements, req.AsOf, mode, allowedRecIDs, matchedRecIDs, queryTruncated)
		endStep(err)
		if err != nil {
			return nil, fmt.Errorf("facets: %w", err)
		}
		execInfo.TimingFacetsMs = int(time.Since(tFacets).Milliseconds())
	}

	execInfo.Freshness, _ = freshness()
	execInfo.TimingLoadMs = int(loadTime.Milliseconds())
	execInfo.TimingRankMs = int(rankTime.Milliseconds())
	execInfo.TimingTotalMs = int(time.Since(tTotal).Milliseconds())

	return &Response{
		Hits:          hits,
		Facets:        facets,
		Stance:        stance,
		TotalEstimate: &totalEst,
		Execution:     execInfo,
	}, nil
}

// candidateOrder orders candidates with equal scores: by fused rank, then by ID, so that the same search always
// returns the same order.
func candidateOrder(a, b *candItem) bool {
	return cmp.Or(cmp.Compare(b.rrfScore, a.rrfScore), cmp.Compare(a.recordID, b.recordID), cmp.Compare(a.passageID, b.passageID)) < 0
}

// startFreshness reads freshness while the search runs, so it adds no time. The returned function waits for the answer.
// embedQueries returns one vector for a media query, or else one per text query, and how many came from a cache.
func (e *Engine) embedQueries(ctx context.Context, model, queryInstruct, scopeHash string, queries []string, mm *worker.EmbedInput) (vecs [][]float32, cached int, err error) {
	if mm != nil {
		in := *mm
		if len(queries) > 0 && in.Text == "" {
			in.Text = queries[0]
		}
		v, err := e.Scheduler.EmbedInteractiveMultimodal(ctx, model, queryInstruct, in)
		if err != nil {
			return nil, 0, err
		}
		return [][]float32{v}, 0, nil
	}
	vecs = make([][]float32, 0, len(queries))
	for _, q := range queries {
		embKey := ScopedCacheKey(scopeHash, model, queryInstruct, q)
		if v, ok := e.embedCache.Get(embKey); ok {
			e.Metrics.IncSearchCache("embed", true)
			vecs = append(vecs, v)
			cached++
			continue
		}
		if e.EmbedL2 != nil {
			if raw, ok := e.EmbedL2.Get(ctx, HashCacheKey(embKey)); ok {
				if v, ok := decodeFloat32Slice(raw); ok {
					e.Metrics.IncSearchCacheTier("embed", "l2_hit")
					e.embedCache.Set(embKey, v)
					vecs = append(vecs, v)
					cached++
					continue
				}
			}
		}
		e.Metrics.IncSearchCache("embed", false)
		v, err := e.Scheduler.EmbedInteractive(ctx, model, queryInstruct, q)
		if err != nil {
			return vecs, cached, err
		}
		e.embedCache.Set(embKey, v)
		if e.EmbedL2 != nil {
			e.EmbedL2.Set(HashCacheKey(embKey), encodeFloat32Slice(v))
		}
		vecs = append(vecs, v)
	}
	return vecs, cached, nil
}

func (e *Engine) startFreshness(ctx context.Context, col *db.Collection) func() (db.Freshness, error) {
	var f db.Freshness
	var err error
	done := make(chan struct{})
	go func() {
		defer close(done)
		f, err = e.Store.GetFreshness(ctx, col)
	}()
	return func() (db.Freshness, error) {
		<-done
		return f, err
	}
}

func (e *Engine) runLexicalLeg(
	ctx context.Context,
	col *db.Collection,
	target, query string,
	modalities []string,
	allowedRecIDs []int64,
	candLimit int,
	mandatoryFilter *filter.Node,
	rootFilter *filter.Node,
	refinements map[string][]string,
	asOf *time.Time,
	cands map[string]*candItem,
) ([]string, error) {
	// Pool connections pin plan_cache_mode = force_custom_plan via RuntimeParams,
	// so BM25 pg_textsearch queries avoid generic-plan fallback in 1 round-trip (no BEGIN/SET LOCAL/ROLLBACK).
	compiled, err := filter.CompileScoped(col, mandatoryFilter, rootFilter, refinements, "", asOf, "r", "r", 2)
	if err != nil {
		return nil, err
	}
	args := append([]any{query}, compiled.Args...)
	modWhere := ""
	if len(modalities) > 0 {
		p := fmt.Sprintf("$%d", len(args)+1)
		args = append(args, modalities)
		if target == "records" {
			modWhere += fmt.Sprintf(" AND r.media_modalities && %s::text[]", p)
		} else {
			modWhere += fmt.Sprintf(" AND p.modality = ANY(%s::text[])", p)
		}
	}
	if len(allowedRecIDs) > 0 {
		p := fmt.Sprintf("$%d", len(args)+1)
		args = append(args, allowedRecIDs)
		modWhere += fmt.Sprintf(" AND r.id = ANY(%s::bigint[])", p)
	}

	// Evaluate what the filter implies inside the BM25 index. The full predicate above still applies.
	text, idx := col.PassageText("p")
	recordJoin := fmt.Sprintf("JOIN %s r ON r.id = p.record_id", col.RecordsTable())
	var conditions []string
	if target != "records" && col.FilterIndexReady {
		if pd := filter.PushdownFor(col, refinements, mandatoryFilter, rootFilter); pd.TSQuery != "" {
			lexemes, err := e.queryLexemes(ctx, col.TextConfig, query)
			if err != nil {
				return nil, fmt.Errorf("query lexemes: %w", err)
			}
			if len(lexemes) == 0 {
				return nil, nil // only stop words: nothing can score
			}
			conditions = indexConditions(pd, lexemes)
			modWhere += fmt.Sprintf(" AND %s @@ $%d::tsquery", text, len(args)+1)
			// OFFSET 0 keeps the filter out of the subquery, so records can only be reached by primary key.
			// Otherwise a filter the planner believes is rare makes it scan the whole table to apply it.
			recordJoin = fmt.Sprintf("CROSS JOIN LATERAL (SELECT * FROM %s WHERE collection_id = %d AND id = p.record_id OFFSET 0) r", col.RecordsTable(), col.ID)
		}
	}

	// CRITICAL pg_textsearch optimization: SELECT the exact same `<@>` expression as ORDER BY
	// (NO unary minus in SQL!) and omit TOASTed body/chunk_text/fields so Postgres reuses the
	// BM25 index score directly instead of detoasting & re-tokenizing every document (100x+ faster!).
	var q string
	if target == "records" {
		q = fmt.Sprintf(`
			SELECT r.id, 0::bigint, r.external_id, r.version, COALESCE(r.group_key,''), r.occurred_at,
			       r.body <@> to_bm25query($1, '%s') AS neg_bm25
			FROM %s r
			WHERE NOT r.deleted AND r.body IS NOT NULL AND (%s)%s
			ORDER BY r.body <@> to_bm25query($1, '%s')
			LIMIT %d`, col.RecordsBM25Idx(), col.RecordsTable(), compiled.SQL, modWhere, col.RecordsBM25Idx(), candLimit)
	} else {
		q = fmt.Sprintf(`
			SELECT r.id, p.id, r.external_id, r.version, COALESCE(r.group_key,''), r.occurred_at,
			       %s <@> to_bm25query($1, '%s') AS neg_bm25
			FROM %s p
			%s
			WHERE NOT r.deleted AND (%s)%s
			ORDER BY %s <@> to_bm25query($1, '%s')
			LIMIT %d`, text, idx, col.PassagesTable(), recordJoin, compiled.SQL, modWhere, text, idx, candLimit)
	}

	var found []lexicalRow
	if len(conditions) > 0 {
		found, err = e.rankWithinIndex(ctx, col.TextConfig, q, args, conditions, candLimit)
	} else {
		var rows pgx.Rows
		if rows, err = e.Store.Pool.Query(ctx, q, args...); err == nil {
			found, err = pgx.CollectRows(rows, scanLexicalRow)
		}
	}
	if err != nil {
		return nil, err
	}

	var ids []string
	rank := 0
	for _, r := range found {
		bm25 := -r.negBM25
		if bm25 <= 0 {
			continue
		}
		rank++
		key := fmt.Sprintf("p:%d", r.passageID)
		if r.passageID == 0 {
			key = fmt.Sprintf("r:%d", r.recordID)
		}
		c, ok := cands[key]
		if !ok {
			c = &candItem{
				key: key, recordID: r.recordID, passageID: r.passageID, externalID: r.externalID,
				version: r.version, groupVal: r.groupVal, occurredAt: r.occurredAt,
			}
			cands[key] = c
		}
		if !c.hasLex || bm25 > c.lexBM25 {
			c.hasLex = true
			c.lexRank = rank
			c.lexBM25 = bm25
		}
		ids = append(ids, key)
	}
	return ids, nil
}

func (e *Engine) runVectorLeg(
	ctx context.Context,
	col *db.Collection,
	prof db.QueryProfile,
	queryVec []float32,
	modalities []string,
	allowedRecIDs []int64,
	candLimit int,
	sim *SimilarToSpec,
	mandatoryFilter *filter.Node,
	rootFilter *filter.Node,
	refinements map[string][]string,
	asOf *time.Time,
	cands map[string]*candItem,
) ([]string, string, error) {
	const path = "split_bits_exact"
	depth := prof.BinaryDepth
	if depth <= 0 {
		depth = 160
	}
	f := nearest.Filter{
		Mandatory: mandatoryFilter, Where: rootFilter, Refinements: refinements, AsOf: asOf,
		Modalities: modalities, RecordIDs: allowedRecIDs,
	}
	if sim != nil && sim.ExcludeSelf {
		f.ExcludeExternalID = sim.RecordExternalID
	}
	found, err := nearest.Find(ctx, e.Store, col, queryVec, ingest.BinaryQuantize(queryVec), depth, f)
	if err != nil {
		return nil, path, err
	}
	ids := make([]string, 0, min(candLimit, len(found)))
	for i, p := range found[:min(candLimit, len(found))] {
		key := fmt.Sprintf("p:%d", p.ID)
		c, ok := cands[key]
		if !ok {
			c = &candItem{
				key: key, recordID: p.RecordID, passageID: p.ID, externalID: p.ExternalID,
				version: p.Version, groupVal: p.GroupKey, occurredAt: p.OccurredAt,
			}
			cands[key] = c
		}
		if !c.hasVec || p.Cosine > c.fp16Cosine {
			c.hasVec = true
			c.vecRank = i + 1
			c.fp16Cosine = p.Cosine
		}
		ids = append(ids, key)
	}
	return ids, path, nil
}

// hydrateCandidates batch-fetches title, fields, provenance, and (when needText) body/chunk_text
// strictly for the top post-RRF candidates via PK ANY($1) lookups.
func (e *Engine) hydrateCandidates(ctx context.Context, col *db.Collection, items []*candItem, needText bool) error {
	recIDSet := map[int64]bool{}
	pasIDSet := map[int64]bool{}
	needRecBody := false
	for _, c := range items {
		if c.hydrated {
			continue
		}
		recIDSet[c.recordID] = true
		if c.passageID > 0 {
			pasIDSet[c.passageID] = true
		} else if needText {
			needRecBody = true
		}
	}
	if len(recIDSet) == 0 {
		return nil
	}

	recIDs := slices.Collect(maps.Keys(recIDSet))
	pasIDs := slices.Collect(maps.Keys(pasIDSet))
	type recMeta struct {
		title  *string
		body   string
		fields map[string]string
	}
	type pasMeta struct {
		setID       int64
		chunkIndex  int
		chunkID     *string
		text        string
		tokenCount  int
		provenance  map[string]string
		modality    string
		mediaURI    *string
		mediaMime   *string
		derivedText *string
		locator     map[string]string
	}
	recMap := make(map[int64]recMeta, len(recIDs))
	pasMap := make(map[int64]pasMeta, len(pasIDs))

	loadRecords := func(ctx context.Context) error {
		bodyCol := "''"
		if needRecBody {
			bodyCol = "COALESCE(body,'')"
		}
		return e.Store.QueryByID(ctx, fmt.Sprintf(`
			SELECT id, title, %s, fields
			FROM %s
			WHERE id = ANY($1)`, bodyCol, col.RecordsTable()), []any{recIDs}, func(rows pgx.Rows) error {
			var id int64
			var rm recMeta
			var fieldsRaw []byte
			if err := rows.Scan(&id, &rm.title, &rm.body, &fieldsRaw); err != nil {
				return err
			}
			rm.fields = map[string]string{}
			_ = json.Unmarshal(fieldsRaw, &rm.fields)
			recMap[id] = rm
			return nil
		})
	}
	loadPassages := func(ctx context.Context) error {
		textCol := "''"
		if needText {
			textCol = "chunk_text"
		}
		return e.Store.QueryByID(ctx, fmt.Sprintf(`
			SELECT id, set_id, chunk_index, chunk_id, %s, token_count, provenance,
			       COALESCE(modality, 'text'), media_uri, media_mime, derived_text, locator
			FROM %s
			WHERE id = ANY($1)`, textCol, col.PassagesTable()), []any{pasIDs}, func(rows pgx.Rows) error {
			var id int64
			var pm pasMeta
			var provRaw, locRaw []byte
			if err := rows.Scan(&id, &pm.setID, &pm.chunkIndex, &pm.chunkID, &pm.text, &pm.tokenCount, &provRaw, &pm.modality, &pm.mediaURI, &pm.mediaMime, &pm.derivedText, &locRaw); err != nil {
				return err
			}
			pm.provenance, pm.locator = map[string]string{}, map[string]string{}
			_ = json.Unmarshal(provRaw, &pm.provenance)
			if len(locRaw) > 0 {
				_ = json.Unmarshal(locRaw, &pm.locator)
			}
			pasMap[id] = pm
			return nil
		})
	}
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error { return loadRecords(gctx) })
	if col.HasPassages() && len(pasIDs) > 0 {
		g.Go(func() error { return loadPassages(gctx) })
	}
	if err := g.Wait(); err != nil {
		return err
	}

	for _, c := range items {
		if c.hydrated {
			continue
		}
		if rm, ok := recMap[c.recordID]; ok {
			c.title = rm.title
			c.fields = rm.fields
			if c.passageID == 0 {
				c.text = rm.body
				if c.modality == "" {
					c.modality = "text"
				}
				if c.provenance == nil {
					c.provenance = map[string]string{}
				}
			}
		}
		if c.passageID > 0 {
			if pm, ok := pasMap[c.passageID]; ok {
				c.setID = pm.setID
				c.chunkIndex = pm.chunkIndex
				c.chunkID = pm.chunkID
				c.text = pm.text
				c.tokenCount = pm.tokenCount
				c.provenance = pm.provenance
				c.modality = pm.modality
				c.mediaURI = pm.mediaURI
				c.mediaMime = pm.mediaMime
				c.derivedText = pm.derivedText
				c.locator = pm.locator
			}
		}
		c.hydrated = true
	}
	return nil
}

// prepareQueryMedia validates, fetches (via SSRF-safe MediaFetcher), and normalizes query_media attachments
// for multimodal embedding & VL reranking.
func (e *Engine) prepareQueryMedia(ctx context.Context, items []QueryMediaInput) (*worker.EmbedInput, string, error) {
	if len(items) == 0 {
		return nil, "", nil
	}
	in := &worker.EmbedInput{}
	var firstImageURI string
	for _, m := range items {
		var data []byte
		mimeType := strings.TrimSpace(m.MimeType)
		if m.DataBase64 != "" {
			raw := m.DataBase64
			if strings.HasPrefix(raw, "data:") {
				if idx := strings.Index(raw, ","); idx > 0 {
					meta := raw[5:idx]
					if semi := strings.Index(meta, ";"); semi > 0 && mimeType == "" {
						mimeType = meta[:semi]
					}
					raw = raw[idx+1:]
				}
			}
			decoded, err := base64.StdEncoding.DecodeString(raw)
			if err != nil {
				return nil, "", fmt.Errorf("query_media invalid data_base64: %w", err)
			}
			data = decoded
		} else if m.URI != "" {
			if e.MediaFetcher == nil {
				return nil, "", fmt.Errorf("media fetcher not configured for query_media URI")
			}
			fetched, err := e.MediaFetcher.Fetch(ctx, m.URI, mimeType, "")
			if err != nil {
				return nil, "", err
			}
			data = fetched.Data
			if mimeType == "" {
				mimeType = fetched.MimeType
			}
		} else {
			continue
		}
		mod := media.InferModality(mimeType, "")
		switch mod {
		case "image", "pdf_page":
			norm, nmime, _, _, err := media.NormalizeImage(data, mimeType, 1024)
			if err != nil {
				return nil, "", fmt.Errorf("query_media normalize image: %w", err)
			}
			uri := media.ToDataURI(nmime, norm)
			if in.ImageDataURI == "" {
				in.ImageDataURI = uri
			}
			if firstImageURI == "" {
				firstImageURI = uri
			}
		case "audio_segment":
			if mimeType == "" {
				mimeType = "audio/wav"
			}
			if in.AudioDataURI == "" {
				in.AudioDataURI = media.ToDataURI(mimeType, data)
			}
		case "video_segment":
			if mimeType == "" {
				mimeType = "video/mp4"
			}
			if in.VideoDataURI == "" {
				in.VideoDataURI = media.ToDataURI(mimeType, data)
			}
		}
	}
	return in, firstImageURI, nil
}

func (e *Engine) loadSimilarVector(ctx context.Context, col *db.Collection, externalID string, mandatoryFilter *filter.Node) ([]float32, error) {
	if !col.HasManagedVectors() || col.ActiveGeneration == 0 {
		return nil, fmt.Errorf("%w: similar_to requires storage_class=full (collection %s is %s)", ErrBadRequest, col.Name, col.EffectiveStorageClass())
	}
	compiled, err := filter.CompilePredicateOnly(col, mandatoryFilter, "r", "r", 3)
	if err != nil {
		return nil, err
	}
	args := append([]any{externalID, col.ActiveGeneration}, compiled.Args...)
	var hv pgvector.HalfVector
	err = e.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT v.embedding
		FROM %s r
		JOIN %s p ON p.set_id = r.current_set_id
		JOIN %s v ON v.generation_id = $2 AND v.passage_id = p.id
		WHERE r.external_id = $1 AND NOT r.deleted AND (%s)
		ORDER BY p.chunk_index ASC
		LIMIT 1`, col.RecordsTable(), col.PassagesTable(), col.VectorsTable(), compiled.SQL),
		args...,
	).Scan(&hv)
	if err != nil {
		return nil, fmt.Errorf("%w: no embedding found for similar_to record %q", ErrBadRequest, externalID)
	}
	return hv.Slice(), nil
}

// applyGraphPPR runs lightweight 1-2 hop Personalized PageRank over record_links in Go (<2ms)
// to boost and surface multi-hop connected records (HippoRAG 2 style, zero Neo4j!).
func (e *Engine) applyGraphPPR(ctx context.Context, col *db.Collection, g *GraphSpec, mandatoryFilter, userFilter *filter.Node, refinements map[string][]string, asOf *time.Time, seeds []*candItem, cands map[string]*candItem) error {
	seedLimit := min(20, len(seeds))
	alpha := g.PPRAlpha
	if alpha <= 0 || alpha >= 1 {
		alpha = 0.15
	}
	boostWeight := g.Boost
	if boostWeight <= 0 {
		boostWeight = 0.25
	}
	hops := min(2, g.Hops)

	// Map external_id -> seed score
	scores := map[string]float64{}
	frontier := make([]string, 0, seedLimit)
	for i := range seedLimit {
		ext := seeds[i].externalID
		if _, seen := scores[ext]; !seen {
			frontier = append(frontier, ext)
		}
		scores[ext] += seeds[i].rrfScore
	}

	type edge struct {
		dst    string
		weight float64
	}
	adj := map[string][]edge{}

	// Compile mandatory authz scope once so every hop enforces NOT deleted + MandatoryFilter
	// (prevents leaking edge existence or propagating PPR mass through unauthorized nodes).
	srcScopeSQL, srcScopeArgs, err := compileHopScope(col, mandatoryFilter, "sr", 3)
	if err != nil {
		return err
	}
	dstScopeSQL, _, err := compileHopScope(col, mandatoryFilter, "dr", 3)
	if err != nil {
		return err
	}

	for hop := 0; hop < hops && len(frontier) > 0; hop++ {
		args := append([]any{col.ID, frontier}, srcScopeArgs...)
		rows, err := e.Store.Pool.Query(ctx, fmt.Sprintf(`
			SELECT rl.src_external_id, rl.dst_external_id, rl.weight
			FROM record_links rl
			JOIN %s sr ON sr.external_id = rl.src_external_id AND NOT sr.deleted AND (%s)
			JOIN %s dr ON dr.external_id = rl.dst_external_id AND NOT dr.deleted AND (%s)
			WHERE rl.src_collection_id = $1 AND rl.dst_collection_id = $1 AND rl.src_external_id = ANY($2)
			UNION ALL
			SELECT rl.dst_external_id, rl.src_external_id, rl.weight * 0.7
			FROM record_links rl
			JOIN %s sr ON sr.external_id = rl.dst_external_id AND NOT sr.deleted AND (%s)
			JOIN %s dr ON dr.external_id = rl.src_external_id AND NOT dr.deleted AND (%s)
			WHERE rl.src_collection_id = $1 AND rl.dst_collection_id = $1 AND rl.dst_external_id = ANY($2)`,
			col.RecordsTable(), srcScopeSQL, col.RecordsTable(), dstScopeSQL,
			col.RecordsTable(), srcScopeSQL, col.RecordsTable(), dstScopeSQL,
		), args...)
		if err != nil {
			return err
		}
		nextSet := map[string]bool{}
		for rows.Next() {
			var src, dst string
			var w float64
			if err := rows.Scan(&src, &dst, &w); err == nil {
				adj[src] = append(adj[src], edge{dst: dst, weight: w})
				if _, known := scores[dst]; !known {
					nextSet[dst] = true
				}
			}
		}
		rows.Close()

		// 1-step PPR propagation
		nextScores := map[string]float64{}
		for u, sc := range scores {
			nextScores[u] += alpha * sc
			es := adj[u]
			if len(es) == 0 {
				continue
			}
			sumW := 0.0
			for _, ed := range es {
				sumW += ed.weight
			}
			for _, ed := range es {
				nextScores[ed.dst] += (1.0 - alpha) * sc * (ed.weight / sumW)
			}
		}
		scores = nextScores
		frontier = frontier[:0]
		for ext := range nextSet {
			frontier = append(frontier, ext)
		}
	}

	// Boost existing candidates + hydrate top newly-discovered neighbor records!
	existingExts := map[string]bool{}
	for _, c := range cands {
		existingExts[c.externalID] = true
		if ppr, ok := scores[c.externalID]; ok && ppr > 0 {
			c.graphBoost = boostWeight * ppr
			c.finalScore = c.rrfScore + c.graphBoost
		}
	}

	var newExts []string
	for ext, ppr := range scores {
		if !existingExts[ext] && ppr > 0 {
			newExts = append(newExts, ext)
		}
	}
	sort.Slice(newExts, func(i, j int) bool { return scores[newExts[i]] > scores[newExts[j]] })
	if len(newExts) > 10 {
		newExts = newExts[:10]
	}
	if len(newExts) > 0 {
		// Newly hydrated PPR neighbors must satisfy the caller's full query filter (mandatory scope,
		// user where, refinements, as_of, and valid_time_default='current'), not just mandatory scope.
		compiled, cerr := filter.CompileScoped(col, mandatoryFilter, userFilter, refinements, "", asOf, "r", "r", 2)
		if cerr != nil {
			return cerr
		}
		args := append([]any{newExts}, compiled.Args...)
		rows, err := e.Store.Pool.Query(ctx, fmt.Sprintf(`
			SELECT r.id, r.external_id, r.version, r.title, COALESCE(r.body,''), r.fields, COALESCE(r.group_key,''), r.occurred_at
			FROM %s r
			WHERE r.collection_id = %d AND NOT r.deleted AND r.external_id = ANY($1) AND (%s)`, col.RecordsTable(), col.ID, compiled.SQL), args...)
		if err == nil {
			defer rows.Close()
			for rows.Next() {
				var recID, ver int64
				var extID, body, grpVal string
				var title *string
				var fieldsRaw []byte
				var occ *time.Time
				if err := rows.Scan(&recID, &extID, &ver, &title, &body, &fieldsRaw, &grpVal, &occ); err == nil {
					flds := map[string]string{}
					_ = json.Unmarshal(fieldsRaw, &flds)
					gb := boostWeight * scores[extID]
					key := fmt.Sprintf("r:%d", recID)
					cands[key] = &candItem{
						key: key, recordID: recID, externalID: extID, version: ver,
						title: title, text: body, tokenCount: ingest.EstimateTokens(body),
						fields: flds, provenance: map[string]string{"source": "graph_ppr"},
						groupVal: grpVal, occurredAt: occ, hydrated: true, graphBoost: gb, finalScore: gb,
					}
				}
			}
		}
	}
	return nil
}

// searchSortedRecords handles deterministic sort + keyset cursor pagination (Mnemo inbox keyword mode).
func (e *Engine) searchSortedRecords(
	ctx context.Context,
	col *db.Collection,
	req Request,
	mandatoryFilter *filter.Node,
	rootFilter *filter.Node,
	queries []string,
	allowedRecIDs []int64,
	fuzzyMatches map[int64][]FieldMatch,
	limit int,
	view string,
	execInfo Execution,
	tTotal time.Time,
) (*Response, error) {
	tLex := time.Now()
	s := req.Sort[0]
	def, ok := col.FieldSchema[s.Field]
	if !ok || !def.Sortable || def.Slot == "" {
		return nil, fmt.Errorf("%w: field %q is not a declared sortable slot", ErrBadRequest, s.Field)
	}
	dir := "DESC"
	cmp := "<"
	if strings.EqualFold(s.Dir, "asc") {
		dir = "ASC"
		cmp = ">"
	}

	compiled, err := filter.CompileScoped(col, mandatoryFilter, rootFilter, req.Refinements, "", req.AsOf, "r", "r", 1)
	if err != nil {
		return nil, err
	}
	args := append([]any{}, compiled.Args...)
	whereParts := []string{"NOT r.deleted", "(" + compiled.SQL + ")"}

	if len(allowedRecIDs) > 0 {
		p := fmt.Sprintf("$%d", len(args)+1)
		args = append(args, allowedRecIDs)
		whereParts = append(whereParts, fmt.Sprintf("r.id = ANY(%s::bigint[])", p))
	}

	if len(queries) > 0 {
		p := fmt.Sprintf("$%d", len(args)+1)
		args = append(args, queries[0])
		whereParts = append(whereParts, fmt.Sprintf("to_tsvector('english', COALESCE(r.title,'') || ' ' || COALESCE(r.body,'')) @@ websearch_to_tsquery('english', %s)", p))
	}

	if req.Cursor != nil && *req.Cursor != "" {
		raw, err := base64.RawURLEncoding.DecodeString(*req.Cursor)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid cursor", ErrBadRequest)
		}
		var cur struct {
			Val string `json:"v"`
			ID  int64  `json:"id"`
		}
		if err := json.Unmarshal(raw, &cur); err != nil {
			return nil, fmt.Errorf("%w: malformed cursor", ErrBadRequest)
		}
		pVal := fmt.Sprintf("$%d", len(args)+1)
		pID := fmt.Sprintf("$%d", len(args)+2)
		if def.Type == "timestamptz" {
			t, err := time.Parse(time.RFC3339Nano, cur.Val)
			if err != nil {
				return nil, fmt.Errorf("%w: bad cursor time", ErrBadRequest)
			}
			args = append(args, t, cur.ID)
		} else {
			args = append(args, cur.Val, cur.ID)
		}
		whereParts = append(whereParts, fmt.Sprintf("(r.%s, r.id) %s (%s, %s)", def.Slot, cmp, pVal, pID))
	}

	pLim := fmt.Sprintf("$%d", len(args)+1)
	args = append(args, limit+1)

	sortExpr := fmt.Sprintf("r.%s::text", def.Slot)
	if def.Type == "timestamptz" {
		sortExpr = fmt.Sprintf(`to_char(r.%s AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"')`, def.Slot)
	}
	q := fmt.Sprintf(`
		SELECT r.id, r.external_id, r.version, r.title, COALESCE(r.body,''), r.fields, %s
		FROM %s r
		WHERE %s
		ORDER BY r.%s %s NULLS LAST, r.id %s
		LIMIT %s`,
		sortExpr, col.RecordsTable(), strings.Join(whereParts, " AND "), def.Slot, dir, dir, pLim)

	rows, err := e.Store.Pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var hits []Hit
	var lastID int64
	var lastSortVal string
	hasMore := false
	for rows.Next() {
		var id, ver int64
		var extID, body string
		var title, sortVal *string
		var fieldsRaw []byte
		if err := rows.Scan(&id, &extID, &ver, &title, &body, &fieldsRaw, &sortVal); err != nil {
			return nil, err
		}
		if len(hits) == limit {
			hasMore = true
			break
		}
		flds := map[string]string{}
		_ = json.Unmarshal(fieldsRaw, &flds)
		h := Hit{
			Collection:       col.Name,
			RecordExternalID: extID,
			Version:          ver,
			Score:            1.0,
			Modality:         "text",
			Citation:         buildVersionedCitation(col.Name, extID, ver, nil),
			FieldMatches:     fuzzyMatches[id],
		}
		if view != "ids_only" {
			h.Title = title
			h.Fields = flds
			hlQ := ""
			if len(queries) > 0 {
				hlQ = queries[0]
			}
			snip := makeSnippet(body, hlQ, 240)
			h.Snippet = &snip
		}
		if view == "full" {
			h.Text = &body
		}
		hits = append(hits, h)
		lastID = id
		if sortVal != nil {
			lastSortVal = *sortVal
		}
	}

	var nextCursor *string
	if hasMore && lastSortVal != "" {
		b, _ := json.Marshal(map[string]any{"v": lastSortVal, "id": lastID})
		c := base64.RawURLEncoding.EncodeToString(b)
		nextCursor = &c
	}

	execInfo.TimingLexicalMs = int(time.Since(tLex).Milliseconds())
	if len(hits) == 0 {
		execInfo.Outcome = "no_hits"
	} else {
		execInfo.Outcome = "unjudged"
	}
	var facets map[string]FacetResult
	if len(req.Facets) > 0 {
		facets, err = e.computeFacets(ctx, col, req.Facets, mandatoryFilter, rootFilter, req.Refinements, req.AsOf, "lexical", allowedRecIDs, nil, false)
		if err != nil {
			return nil, err
		}
	}
	freshness, _ := e.Store.GetFreshness(ctx, col)
	execInfo.Freshness = freshness
	execInfo.TimingTotalMs = int(time.Since(tTotal).Milliseconds())

	return &Response{
		Hits:       hits,
		Facets:     facets,
		NextCursor: nextCursor,
		Execution:  execInfo,
	}, nil
}

func (e *Engine) computeFacets(
	ctx context.Context,
	col *db.Collection,
	specs []FacetSpec,
	mandatoryFilter *filter.Node,
	rootFilter *filter.Node,
	refinements map[string][]string,
	asOf *time.Time,
	mode string,
	allowedRecIDs []int64,
	matchedRecIDs []int64,
	queryTruncated bool,
) (map[string]FacetResult, error) {
	out := make(map[string]FacetResult, len(specs))
	disjCount := 0
	defaultDomain := "filter_eligible"
	if mode == "lexical" {
		defaultDomain = "lexical_match"
	}

	for _, fs := range specs {
		def, ok := col.FieldSchema[fs.Field]
		if !ok && fs.Field != "tags" {
			return nil, fmt.Errorf("%w: undeclared facet field %q", ErrBadRequest, fs.Field)
		}
		if fs.Field == "tags" {
			def = db.FieldDef{Type: "keyword[]", Slot: "tags", Facetable: true}
		}
		if !def.Facetable {
			return nil, fmt.Errorf("%w: field %q is not facetable", ErrBadRequest, fs.Field)
		}
		scope := strings.ToLower(strings.TrimSpace(fs.Scope))
		if scope != "" && scope != "filter" && scope != "query" {
			return nil, fmt.Errorf("%w: unsupported facet scope %q (expected filter or query)", ErrBadRequest, fs.Scope)
		}
		skipField := ""
		if fs.Disjunctive {
			disjCount++
			if disjCount > 2 {
				return nil, fmt.Errorf("%w: max 2 disjunctive facet dimensions in v1", ErrBadRequest)
			}
			skipField = fs.Field
		}
		lim := fs.Limit
		if lim <= 0 {
			lim = 10
		}

		domain := defaultDomain
		useMatched := scope == "query" && matchedRecIDs != nil
		// If disjunctive facet omits refinements for this field, keep filter-scoped counts when query candidates were already post-filtered.
		if useMatched && fs.Disjunctive && len(refinements[fs.Field]) > 0 {
			useMatched = false
		}
		if useMatched {
			domain = "query_match"
			if len(matchedRecIDs) == 0 {
				out[fs.Field] = FacetResult{
					Domain:    domain,
					Exact:     true,
					Truncated: false,
					Buckets:   []FacetBucket{},
				}
				continue
			}
		}
		if scope == "filter" {
			domain = "filter_eligible"
		}

		compiled, err := filter.CompileScoped(col, mandatoryFilter, rootFilter, refinements, skipField, asOf, "r", "r", 1)
		if err != nil {
			return nil, err
		}
		extraWhere := ""
		if allowedRecIDs != nil {
			if len(allowedRecIDs) == 0 {
				out[fs.Field] = FacetResult{
					Domain:    domain,
					Exact:     true,
					Truncated: false,
					Buckets:   []FacetBucket{},
				}
				continue
			}
			p := fmt.Sprintf("$%d", len(compiled.Args)+1)
			compiled.Args = append(compiled.Args, allowedRecIDs)
			extraWhere += fmt.Sprintf(" AND r.id = ANY(%s::bigint[])", p)
		}
		if useMatched {
			p := fmt.Sprintf("$%d", len(compiled.Args)+1)
			compiled.Args = append(compiled.Args, matchedRecIDs)
			extraWhere += fmt.Sprintf(" AND r.id = ANY(%s::bigint[])", p)
		}

		var q string
		if def.Type == "keyword[]" && def.Slot == "tags" {
			q = fmt.Sprintf(`
				SELECT val, count(*)::int FROM (
					SELECT unnest(r.tags) AS val FROM %s r WHERE NOT r.deleted AND (%s)%s LIMIT 50000
				) t GROUP BY val ORDER BY count(*) DESC, val ASC LIMIT %d`, col.RecordsTable(), compiled.SQL, extraWhere, lim+1)
		} else if def.Slot != "" {
			q = fmt.Sprintf(`
				SELECT r.%s::text AS val, count(*)::int
				FROM %s r
				WHERE NOT r.deleted AND r.%s IS NOT NULL AND (%s)%s
				GROUP BY r.%s
				ORDER BY count(*) DESC, val ASC
				LIMIT %d`, def.Slot, col.RecordsTable(), def.Slot, compiled.SQL, extraWhere, def.Slot, lim+1)
		} else {
			p := fmt.Sprintf("$%d", len(compiled.Args)+1)
			compiled.Args = append(compiled.Args, fs.Field)
			q = fmt.Sprintf(`
				SELECT (r.fields ->> %s) AS val, count(*)::int
				FROM %s r
				WHERE NOT r.deleted AND (r.fields ->> %s) IS NOT NULL AND (%s)%s
				GROUP BY 1
				ORDER BY count(*) DESC, val ASC
				LIMIT %d`, p, col.RecordsTable(), p, compiled.SQL, extraWhere, lim+1)
		}

		rows, err := e.Store.Pool.Query(ctx, q, compiled.Args...)
		if err != nil {
			return nil, err
		}
		buckets := []FacetBucket{}
		truncated := false
		for rows.Next() {
			var val string
			var cnt int
			if err := rows.Scan(&val, &cnt); err != nil {
				rows.Close()
				return nil, err
			}
			if len(buckets) == lim {
				truncated = true
				break
			}
			buckets = append(buckets, FacetBucket{Value: val, Count: cnt})
		}
		rows.Close()
		out[fs.Field] = FacetResult{
			Domain:    domain,
			Exact:     def.Type != "keyword[]" && (!useMatched || !queryTruncated),
			Truncated: truncated,
			Buckets:   buckets,
		}
	}
	return out, nil
}

func makeSnippet(text, query string, maxChars int) string {
	text = strings.TrimSpace(text)
	if len(text) <= maxChars {
		return highlightTerms(text, query)
	}
	// Find first matching query term to center snippet window
	lower := strings.ToLower(text)
	best := 0
	for _, w := range strings.Fields(strings.ToLower(query)) {
		if len(w) < 3 {
			continue
		}
		if idx := strings.Index(lower, w); idx >= 0 {
			best = max(0, idx-maxChars/3)
			break
		}
	}
	end := min(len(text), best+maxChars)
	snip := text[best:end]
	if best > 0 {
		snip = "..." + snip
	}
	if end < len(text) {
		snip = snip + "..."
	}
	return highlightTerms(snip, query)
}

func highlightTerms(s, query string) string {
	if query == "" {
		return s
	}
	terms := strings.Fields(query)
	out := s
	for _, t := range terms {
		if len(t) < 3 {
			continue
		}
		idx := strings.Index(strings.ToLower(out), strings.ToLower(t))
		if idx >= 0 {
			matched := out[idx : idx+len(t)]
			out = out[:idx] + "<b>" + matched + "</b>" + out[idx+len(t):]
		}
	}
	return out
}

func parseDurationDays(s string) (time.Duration, error) {
	if strings.HasSuffix(s, "d") {
		n, err := strconv.Atoi(strings.TrimSuffix(s, "d"))
		if err != nil {
			return 0, err
		}
		return time.Duration(n) * 24 * time.Hour, nil
	}
	return time.ParseDuration(s)
}
