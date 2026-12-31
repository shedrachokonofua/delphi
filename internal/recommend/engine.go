package recommend

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"time"

	pgvector "github.com/pgvector/pgvector-go"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/judge"
	"github.com/shedrachokonofua/delphi/internal/nearest"
)

var ErrBadRequest = errors.New("bad request")

// Request drives unified personal recommendations over the exact same indexed corpus.
// Starts clean with stateless positive_ids/negative_ids + durable feedback profile + MMR + novelty + taste_rubric Judge.
type Request struct {
	PositiveExternalIDs []string
	NegativeExternalIDs []string
	UseFeedbackProfile  bool // pull caller's durable active taste signals from feedback_events (never context_open / relevance)
	Dimensions          []string // feedback dimensions to consume when UseFeedbackProfile=true (default: ["taste"])
	ContextTags         []string // optional filter to matching feedback context_tags
	ContextKey          string   // optional exact feedback context_key filter
	Issuer              string
	Subject             string
	FilterExpr          *string
	Where               *filter.Node
	Modalities          []string     // optional modality filter (text, image, pdf_page, audio_segment, video_segment)
	MandatoryFilter     *filter.Node // Authz row-level scope filter enforced on both seeds and candidate retrieval
	ScopeHash           string       // Deterministic SHA-256 hex digest of MandatoryFilter for cache isolation
	Limit               int
	MMRDiversity        float64 // 0.0 = pure relevance, 0.5 = balanced, 1.0 = max diversity
	Novelty             float64 // 0.0..1.0 exploration boost for less-obvious neighbors
	TasteRubric         *string // optional plain-English taste rubric scored by Judge!
	JudgeProvider       string  // pinned/authorized provider (e.g. local_rerank | gemini_decision | typesafe_jev)
	ExcludeSeeds        bool
	ExactCoverage       bool // opt-in exact eligible/unembedded counts (skips full collection scans by default)
}

type Item struct {
	RecordExternalID string            `json:"record_external_id"`
	Score            float64           `json:"score"`
	Cosine           float64           `json:"cosine"`
	RubricScore      *float64          `json:"rubric_score,omitempty"`
	Title            *string           `json:"title,omitempty"`
	Snippet          *string           `json:"snippet,omitempty"`
	Fields           map[string]string `json:"fields,omitempty"`
}

type RecommendResult struct {
	Collection    string              `json:"collection"`
	Items         []Item              `json:"items" nullable:"false"`
	PositiveSeeds int                 `json:"positive_seeds"`
	NegativeSeeds int                 `json:"negative_seeds"`
	RubricApplied bool                `json:"rubric_applied"`
	Coverage      db.SemanticCoverage `json:"coverage"`
	TimingTotalMs int                 `json:"timing_total_ms"`
}

type Engine struct {
	Store  *db.Store
	Judges map[string]judge.Judge
}

func NewEngine(store *db.Store, judges ...judge.Judge) *Engine {
	jm := map[string]judge.Judge{}
	for _, j := range judges {
		if j != nil {
			jm[j.Name()] = j
		}
	}
	return &Engine{Store: store, Judges: jm}
}

func (e *Engine) Recommend(ctx context.Context, col *db.Collection, req Request) (*RecommendResult, error) {
	if col.Vector != nil {
		return nil, fmt.Errorf("%w: recommendations use managed passage vectors, use record search with vector_query or similar_to for provided vectors", ErrBadRequest)
	}
	t0 := time.Now()
	limit := req.Limit
	if limit <= 0 {
		limit = 10
	}
	if limit > 50 {
		limit = 50
	}
	lambda := 1.0 - math.Max(0, math.Min(1, req.MMRDiversity))
	if req.MMRDiversity == 0 {
		lambda = 0.75 // balanced MMR default
	}

	posIDs := append([]string{}, req.PositiveExternalIDs...)
	negIDs := append([]string{}, req.NegativeExternalIDs...)

	// Optionally merge durable user preference signals strictly filtered by dimension
	// (default: "taste" only; NEVER retrieval activity like context_open/cite/click/read),
	// active non-retracted status, expiration, and optional context tags/key.
	if req.UseFeedbackProfile && req.Issuer != "" && req.Subject != "" {
		dims := req.Dimensions
		if len(dims) == 0 {
			dims = []string{"taste"}
		}
		allowRelevance := false
		for _, d := range dims {
			if d == "relevance" {
				allowRelevance = true
			}
		}
		fbArgs := []any{req.Issuer, req.Subject, col.ID, dims}
		fbWhere := `
			issuer = $1 AND subject = $2 AND collection_id = $3
			AND retracted_at IS NULL
			AND (expires_at IS NULL OR expires_at > now())
			AND dimension = ANY($4)`
		if !allowRelevance {
			fbWhere += ` AND action <> 'context_open'`
		}
		if len(req.ContextTags) > 0 {
			fbArgs = append(fbArgs, req.ContextTags)
			fbWhere += fmt.Sprintf(` AND context_tags && $%d::text[]`, len(fbArgs))
		}
		if req.ContextKey != "" {
			fbArgs = append(fbArgs, req.ContextKey)
			fbWhere += fmt.Sprintf(` AND context_key = $%d`, len(fbArgs))
		}
		rows, err := e.Store.Pool.Query(ctx, fmt.Sprintf(`
			SELECT record_external_id, sum(weight) AS w
			FROM feedback_events
			WHERE %s
			GROUP BY record_external_id
			ORDER BY max(created_at) DESC
			LIMIT 50`, fbWhere), fbArgs...)
		if err == nil {
			for rows.Next() {
				var ext string
				var w float64
				if err := rows.Scan(&ext, &w); err == nil {
					if w > 0 {
						posIDs = append(posIDs, ext)
					} else if w < 0 {
						negIDs = append(negIDs, ext)
					}
				}
			}
			rows.Close()
		}
	}

	if len(posIDs) == 0 {
		return nil, fmt.Errorf("%w: at least one positive seed (or prior positive feedback) is required", ErrBadRequest)
	}

	// Fetch stored FP16 vectors for positive & negative seeds (scoped by MandatoryFilter so caller cannot probe out-of-scope seeds)
	posVecs, err := e.loadRecordVectors(ctx, col, posIDs, req.MandatoryFilter)
	if err != nil {
		return nil, err
	}
	if len(posVecs) == 0 {
		return nil, fmt.Errorf("%w: none of the positive seed records have embeddings yet", ErrBadRequest)
	}
	negVecs, _ := e.loadRecordVectors(ctx, col, negIDs, req.MandatoryFilter)

	// Build Rocchio-style taste query vector: norm(mean(pos) - 0.5 * mean(neg))
	dim := len(posVecs[0])
	if dim == 0 {
		dim = 1024
	}
	targetVec := make([]float32, dim)
	for _, v := range posVecs {
		for i := range min(len(v), dim) {
			targetVec[i] += v[i] / float32(len(posVecs))
		}
	}
	if len(negVecs) > 0 {
		for _, v := range negVecs {
			for i := range min(len(v), dim) {
				targetVec[i] -= 0.5 * v[i] / float32(len(negVecs))
			}
		}
	}
	normalizeVec(targetVec)

	// Compile optional filter
	rootFilter := req.Where
	if req.FilterExpr != nil && *req.FilterExpr != "" {
		parsed, err := filter.ParseExpression(*req.FilterExpr, col.FieldSchema)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrBadRequest, err)
		}
		rootFilter = parsed
	}
	if !col.HasManagedVectors() || col.ActiveGeneration == 0 {
		return nil, fmt.Errorf("recommendations require storage_class=full (collection %s is %s)", col.Name, col.EffectiveStorageClass())
	}
	excludeSet := map[string]bool{}
	if req.ExcludeSeeds {
		for _, id := range posIDs {
			excludeSet[id] = true
		}
		for _, id := range negIDs {
			excludeSet[id] = true
		}
	}

	poolSize := max(limit*4, 60)
	near, err := nearest.Find(ctx, e.Store, col, targetVec, ingest.BinaryQuantize(targetVec), 480,
		nearest.Filter{Mandatory: req.MandatoryFilter, Where: rootFilter, Modalities: req.Modalities})
	if err != nil {
		return nil, err
	}
	nearCapped := len(near) >= 480 || len(near) > poolSize*2
	// Keep each record's closest passage.
	near = near[:min(poolSize*2, len(near))]
	cosines := make(map[int64]float64, len(near)) // by record
	var recordIDs, passageIDs []int64
	for _, p := range near {
		if _, ok := cosines[p.RecordID]; !ok {
			cosines[p.RecordID] = p.Cosine
			recordIDs = append(recordIDs, p.RecordID)
			passageIDs = append(passageIDs, p.ID)
		}
	}
	rows, err := e.Store.Pool.Query(ctx, fmt.Sprintf(`
		SELECT r.id, r.external_id, r.title, COALESCE(r.body,''), r.fields, v.embedding
		FROM unnest($1::bigint[], $2::bigint[]) AS n(record_id, passage_id)
		JOIN %s r ON r.id = n.record_id
		JOIN %s v ON v.generation_id = %d AND v.passage_id = n.passage_id
		WHERE NOT r.deleted
		ORDER BY r.id`, col.RecordsTable(), col.VectorsTable(), col.ActiveGeneration), recordIDs, passageIDs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type recCand struct {
		ext         string
		title       *string
		body        string
		fields      map[string]string
		vec         []float32
		cosine      float64
		rubricScore *float64
		rel         float64
	}
	var cands []recCand
	for rows.Next() {
		var ext, body string
		var title *string
		var fieldsRaw []byte
		var emb pgvector.HalfVector
		var recordID int64
		if err := rows.Scan(&recordID, &ext, &title, &body, &fieldsRaw, &emb); err != nil {
			return nil, err
		}
		if excludeSet[ext] {
			continue
		}
		flds := map[string]string{}
		_ = json.Unmarshal(fieldsRaw, &flds)
		v := emb.Slice()
		normalizeVec(v)
		// Apply novelty modulation: gently penalize near-clone cosine > 0.96 when novelty > 0
		cos := cosines[recordID]
		rel := cos
		if req.Novelty > 0 && cos > 0.92 {
			rel -= req.Novelty * (cos - 0.92) * 2.0
		}
		cands = append(cands, recCand{ext: ext, title: title, body: body, fields: flds, vec: v, cosine: cos, rel: rel})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	sort.Slice(cands, func(i, j int) bool { return cands[i].rel > cands[j].rel })
	if len(cands) > poolSize {
		cands = cands[:poolSize]
	}

	// Optional Decision-Model Taste-Rubric Scoring (zero-shot personal curation!)
	// Personalized rubric calls always force NoCache=true (ScopeHash identifies tenant, not user).
	// Errors and partial responses are disclosed via cov.DegradedLegs, and scored candidates are
	// selected before unjudged ones so unjudged raw cosines can never beat judged blended scores.
	rubricApplied := false
	var rubricDegraded []string
	if req.TasteRubric != nil && *req.TasteRubric != "" && len(cands) > 0 {
		prov := req.JudgeProvider
		if prov == "" {
			prov = "local_rerank"
		}
		if j := e.Judges[prov]; j == nil {
			rubricDegraded = append(rubricDegraded, "taste_rubric_unavailable")
		} else {
			if j.RequiresEgress() && !col.EgressAllowed {
				return nil, fmt.Errorf("%w: taste_rubric judge %q blocked by egress_allowed=false", ErrBadRequest, prov)
			}
			jc := make([]judge.Candidate, 0, min(len(cands), 40))
			for i, c := range cands {
				if i >= 40 {
					break
				}
				txt := c.body
				if c.title != nil {
					txt = *c.title + "\n" + txt
				}
				jc = append(jc, judge.Candidate{Key: c.ext, Text: txt})
			}
			jResp, err := j.Score(ctx, judge.ScoreRequest{
				Query:         "Match user taste profile",
				Criteria:      *req.TasteRubric,
				Mode:          "rubric",
				Candidates:    jc,
				MaxCandidates: 40,
				MaxTokens:     16000,
				DeadlineMs:    4000,
				NoCache:       true, // personalized scoring must never share tenant-scoped cache entries
			})
			if err != nil {
				rubricDegraded = append(rubricDegraded, "taste_rubric_failed")
			} else {
				judgedCount := 0
				for i := range cands {
					if sc, ok := jResp.Scores[cands[i].ext]; ok {
						rs := sc.RawScore
						cands[i].rubricScore = &rs
						cands[i].rel = 0.65*rs + 0.35*cands[i].rel
						judgedCount++
					}
				}
				if judgedCount == 0 {
					rubricDegraded = append(rubricDegraded, "taste_rubric_empty")
				} else {
					rubricApplied = true
					if judgedCount < len(jc) {
						rubricDegraded = append(rubricDegraded, "taste_rubric_partial")
					}
				}
			}
		}
	}

	// Maximal Marginal Relevance (MMR) greedy selection so feeds never collapse into near-duplicates!
	// When taste_rubric ran, run MMR over judged candidates first and only backfill remaining slots
	// from unjudged candidates so raw cosines can never outrank rubric-blended scores.
	mmrSelect := func(pool []recCand, selected []recCand) []recCand {
		used := make([]bool, len(pool))
		for len(selected) < limit {
			bestIdx := -1
			bestMMR := -1e9
			for i, c := range pool {
				if used[i] {
					continue
				}
				maxSim := 0.0
				for _, sel := range selected {
					sim := dotVec(c.vec, sel.vec)
					if sim > maxSim {
						maxSim = sim
					}
				}
				mmr := lambda*c.rel - (1.0-lambda)*maxSim
				if mmr > bestMMR {
					bestMMR = mmr
					bestIdx = i
				}
			}
			if bestIdx < 0 {
				break
			}
			used[bestIdx] = true
			selected = append(selected, pool[bestIdx])
		}
		return selected
	}
	selected := make([]recCand, 0, min(limit, len(cands)))
	if rubricApplied {
		var judged, unjudged []recCand
		for _, c := range cands {
			if c.rubricScore != nil {
				judged = append(judged, c)
			} else {
				unjudged = append(unjudged, c)
			}
		}
		selected = mmrSelect(judged, selected)
		if len(selected) < limit && len(unjudged) > 0 {
			selected = mmrSelect(unjudged, selected)
		}
	} else {
		selected = mmrSelect(cands, selected)
	}

	items := make([]Item, 0, len(selected))
	for _, s := range selected {
		snip := s.body
		if len(snip) > 240 {
			snip = snip[:240] + "..."
		}
		items = append(items, Item{
			RecordExternalID: s.ext,
			Score:            s.rel,
			Cosine:           s.cosine,
			RubricScore:      s.rubricScore,
			Title:            s.title,
			Snippet:          &snip,
			Fields:           s.fields,
		})
	}

	cov := db.SemanticCoverage{
		Limit:     poolSize,
		Processed: int64(len(cands)),
		Capped:    nearCapped || len(cands) >= poolSize,
	}
	for _, leg := range rubricDegraded {
		cov.AddDegradedLeg(leg)
	}
	if !req.ExactCoverage {
		known := false
		cov.CountsKnown = &known
		cov.AddDegradedLeg("coverage_not_computed")
	} else {
		// Single-statement MVCC snapshot matching nearest.Find's effective filter (incl. valid_time_default='current').
		eligCompiled, cerr := filter.CompileScoped(col, req.MandatoryFilter, rootFilter, nil, "", nil, "r", "r", 2)
		if cerr != nil {
			known := false
			cov.CountsKnown = &known
			cov.AddDegradedLeg("coverage_count_failed")
		} else {
			eligModSQL := ""
			embModSQL := ""
			args := append([]any{col.ActiveGeneration}, eligCompiled.Args...)
			if len(req.Modalities) > 0 {
				hasText := false
				for _, m := range req.Modalities {
					if m == "text" {
						hasText = true
						break
					}
				}
				pIdx := len(args) + 1
				if hasText {
					eligModSQL = fmt.Sprintf(" AND (cardinality(r.media_modalities) = 0 OR r.media_modalities && $%d)", pIdx)
				} else {
					eligModSQL = fmt.Sprintf(" AND r.media_modalities && $%d", pIdx)
				}
				embModSQL = fmt.Sprintf(" AND b.modality = ANY($%d)", pIdx)
				args = append(args, req.Modalities)
			}
			var embCount int64
			q := fmt.Sprintf(`
				WITH elig AS MATERIALIZED (
					SELECT r.id
					FROM %s r
					WHERE r.collection_id = %d AND NOT r.deleted AND (%s)%s
				),
				emb AS (
					SELECT DISTINCT b.record_id
					FROM %s b
					WHERE b.generation_id = $1%s
				)
				SELECT
					(SELECT count(*) FROM elig),
					(SELECT count(*) FROM elig e JOIN emb m ON m.record_id = e.id)`,
				col.RecordsTable(), col.ID, eligCompiled.SQL, eligModSQL,
				col.BitsTable(), embModSQL,
			)
			if err := e.Store.Pool.QueryRow(ctx, q, args...).Scan(&cov.Eligible, &embCount); err != nil {
				known := false
				cov.CountsKnown = &known
				cov.AddDegradedLeg("coverage_count_failed")
			} else {
				known := true
				cov.CountsKnown = &known
				cov.Unembedded = max(0, cov.Eligible-embCount)
				cov.Excluded = max(0, cov.Eligible-cov.Processed-cov.Unembedded)
			}
		}
	}
	cov.Finalize()

	return &RecommendResult{
		Collection:    col.Name,
		Items:         items,
		PositiveSeeds: len(posVecs),
		NegativeSeeds: len(negVecs),
		RubricApplied: rubricApplied,
		Coverage:      cov,
		TimingTotalMs: int(time.Since(t0).Milliseconds()),
	}, nil
}

func (e *Engine) loadRecordVectors(ctx context.Context, col *db.Collection, extIDs []string, mandatory *filter.Node) ([][]float32, error) {
	if len(extIDs) == 0 || !col.HasManagedVectors() || col.ActiveGeneration == 0 {
		return nil, nil
	}
	compiled, err := filter.CompilePredicateOnly(col, mandatory, "r", "r", 3)
	if err != nil {
		return nil, err
	}
	args := append([]any{extIDs, col.ActiveGeneration}, compiled.Args...)
	rows, err := e.Store.Pool.Query(ctx, fmt.Sprintf(`
		SELECT DISTINCT ON (r.external_id) v.embedding
		FROM %s r
		JOIN %s p ON p.set_id = r.current_set_id
		JOIN %s v ON v.generation_id = $2 AND v.passage_id = p.id
		WHERE r.external_id = ANY($1) AND NOT r.deleted AND (%s)
		ORDER BY r.external_id, p.chunk_index ASC`, col.RecordsTable(), col.PassagesTable(), col.VectorsTable(), compiled.SQL),
		args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out [][]float32
	for rows.Next() {
		var hv pgvector.HalfVector
		if err := rows.Scan(&hv); err == nil {
			v := hv.Slice()
			normalizeVec(v)
			out = append(out, v)
		}
	}
	return out, rows.Err()
}

func normalizeVec(v []float32) {
	var sum float64
	for _, x := range v {
		sum += float64(x * x)
	}
	if sum == 0 {
		return
	}
	inv := float32(1.0 / math.Sqrt(sum))
	for i := range v {
		v[i] *= inv
	}
}

func dotVec(a, b []float32) float64 {
	n := min(len(a), len(b))
	var s float64
	for i := range n {
		s += float64(a[i] * b[i])
	}
	return s
}
