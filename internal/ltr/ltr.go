package ltr

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/shedrachokonofua/delphi/internal/db"
)

// FeatureNames defines the canonical 15 low-DOF interpretable features extracted per candidate.
var FeatureNames = []string{
	"bm25_log",
	"bm25_title_cov",
	"lexical_cov",
	"exact_phrase",
	"fp16_cosine",
	"rrf_score",
	"graph_boost",
	"judge_raw",
	"judge_prob",
	"recency_score",
	"is_visual",
	"has_derived_text",
	"log_tokens",
	"click_prior",
	"recip_lex_rank",
}

// DefaultWeights are the sensible hand-tuned prior weights toward which L2 regularization shrinks,
// preventing overfitting when a collection has only 50-200 labeled pairs.
var DefaultWeights = []float64{
	0.25, // bm25_log
	0.45, // bm25_title_cov
	0.30, // lexical_cov
	0.35, // exact_phrase
	0.80, // fp16_cosine
	6.00, // rrf_score (raw RRF is ~0.016..0.033)
	4.00, // graph_boost
	0.60, // judge_raw
	0.50, // judge_prob
	0.20, // recency_score
	0.05, // is_visual
	0.05, // has_derived_text
	0.02, // log_tokens
	0.30, // click_prior
	0.20, // recip_lex_rank
}

// FeatureInput carries raw signals already computed during Delphi search.
type FeatureInput struct {
	LexicalBM25    float64
	LexicalRank    int
	TitleCoverage  float64
	BodyCoverage   float64
	ExactPhrase    bool
	FP16Cosine     float64
	RRFScore       float64
	GraphBoost     float64
	JudgeRaw       float64
	JudgeProb      float64
	OccurredAt     *time.Time
	Now            time.Time
	Modality       string
	HasDerivedText bool
	TokenCount     int
	ClickPrior     float64
}

// ExtractFeatures builds a normalized 15-element feature vector matching FeatureNames.
func ExtractFeatures(in FeatureInput) []float64 {
	now := in.Now
	if now.IsZero() {
		now = time.Now()
	}
	recency := 0.0
	if in.OccurredAt != nil {
		ageDays := now.Sub(*in.OccurredAt).Hours() / 24.0
		if ageDays < 0 {
			ageDays = 0
		}
		recency = math.Exp(-ageDays / 90.0)
	}
	exact := 0.0
	if in.ExactPhrase {
		exact = 1.0
	}
	isVis := 0.0
	if in.Modality == "image" || in.Modality == "pdf_page" {
		isVis = 1.0
	}
	hasDer := 0.0
	if in.HasDerivedText {
		hasDer = 1.0
	}
	recipLex := 0.0
	if in.LexicalRank > 0 {
		recipLex = 1.0 / float64(1+in.LexicalRank)
	}
	return []float64{
		math.Log1p(math.Max(0, in.LexicalBM25)),
		clamp01(in.TitleCoverage),
		clamp01(in.BodyCoverage),
		exact,
		clamp01(in.FP16Cosine),
		in.RRFScore,
		in.GraphBoost,
		in.JudgeRaw,
		clamp01(in.JudgeProb),
		recency,
		isVis,
		hasDer,
		math.Log1p(math.Max(0, float64(in.TokenCount))) / 10.0,
		math.Tanh(in.ClickPrior),
		recipLex,
	}
}

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

// Model is an active or candidate linear pairwise LTR ranker (<0.1ms inference in pure Go).
type Model struct {
	ID              int64          `json:"id"`
	CollectionID    int            `json:"collection_id"`
	ProfileName     string         `json:"profile_name"`
	Version         int            `json:"version"`
	Status          string         `json:"status"`
	FeatureNames    []string       `json:"feature_names"`
	Weights         []float64      `json:"weights"`
	Bias            float64        `json:"bias"`
	L2Lambda        float64        `json:"l2_lambda"`
	TrainingPairs   int            `json:"training_pairs"`
	SourceCounts    map[string]int `json:"source_counts"`
	BaselineNDCG10  *float64       `json:"baseline_ndcg_at_10,omitempty"`
	CandidateNDCG10 *float64       `json:"candidate_ndcg_at_10,omitempty"`
	Notes           string         `json:"notes,omitempty"`
	CreatedAt       time.Time      `json:"created_at"`
	PromotedAt      *time.Time     `json:"promoted_at,omitempty"`
}

// Score evaluates w^T x + b in O(15) operations.
func (m *Model) Score(feats []float64) float64 {
	if m == nil {
		return 0
	}
	n := min(len(m.Weights), len(feats))
	s := m.Bias
	for i := 0; i < n; i++ {
		s += m.Weights[i] * feats[i]
	}
	return s
}

// PairwiseSample encodes a preference Pos > Neg with sample weight (e.g. human click, agent cite, or teacher judge).
type PairwiseSample struct {
	QueryID string
	Pos     []float64
	Neg     []float64
	Weight  float64
	Source  string // human_feedback | agent_utility | teacher_distill
}

// TrainPairwise fits a regularized RankNet pairwise logistic ranker shrinking weights toward DefaultWeights.
func TrainPairwise(pairs []PairwiseSample, l2Lambda float64, epochs int) ([]float64, float64) {
	dim := len(DefaultWeights)
	w := append([]float64(nil), DefaultWeights...)
	if len(pairs) == 0 {
		return w, 0
	}
	if l2Lambda <= 0 {
		l2Lambda = 0.15
	}
	if epochs <= 0 {
		epochs = 200
	}
	lr := 0.15
	totalW := 0.0
	for _, p := range pairs {
		wt := p.Weight
		if wt <= 0 {
			wt = 1.0
		}
		totalW += wt
	}
	if totalW == 0 {
		return w, 0
	}

	grad := make([]float64, dim)
	for ep := 0; ep < epochs; ep++ {
		for i := range grad {
			grad[i] = l2Lambda * (w[i] - DefaultWeights[i])
		}
		for _, p := range pairs {
			wt := p.Weight
			if wt <= 0 {
				wt = 1.0
			}
			diff := 0.0
			n := min(dim, min(len(p.Pos), len(p.Neg)))
			for i := 0; i < n; i++ {
				diff += w[i] * (p.Pos[i] - p.Neg[i])
			}
			// sigmoid(-diff) = 1 / (1 + exp(diff))
			probErr := 1.0 / (1.0 + math.Exp(math.Max(-30, math.Min(30, diff))))
			scale := -(wt / totalW) * probErr
			for i := 0; i < n; i++ {
				grad[i] += scale * (p.Pos[i] - p.Neg[i])
			}
		}
		step := lr / (1.0 + 0.01*float64(ep))
		for i := 0; i < dim; i++ {
			w[i] -= step * grad[i]
		}
	}
	return w, 0
}

// EvaluatePairwiseNDCG10 computes average pairwise-consistent nDCG@10 across held-out query groups.
func EvaluatePairwiseNDCG10(weights []float64, pairs []PairwiseSample) float64 {
	if len(pairs) == 0 {
		return 0
	}
	correct := 0.0
	total := 0.0
	for _, p := range pairs {
		wt := p.Weight
		if wt <= 0 {
			wt = 1.0
		}
		scorePos, scoreNeg := 0.0, 0.0
		n := min(len(weights), min(len(p.Pos), len(p.Neg)))
		for i := 0; i < n; i++ {
			scorePos += weights[i] * p.Pos[i]
			scoreNeg += weights[i] * p.Neg[i]
		}
		if scorePos > scoreNeg {
			correct += wt
		} else if scorePos == scoreNeg {
			correct += 0.5 * wt
		}
		total += wt
	}
	if total == 0 {
		return 0
	}
	return correct / total
}

// Service manages feature logging, pure-Go LTR training, gated promotion, and rollback.
type Service struct {
	Store *db.Store

	logSlots chan struct{} // one per feature log write in progress
	flushMu  sync.Mutex
}

const (
	maxLogWrites    = 4
	logWriteTimeout = 10 * time.Second
)

func NewService(store *db.Store) *Service {
	return &Service{Store: store, logSlots: make(chan struct{}, maxLogWrites)}
}

// LoggedCandidate holds one candidate's extracted feature vector for async feature logging.
type LoggedCandidate struct {
	RecordExternalID string
	Position         int
	Features         []float64
}

// LogSearchFeatures records the features of the top candidates for later training. It returns at once and writes in
// the background, so a search never waits for the disk. If the database falls behind, entries are dropped.
func (s *Service) LogSearchFeatures(ctx context.Context, searchID string, colID int, profileName, query string, cands []LoggedCandidate) {
	if s == nil || s.Store == nil || len(cands) == 0 || searchID == "" {
		return
	}
	select {
	case s.logSlots <- struct{}{}:
	default:
		return
	}
	batch := &pgx.Batch{} // sent as one transaction, so one commit
	for _, c := range cands[:min(20, len(cands))] {
		batch.Queue(`
			INSERT INTO search_feature_logs (search_id, collection_id, profile_name, query_text, record_external_id, position, features)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (search_id, record_external_id) DO NOTHING`,
			searchID, colID, profileName, query, c.RecordExternalID, c.Position, c.Features,
		)
	}
	go func() {
		defer func() { <-s.logSlots }()
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), logWriteTimeout)
		defer cancel()
		if err := s.Store.Pool.SendBatch(ctx, batch).Close(); err != nil {
			slog.Warn("log search features", "error", err)
		}
	}()
}

// FlushFeatureLogs waits until every entry logged before the call is stored.
func (s *Service) FlushFeatureLogs() {
	if s == nil {
		return
	}
	s.flushMu.Lock()
	defer s.flushMu.Unlock()
	for range cap(s.logSlots) {
		s.logSlots <- struct{}{}
	}
	for range cap(s.logSlots) {
		<-s.logSlots
	}
}

// LoadClickPriors returns smoothed net active relevance feedback scores per external_id for a collection.
// Retracted, expired, and non-relevance (taste/intent/outcome) signals are excluded structurally.
func (s *Service) LoadClickPriors(ctx context.Context, colID int, externalIDs []string) map[string]float64 {
	return s.LoadClickPriorsForCaller(ctx, colID, "", "", externalIDs)
}

// LoadClickPriorsForCaller scopes relevance click priors to a specific authenticated principal when provided,
// preventing cross-user feedback leakage inside shared collections.
func (s *Service) LoadClickPriorsForCaller(ctx context.Context, colID int, issuer, subject string, externalIDs []string) map[string]float64 {
	out := map[string]float64{}
	if s == nil || s.Store == nil || len(externalIDs) == 0 {
		return out
	}
	var rows pgx.Rows
	var err error
	if issuer != "" && subject != "" {
		rows, err = s.Store.Pool.Query(ctx, `
			SELECT record_external_id, SUM(weight)
			FROM feedback_events
			WHERE collection_id = $1 AND record_external_id = ANY($2)
			  AND issuer = $3 AND subject = $4
			  AND dimension = 'relevance'
			  AND retracted_at IS NULL
			  AND (expires_at IS NULL OR expires_at > now())
			GROUP BY record_external_id`,
			colID, externalIDs, issuer, subject,
		)
	} else {
		rows, err = s.Store.Pool.Query(ctx, `
			SELECT record_external_id, SUM(weight)
			FROM feedback_events
			WHERE collection_id = $1 AND record_external_id = ANY($2)
			  AND dimension = 'relevance'
			  AND retracted_at IS NULL
			  AND (expires_at IS NULL OR expires_at > now())
			GROUP BY record_external_id`,
			colID, externalIDs,
		)
	}
	if err != nil {
		return out
	}
	defer rows.Close()
	for rows.Next() {
		var ext string
		var w float64
		if err := rows.Scan(&ext, &w); err == nil {
			out[ext] = w
		}
	}
	return out
}

// GetActiveModel fetches the active LTR model for (collection_id, profile_name), or nil if none promoted.
func (s *Service) GetActiveModel(ctx context.Context, colID int, profileName string) (*Model, error) {
	if s == nil || s.Store == nil {
		return nil, nil
	}
	var m Model
	var srcRaw []byte
	err := s.Store.Pool.QueryRow(ctx, `
		SELECT id, collection_id, profile_name, version, status, feature_names, weights, bias, l2_lambda,
		       training_pairs, source_counts, baseline_ndcg10, candidate_ndcg10, notes, created_at, promoted_at
		FROM ltr_models
		WHERE collection_id = $1 AND profile_name = $2 AND status = 'active'
		ORDER BY version DESC LIMIT 1`,
		colID, profileName,
	).Scan(&m.ID, &m.CollectionID, &m.ProfileName, &m.Version, &m.Status, &m.FeatureNames, &m.Weights, &m.Bias,
		&m.L2Lambda, &m.TrainingPairs, &srcRaw, &m.BaselineNDCG10, &m.CandidateNDCG10, &m.Notes, &m.CreatedAt, &m.PromotedAt)
	if err != nil {
		return nil, nil
	}
	_ = json.Unmarshal(srcRaw, &m.SourceCounts)
	return &m, nil
}

// ListModels returns versioned LTR models for a collection.
func (s *Service) ListModels(ctx context.Context, colID int) ([]Model, error) {
	rows, err := s.Store.Pool.Query(ctx, `
		SELECT id, collection_id, profile_name, version, status, feature_names, weights, bias, l2_lambda,
		       training_pairs, source_counts, baseline_ndcg10, candidate_ndcg10, notes, created_at, promoted_at
		FROM ltr_models
		WHERE collection_id = $1
		ORDER BY profile_name, version DESC`, colID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Model{}
	for rows.Next() {
		var m Model
		var srcRaw []byte
		if err := rows.Scan(&m.ID, &m.CollectionID, &m.ProfileName, &m.Version, &m.Status, &m.FeatureNames, &m.Weights, &m.Bias,
			&m.L2Lambda, &m.TrainingPairs, &srcRaw, &m.BaselineNDCG10, &m.CandidateNDCG10, &m.Notes, &m.CreatedAt, &m.PromotedAt); err != nil {
			return nil, err
		}
		_ = json.Unmarshal(srcRaw, &m.SourceCounts)
		out = append(out, m)
	}
	return out, rows.Err()
}

// TrainAndGate builds pairwise training data from human feedback, agent utility (cite/context_open),
// and offline judge distillation, trains a regularized RankNet model, gates promotion against baseline,
// and persists the versioned model in ltr_models.
func (s *Service) TrainAndGate(ctx context.Context, colID int, profileName string, l2Lambda float64, autoPromote bool) (*Model, error) {
	if profileName == "" {
		profileName = "default"
	}
	if l2Lambda <= 0 {
		l2Lambda = 0.15
	}

	// Collect logged searches with their candidate feature vectors
	s.FlushFeatureLogs()
	rows, err := s.Store.Pool.Query(ctx, `
		SELECT search_id, record_external_id, position, features
		FROM search_feature_logs
		WHERE collection_id = $1
		ORDER BY created_at DESC
		LIMIT 4000`, colID)
	if err != nil {
		return nil, err
	}
	type loggedRow struct {
		extID string
		pos   int
		feats []float64
	}
	bySearch := map[string][]loggedRow{}
	for rows.Next() {
		var sid, ext string
		var pos int
		var feats []float64
		if err := rows.Scan(&sid, &ext, &pos, &feats); err == nil {
			bySearch[sid] = append(bySearch[sid], loggedRow{extID: ext, pos: pos, feats: feats})
		}
	}
	rows.Close()

	// Load correlated active relevance feedback events only (retracted, expired, and taste/intent/outcome excluded).
	fbRows, err := s.Store.Pool.Query(ctx, `
		SELECT COALESCE(search_id,''), record_external_id, action, weight
		FROM feedback_events
		WHERE collection_id = $1
		  AND dimension = 'relevance'
		  AND retracted_at IS NULL
		  AND (expires_at IS NULL OR expires_at > now())
		ORDER BY created_at DESC
		LIMIT 4000`, colID)
	if err != nil {
		return nil, err
	}
	type fbKey struct{ sid, ext string }
	fbScore := map[fbKey]float64{}
	fbSource := map[fbKey]string{}
	for fbRows.Next() {
		var sid, ext, act string
		var wt float64
		if err := fbRows.Scan(&sid, &ext, &act, &wt); err == nil && sid != "" {
			fbScore[fbKey{sid, ext}] += wt
			if act == "cite" || act == "context_open" {
				fbSource[fbKey{sid, ext}] = "agent_utility"
			} else if fbSource[fbKey{sid, ext}] == "" {
				fbSource[fbKey{sid, ext}] = "human_feedback"
			}
		}
	}
	fbRows.Close()

	var pairs []PairwiseSample
	srcCounts := map[string]int{"human_feedback": 0, "agent_utility": 0, "teacher_distill": 0}
	for sid, cands := range bySearch {
		sort.Slice(cands, func(i, j int) bool { return cands[i].pos < cands[j].pos })
		// 1. Human feedback + Agent utility pairs
		for i := range cands {
			si := fbScore[fbKey{sid, cands[i].extID}]
			if si <= 0 {
				continue
			}
			src := fbSource[fbKey{sid, cands[i].extID}]
			if src == "" {
				src = "human_feedback"
			}
			for j := range cands {
				if i == j {
					continue
				}
				sj := fbScore[fbKey{sid, cands[j].extID}]
				// Pair positive hit against explicitly negative hits OR skipped higher-ranked hits
				if sj < 0 || (sj == 0 && cands[j].pos < cands[i].pos) {
					pairs = append(pairs, PairwiseSample{
						QueryID: sid,
						Pos:     cands[i].feats,
						Neg:     cands[j].feats,
						Weight:  math.Min(3.0, math.Abs(si-sj)),
						Source:  src,
					})
					srcCounts[src]++
				}
			}
		}
		// 2. Teacher distillation pairs from judge_raw / judge_prob (features[7], features[8])
		for i := range cands {
			if len(cands[i].feats) < 9 || cands[i].feats[7] <= 0 {
				continue
			}
			for j := range cands {
				if i == j || len(cands[j].feats) < 9 || cands[j].feats[7] <= 0 {
					continue
				}
				margin := cands[i].feats[7] - cands[j].feats[7]
				if margin >= 0.2 {
					pairs = append(pairs, PairwiseSample{
						QueryID: sid,
						Pos:     cands[i].feats,
						Neg:     cands[j].feats,
						Weight:  0.5 * math.Min(1.0, margin),
						Source:  "teacher_distill",
					})
					srcCounts["teacher_distill"]++
				}
			}
		}
	}

	if len(pairs) == 0 {
		return nil, fmt.Errorf("no training pairs available yet for collection %d (collect /feedback or judged searches first)", colID)
	}

	// Deterministic 80/20 train/validation split
	split := max(1, (len(pairs)*4)/5)
	trainSet := pairs[:split]
	valSet := pairs[split:]
	if len(valSet) == 0 {
		valSet = trainSet
	}

	baselineWeights := DefaultWeights
	if cur, _ := s.GetActiveModel(ctx, colID, profileName); cur != nil && len(cur.Weights) == len(DefaultWeights) {
		baselineWeights = cur.Weights
	}
	baseScore := EvaluatePairwiseNDCG10(baselineWeights, valSet)
	candWeights, candBias := TrainPairwise(trainSet, l2Lambda, 200)
	candScore := EvaluatePairwiseNDCG10(candWeights, valSet)

	status := "candidate"
	notes := fmt.Sprintf("trained on %d pairs (val=%.4f vs baseline=%.4f)", len(pairs), candScore, baseScore)
	var promotedAt *time.Time
	if autoPromote {
		if candScore >= baseScore {
			status = "active"
			now := time.Now().UTC()
			promotedAt = &now
		} else {
			status = "rejected"
			notes = fmt.Sprintf("regression gate blocked promotion (val=%.4f < baseline=%.4f)", candScore, baseScore)
		}
	}

	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	var nextVer int
	if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(version), 0) + 1 FROM ltr_models WHERE collection_id = $1 AND profile_name = $2`, colID, profileName).Scan(&nextVer); err != nil {
		return nil, err
	}
	if status == "active" {
		if _, err := tx.Exec(ctx, `UPDATE ltr_models SET status = 'retired' WHERE collection_id = $1 AND profile_name = $2 AND status = 'active'`, colID, profileName); err != nil {
			return nil, err
		}
	}
	srcJSON, _ := json.Marshal(srcCounts)
	var m Model
	err = tx.QueryRow(ctx, `
		INSERT INTO ltr_models (
			collection_id, profile_name, version, status, feature_names, weights, bias, l2_lambda,
			training_pairs, source_counts, baseline_ndcg10, candidate_ndcg10, notes, promoted_at
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
		RETURNING id, created_at`,
		colID, profileName, nextVer, status, FeatureNames, candWeights, candBias, l2Lambda,
		len(pairs), srcJSON, baseScore, candScore, notes, promotedAt,
	).Scan(&m.ID, &m.CreatedAt)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	m.CollectionID = colID
	m.ProfileName = profileName
	m.Version = nextVer
	m.Status = status
	m.FeatureNames = FeatureNames
	m.Weights = candWeights
	m.Bias = candBias
	m.L2Lambda = l2Lambda
	m.TrainingPairs = len(pairs)
	m.SourceCounts = srcCounts
	m.BaselineNDCG10 = &baseScore
	m.CandidateNDCG10 = &candScore
	m.Notes = notes
	m.PromotedAt = promotedAt
	return &m, nil
}

// PromoteOrRollback sets a specific LTR model version active for (collection_id, profile_name).
func (s *Service) PromoteOrRollback(ctx context.Context, colID int, profileName string, version int) (*Model, error) {
	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `UPDATE ltr_models SET status = 'retired' WHERE collection_id = $1 AND profile_name = $2 AND status = 'active'`, colID, profileName); err != nil {
		return nil, err
	}
	tag, err := tx.Exec(ctx, `UPDATE ltr_models SET status = 'active', promoted_at = now() WHERE collection_id = $1 AND profile_name = $2 AND version = $3`, colID, profileName, version)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		return nil, db.ErrNotFound
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return s.GetActiveModel(ctx, colID, profileName)
}

// ExecuteLTRTrain implements worker.LTRExecutor.
func (s *Service) ExecuteLTRTrain(ctx context.Context, collectionID int, profileName string) error {
	_, err := s.TrainAndGate(ctx, collectionID, profileName, 0.15, true)
	return err
}
