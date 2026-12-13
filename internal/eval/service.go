package eval

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/search"
)

var ErrNotFound = errors.New("not found")

// FeedbackInput records one durable user/agent relevance or impression signal.
type FeedbackInput struct {
	InteractionID    string
	SearchID         *string
	CollectionID     int
	RecordExternalID string
	Issuer           string
	Subject          string
	Action           string // impression | click | save | read | skip | dismiss | thumbs_up | thumbs_down
	Position         *int
	Weight           float64
	Metadata         map[string]string
}

type GoldenQuery struct {
	Query               string   `json:"query"`
	Filter              *string  `json:"filter,omitempty"`
	ExpectedExternalIDs []string `json:"expected_external_ids" nullable:"false"`
	Unanswerable        bool     `json:"unanswerable,omitempty"`
}

type GoldenSet struct {
	Collection  string        `json:"collection"`
	Name        string        `json:"name"`
	Description string        `json:"description"`
	Queries     []GoldenQuery `json:"queries" nullable:"false"`
	UpdatedAt   time.Time     `json:"updated_at"`
}

type EvalRun struct {
	ID            uuid.UUID  `json:"run_id"`
	Collection    string     `json:"collection"`
	GoldenSetName string     `json:"golden_set_name"`
	GenerationID  int64      `json:"generation_id"`
	ProfileName   string     `json:"profile_name"`
	Status        string     `json:"status"` // pending | running | completed | failed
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

type Service struct {
	Store  *db.Store
	Search *search.Engine
}

func NewService(store *db.Store, eng *search.Engine) *Service {
	return &Service{Store: store, Search: eng}
}

// RecordFeedback persists a deduplicated feedback event in PostgreSQL (durable, immune to ClickHouse TTL).
func (s *Service) RecordFeedback(ctx context.Context, in FeedbackInput) (bool, error) {
	if in.InteractionID == "" {
		in.InteractionID = uuid.NewString()
	}
	w := in.Weight
	if w == 0 {
		switch in.Action {
		case "save", "thumbs_up":
			w = 2.0
		case "read", "click":
			w = 1.0
		case "dismiss", "thumbs_down":
			w = -2.0
		case "skip":
			w = -0.3
		default:
			w = 0.0
		}
	}
	metaJSON, _ := json.Marshal(in.Metadata)
	if in.Metadata == nil {
		metaJSON = []byte("{}")
	}
	tag, err := s.Store.Pool.Exec(ctx, `
		INSERT INTO feedback_events (interaction_id, search_id, collection_id, record_external_id, issuer, subject, action, position, weight, metadata)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (interaction_id) DO NOTHING`,
		in.InteractionID, in.SearchID, in.CollectionID, in.RecordExternalID,
		in.Issuer, in.Subject, in.Action, in.Position, w, metaJSON)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

func (s *Service) UpsertGoldenSet(ctx context.Context, col *db.Collection, name, desc string, queries []GoldenQuery) (*GoldenSet, error) {
	if queries == nil {
		queries = []GoldenQuery{}
	}
	raw, err := json.Marshal(queries)
	if err != nil {
		return nil, err
	}
	var updated time.Time
	if err := s.Store.Pool.QueryRow(ctx, `
		INSERT INTO eval_golden_sets (collection_id, name, description, queries, updated_at)
		VALUES ($1, $2, $3, $4, now())
		ON CONFLICT (collection_id, name) DO UPDATE SET
			description = EXCLUDED.description,
			queries = EXCLUDED.queries,
			updated_at = now()
		RETURNING updated_at`,
		col.ID, name, desc, raw,
	).Scan(&updated); err != nil {
		return nil, err
	}
	return &GoldenSet{Collection: col.Name, Name: name, Description: desc, Queries: queries, UpdatedAt: updated}, nil
}

func (s *Service) GetGoldenSet(ctx context.Context, col *db.Collection, name string) (*GoldenSet, error) {
	var desc string
	var raw []byte
	var updated time.Time
	err := s.Store.Pool.QueryRow(ctx, `
		SELECT description, queries, updated_at FROM eval_golden_sets WHERE collection_id = $1 AND name = $2`,
		col.ID, name,
	).Scan(&desc, &raw, &updated)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var qs []GoldenQuery
	_ = json.Unmarshal(raw, &qs)
	if qs == nil {
		qs = []GoldenQuery{}
	}
	return &GoldenSet{Collection: col.Name, Name: name, Description: desc, Queries: qs, UpdatedAt: updated}, nil
}

// StartEvalRun creates an EvalRun record and queues a P2 background job (or executes synchronously when sync=true).
func (s *Service) StartEvalRun(ctx context.Context, col *db.Collection, goldenSetName, profileName string, generationID int64, runSync bool) (*EvalRun, error) {
	gs, err := s.GetGoldenSet(ctx, col, goldenSetName)
	if err != nil {
		return nil, err
	}
	if generationID <= 0 {
		generationID = col.ActiveGeneration
	}
	if profileName == "" {
		profileName = "default"
	}
	runID := uuid.New()
	if _, err := s.Store.Pool.Exec(ctx, `
		INSERT INTO eval_runs (id, collection_id, golden_set_name, generation_id, profile_name, status, query_count)
		VALUES ($1, $2, $3, $4, $5, 'pending', $6)`,
		runID, col.ID, goldenSetName, generationID, profileName, len(gs.Queries),
	); err != nil {
		return nil, err
	}

	if runSync {
		if err := s.ExecuteEvalRun(ctx, runID); err != nil {
			return nil, err
		}
		return s.GetEvalRun(ctx, col, runID)
	}

	payload, _ := json.Marshal(map[string]any{"run_id": runID.String()})
	if _, err := s.Store.Pool.Exec(ctx, `
		INSERT INTO jobs (priority, job_kind, dedupe_key, collection_id, generation_id, payload, status)
		VALUES (2, 'eval', $1, $2, $3, $4, 'pending')`,
		"eval:"+runID.String(), col.ID, generationID, payload,
	); err != nil {
		return nil, err
	}
	return s.GetEvalRun(ctx, col, runID)
}

func (s *Service) ExecuteEvalRun(ctx context.Context, runID uuid.UUID) error {
	var colID int
	var goldenName, profileName string
	var genID int64
	err := s.Store.Pool.QueryRow(ctx, `
		UPDATE eval_runs SET status = 'running' WHERE id = $1
		RETURNING collection_id, golden_set_name, profile_name, generation_id`,
		runID,
	).Scan(&colID, &goldenName, &profileName, &genID)
	if err != nil {
		return err
	}

	var colName string
	if err := s.Store.Pool.QueryRow(ctx, `SELECT name FROM collections WHERE id = $1`, colID).Scan(&colName); err != nil {
		return err
	}
	col, err := s.Store.GetCollection(ctx, colName)
	if err != nil {
		return err
	}
	col.ActiveGeneration = genID

	gs, err := s.GetGoldenSet(ctx, col, goldenName)
	if err != nil {
		_, _ = s.Store.Pool.Exec(ctx, `UPDATE eval_runs SET status='failed', error=$2, completed_at=now() WHERE id=$1`, runID, err.Error())
		return err
	}

	var r10Sum, r120Sum, ndcg10Sum, mrrSum float64
	zeroHits := 0
	answerable := 0
	var latMs []float64

	for _, gq := range gs.Queries {
		qStr := gq.Query
		t0 := time.Now()
		resp, err := s.Search.Search(ctx, col, search.Request{
			Profile:    profileName,
			Query:      &qStr,
			FilterExpr: gq.Filter,
			Limit:      100,
			View:       "ids_only",
		})
		latMs = append(latMs, float64(time.Since(t0).Microseconds())/1000.0)
		if err != nil {
			continue
		}
		if len(resp.Hits) == 0 {
			zeroHits++
		}
		if gq.Unanswerable || len(gq.ExpectedExternalIDs) == 0 {
			continue
		}
		answerable++

		expSet := make(map[string]bool, len(gq.ExpectedExternalIDs))
		for _, id := range gq.ExpectedExternalIDs {
			expSet[id] = true
		}

		// Deduplicate retrieved external_ids in rank order
		var ranked []string
		seen := map[string]bool{}
		for _, h := range resp.Hits {
			if !seen[h.RecordExternalID] {
				seen[h.RecordExternalID] = true
				ranked = append(ranked, h.RecordExternalID)
			}
		}

		r10Sum += recallAt(ranked, expSet, 10)
		r120Sum += recallAt(ranked, expSet, 120)
		ndcg10Sum += ndcgAt(ranked, expSet, 10)
		mrrSum += mrrOf(ranked, expSet)
	}

	var r10, r120, ndcg10, mrr, zhr, p50, p95 float64
	if answerable > 0 {
		r10 = r10Sum / float64(answerable)
		r120 = r120Sum / float64(answerable)
		ndcg10 = ndcg10Sum / float64(answerable)
		mrr = mrrSum / float64(answerable)
	}
	if len(gs.Queries) > 0 {
		zhr = float64(zeroHits) / float64(len(gs.Queries))
	}
	p50 = pctFloat(latMs, 50)
	p95 = pctFloat(latMs, 95)

	_, err = s.Store.Pool.Exec(ctx, `
		UPDATE eval_runs
		SET status = 'completed',
		    recall_at_10 = $2,
		    recall_at_120 = $3,
		    ndcg_at_10 = $4,
		    mrr = $5,
		    zero_hit_rate = $6,
		    p50_ms = $7,
		    p95_ms = $8,
		    completed_at = now()
		WHERE id = $1`,
		runID, r10, r120, ndcg10, mrr, zhr, p50, p95)
	return err
}

func (s *Service) GetEvalRun(ctx context.Context, col *db.Collection, runID uuid.UUID) (*EvalRun, error) {
	var r EvalRun
	r.Collection = col.Name
	err := s.Store.Pool.QueryRow(ctx, `
		SELECT id, golden_set_name, generation_id, profile_name, status, query_count,
		       recall_at_10, recall_at_120, ndcg_at_10, mrr, zero_hit_rate, p50_ms, p95_ms,
		       error, created_at, completed_at
		FROM eval_runs WHERE id = $1 AND collection_id = $2`,
		runID, col.ID,
	).Scan(
		&r.ID, &r.GoldenSetName, &r.GenerationID, &r.ProfileName, &r.Status, &r.QueryCount,
		&r.RecallAt10, &r.RecallAt120, &r.NDCGAt10, &r.MRR, &r.ZeroHitRate, &r.P50Ms, &r.P95Ms,
		&r.Error, &r.CreatedAt, &r.CompletedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	return &r, err
}

func (s *Service) ListEvalRuns(ctx context.Context, col *db.Collection, limit int) ([]EvalRun, error) {
	if limit <= 0 {
		limit = 20
	}
	rows, err := s.Store.Pool.Query(ctx, `
		SELECT id, golden_set_name, generation_id, profile_name, status, query_count,
		       recall_at_10, recall_at_120, ndcg_at_10, mrr, zero_hit_rate, p50_ms, p95_ms,
		       error, created_at, completed_at
		FROM eval_runs WHERE collection_id = $1 ORDER BY created_at DESC LIMIT $2`, col.ID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []EvalRun{}
	for rows.Next() {
		var r EvalRun
		r.Collection = col.Name
		if err := rows.Scan(
			&r.ID, &r.GoldenSetName, &r.GenerationID, &r.ProfileName, &r.Status, &r.QueryCount,
			&r.RecallAt10, &r.RecallAt120, &r.NDCGAt10, &r.MRR, &r.ZeroHitRate, &r.P50Ms, &r.P95Ms,
			&r.Error, &r.CreatedAt, &r.CompletedAt,
		); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func recallAt(ranked []string, exp map[string]bool, k int) float64 {
	if len(exp) == 0 {
		return 1.0
	}
	hits := 0
	for i := 0; i < len(ranked) && i < k; i++ {
		if exp[ranked[i]] {
			hits++
		}
	}
	return float64(hits) / float64(min(k, len(exp)))
}

func ndcgAt(ranked []string, exp map[string]bool, k int) float64 {
	dcg := 0.0
	for i := 0; i < len(ranked) && i < k; i++ {
		if exp[ranked[i]] {
			dcg += 1.0 / math.Log2(float64(i+2))
		}
	}
	idcg := 0.0
	ideal := min(k, len(exp))
	for i := range ideal {
		idcg += 1.0 / math.Log2(float64(i+2))
	}
	if idcg == 0 {
		return 0
	}
	return dcg / idcg
}

func mrrOf(ranked []string, exp map[string]bool) float64 {
	for i, id := range ranked {
		if exp[id] {
			return 1.0 / float64(i+1)
		}
	}
	return 0
}

func pctFloat(vals []float64, p float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	cp := slices.Clone(vals)
	sort.Float64s(cp)
	idx := int(math.Ceil(p/100.0*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}
