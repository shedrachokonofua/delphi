package analytics

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/metrics"
)

const (
	defaultBufferSize = 4096
	defaultBatchSize  = 128
	defaultFlushEvery = 2 * time.Second
	maxQueryTextLen   = 256
)

// QueryEvent captures one completed search execution for quality & zero-hit analytics.
type QueryEvent struct {
	SearchID       string
	CollectionID   int
	ProfileName    string
	QueryText      string
	Mode           string
	Outcome        string
	HitCount       int
	TopScore       *float64
	Degraded       bool
	DegradedReason string
	LatencyMs      int
	LexicalMs      int
	VectorMs       int
	JudgeMs        int
	ScopeHash      string
	HadFuzzyFilter bool
	CreatedAt      time.Time
}

// Recorder buffers search query events off the hot path and flushes them in batches to PostgreSQL.
// All methods are nil-safe.
type Recorder struct {
	store      *db.Store
	metrics    *metrics.Registry
	ch         chan QueryEvent
	batchSize  int
	flushEvery time.Duration

	closeOnce sync.Once
	flushCh   chan chan error
	stopCh    chan struct{}
	doneCh    chan struct{}
}

// NewRecorder creates and starts a background async batch recorder for search_query_logs.
func NewRecorder(store *db.Store, reg *metrics.Registry, bufSize int) *Recorder {
	if bufSize <= 0 {
		bufSize = defaultBufferSize
	}
	r := &Recorder{
		store:      store,
		metrics:    reg,
		ch:         make(chan QueryEvent, bufSize),
		batchSize:  defaultBatchSize,
		flushEvery: defaultFlushEvery,
		flushCh:    make(chan chan error),
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}
	go r.run()
	return r
}

// NormalizeQuery lowercases, collapses whitespace, and caps length for aggregation.
func NormalizeQuery(q string) string {
	s := strings.Join(strings.Fields(strings.ToLower(strings.TrimSpace(q))), " ")
	if len(s) > maxQueryTextLen {
		s = s[:maxQueryTextLen]
	}
	return s
}

// Record enqueues a QueryEvent without blocking the search hot path.
func (r *Recorder) Record(ev QueryEvent) {
	if r == nil {
		return
	}
	if len(ev.QueryText) > maxQueryTextLen {
		ev.QueryText = ev.QueryText[:maxQueryTextLen]
	}
	if ev.CreatedAt.IsZero() {
		ev.CreatedAt = time.Now().UTC()
	}
	select {
	case r.ch <- ev:
	default:
		r.metrics.IncAnalyticsDropped()
	}
}

func (r *Recorder) run() {
	defer close(r.doneCh)
	ticker := time.NewTicker(r.flushEvery)
	defer ticker.Stop()

	buf := make([]QueryEvent, 0, r.batchSize)
	flush := func(ctx context.Context) error {
		if len(buf) == 0 {
			return nil
		}
		err := r.writeBatch(ctx, buf)
		buf = buf[:0]
		return err
	}
	drain := func(ctx context.Context) error {
		var firstErr error
		for {
			select {
			case ev := <-r.ch:
				buf = append(buf, ev)
				if len(buf) >= r.batchSize {
					if err := flush(ctx); err != nil && firstErr == nil {
						firstErr = err
					}
				}
			default:
				if err := flush(ctx); err != nil && firstErr == nil {
					firstErr = err
				}
				return firstErr
			}
		}
	}

	for {
		select {
		case ev := <-r.ch:
			buf = append(buf, ev)
			if len(buf) >= r.batchSize {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = flush(ctx)
				cancel()
			}
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = flush(ctx)
			cancel()
		case reply := <-r.flushCh:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			reply <- drain(ctx)
			cancel()
		case <-r.stopCh:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = drain(ctx)
			cancel()
			return
		}
	}
}

// Flush synchronously drains both queued and in-flight buffered events into PostgreSQL.
func (r *Recorder) Flush(ctx context.Context) error {
	if r == nil {
		return nil
	}
	reply := make(chan error, 1)
	select {
	case r.flushCh <- reply:
		select {
		case err := <-reply:
			return err
		case <-ctx.Done():
			return ctx.Err()
		}
	case <-r.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops the background flusher and waits for pending events to drain.
func (r *Recorder) Close() {
	if r == nil {
		return
	}
	r.closeOnce.Do(func() {
		close(r.stopCh)
	})
	<-r.doneCh
}

func (r *Recorder) writeBatch(ctx context.Context, batch []QueryEvent) error {
	if r.store == nil || r.store.Pool == nil || len(batch) == 0 {
		return nil
	}
	rows := make([][]any, 0, len(batch))
	for _, ev := range batch {
		if ev.CollectionID <= 0 {
			continue
		}
		qnorm := NormalizeQuery(ev.QueryText)
		rows = append(rows, []any{
			ev.SearchID,
			ev.CollectionID,
			ev.ProfileName,
			ev.QueryText,
			qnorm,
			ev.Mode,
			ev.Outcome,
			ev.HitCount,
			ev.TopScore,
			ev.Degraded,
			ev.DegradedReason,
			ev.LatencyMs,
			ev.LexicalMs,
			ev.VectorMs,
			ev.JudgeMs,
			ev.ScopeHash,
			ev.HadFuzzyFilter,
			ev.CreatedAt,
		})
	}
	if len(rows) == 0 {
		return nil
	}
	_, err := r.store.Pool.CopyFrom(
		ctx,
		pgx.Identifier{"public", "search_query_logs"},
		[]string{
			"search_id", "collection_id", "profile_name", "query_text", "query_norm",
			"mode", "outcome", "hit_count", "top_score", "degraded", "degraded_reason",
			"latency_ms", "lexical_ms", "vector_ms", "judge_ms", "scope_hash",
			"had_fuzzy_filter", "created_at",
		},
		pgx.CopyFromRows(rows),
	)
	return err
}

// QueryOptions controls the aggregation window and top-N limits for GetAnalytics.
type QueryOptions struct {
	WindowHours       int
	Limit             int
	LowScoreThreshold float64
}

// Bucket aggregates counts and zero-hit / latency stats by a single dimension.
type Bucket struct {
	Key          string  `json:"key"`
	Count        int64   `json:"count"`
	ZeroHitCount int64   `json:"zero_hit_count"`
	AvgMs        float64 `json:"avg_ms"`
}

// QueryStat aggregates per-normalized-query volume, zero-hit rate, latency, and score.
type QueryStat struct {
	Query        string    `json:"query"`
	Count        int64     `json:"count"`
	ZeroHitCount int64     `json:"zero_hit_count"`
	AvgLatencyMs float64   `json:"avg_latency_ms"`
	AvgTopScore  *float64  `json:"avg_top_score,omitempty"`
	LastSeen     time.Time `json:"last_seen"`
}

// FeedbackSummary summarizes human and agent utility signals in the analytics window.
type FeedbackSummary struct {
	Impressions  int64 `json:"impressions"`
	Clicks       int64 `json:"clicks"`
	Cites        int64 `json:"cites"`
	ContextOpens int64 `json:"context_opens"`
	ThumbsUp     int64 `json:"thumbs_up"`
	ThumbsDown   int64 `json:"thumbs_down"`
}

// Report contains search quality, latency, zero-hit, and feedback analytics for one collection.
type Report struct {
	Collection         string          `json:"collection"`
	WindowHours        int             `json:"window_hours"`
	TotalSearches      int64           `json:"total_searches"`
	ZeroHitCount       int64           `json:"zero_hit_count"`
	ZeroHitRate        float64         `json:"zero_hit_rate"`
	DegradedCount      int64           `json:"degraded_count"`
	DegradedRate       float64         `json:"degraded_rate"`
	FuzzyFilterCount   int64           `json:"fuzzy_filter_count"`
	FuzzyFilterRate    float64         `json:"fuzzy_filter_rate"`
	AvgHitCount        float64         `json:"avg_hit_count"`
	P50Ms              float64         `json:"p50_ms"`
	P95Ms              float64         `json:"p95_ms"`
	P99Ms              float64         `json:"p99_ms"`
	ByMode             []Bucket        `json:"by_mode" nullable:"false"`
	ByOutcome          []Bucket        `json:"by_outcome" nullable:"false"`
	ByProfile          []Bucket        `json:"by_profile" nullable:"false"`
	TopZeroHitQueries  []QueryStat     `json:"top_zero_hit_queries" nullable:"false"`
	TopLowScoreQueries []QueryStat     `json:"top_low_score_queries" nullable:"false"`
	TopQueries         []QueryStat     `json:"top_queries" nullable:"false"`
	Feedback           FeedbackSummary `json:"feedback"`
}

// Service computes collection-scoped search quality analytics from search_query_logs and feedback_events.
type Service struct {
	Store *db.Store
}

func NewService(store *db.Store) *Service {
	return &Service{Store: store}
}

// GetAnalytics aggregates search quality and zero-hit analytics over the trailing WindowHours.
func (s *Service) GetAnalytics(ctx context.Context, col *db.Collection, opts QueryOptions) (*Report, error) {
	if opts.WindowHours <= 0 {
		opts.WindowHours = 168 // 7 days
	}
	if opts.WindowHours > 2160 {
		opts.WindowHours = 2160 // 90 days
	}
	if opts.Limit <= 0 {
		opts.Limit = 20
	}
	if opts.Limit > 100 {
		opts.Limit = 100
	}
	if opts.LowScoreThreshold <= 0 {
		opts.LowScoreThreshold = 0.015
	}
	since := time.Now().UTC().Add(-time.Duration(opts.WindowHours) * time.Hour)

	rep := &Report{
		Collection:         col.Name,
		WindowHours:        opts.WindowHours,
		ByMode:             []Bucket{},
		ByOutcome:          []Bucket{},
		ByProfile:          []Bucket{},
		TopZeroHitQueries:  []QueryStat{},
		TopLowScoreQueries: []QueryStat{},
		TopQueries:         []QueryStat{},
	}

	// 1. Headline summary & latency percentiles
	if err := s.Store.Pool.QueryRow(ctx, `
		SELECT
			count(*)::bigint,
			count(*) FILTER (WHERE hit_count = 0)::bigint,
			count(*) FILTER (WHERE degraded)::bigint,
			count(*) FILTER (WHERE had_fuzzy_filter)::bigint,
			COALESCE(avg(hit_count), 0),
			COALESCE(percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_ms), 0),
			COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms), 0),
			COALESCE(percentile_cont(0.99) WITHIN GROUP (ORDER BY latency_ms), 0)
		FROM public.search_query_logs
		WHERE collection_id = $1 AND created_at >= $2`,
		col.ID, since,
	).Scan(
		&rep.TotalSearches, &rep.ZeroHitCount, &rep.DegradedCount, &rep.FuzzyFilterCount,
		&rep.AvgHitCount, &rep.P50Ms, &rep.P95Ms, &rep.P99Ms,
	); err != nil {
		return nil, fmt.Errorf("analytics summary: %w", err)
	}
	if rep.TotalSearches > 0 {
		rep.ZeroHitRate = float64(rep.ZeroHitCount) / float64(rep.TotalSearches)
		rep.DegradedRate = float64(rep.DegradedCount) / float64(rep.TotalSearches)
		rep.FuzzyFilterRate = float64(rep.FuzzyFilterCount) / float64(rep.TotalSearches)
	}

	// 2. Dimension breakdowns (mode, outcome, profile)
	var err error
	if rep.ByMode, err = s.queryBuckets(ctx, col.ID, since, "mode"); err != nil {
		return nil, err
	}
	if rep.ByOutcome, err = s.queryBuckets(ctx, col.ID, since, "outcome"); err != nil {
		return nil, err
	}
	if rep.ByProfile, err = s.queryBuckets(ctx, col.ID, since, "profile_name"); err != nil {
		return nil, err
	}

	// 3. Top zero-hit, low-score, and overall queries
	if rep.TopZeroHitQueries, err = s.queryTop(ctx, `
		SELECT query_norm, count(*)::bigint, count(*)::bigint, COALESCE(avg(latency_ms),0), avg(top_score), max(created_at)
		FROM public.search_query_logs
		WHERE collection_id = $1 AND created_at >= $2 AND hit_count = 0 AND query_norm <> ''
		GROUP BY query_norm
		ORDER BY count(*) DESC, max(created_at) DESC
		LIMIT $3`, col.ID, since, opts.Limit); err != nil {
		return nil, err
	}
	if rep.TopLowScoreQueries, err = s.queryTop(ctx, `
		SELECT query_norm, count(*)::bigint, count(*) FILTER (WHERE hit_count = 0)::bigint, COALESCE(avg(latency_ms),0), avg(top_score), max(created_at)
		FROM public.search_query_logs
		WHERE collection_id = $1 AND created_at >= $2 AND hit_count > 0 AND top_score IS NOT NULL AND top_score < $4 AND query_norm <> ''
		GROUP BY query_norm
		ORDER BY avg(top_score) ASC, count(*) DESC
		LIMIT $3`, col.ID, since, opts.Limit, opts.LowScoreThreshold); err != nil {
		return nil, err
	}
	if rep.TopQueries, err = s.queryTop(ctx, `
		SELECT query_norm, count(*)::bigint, count(*) FILTER (WHERE hit_count = 0)::bigint, COALESCE(avg(latency_ms),0), avg(top_score), max(created_at)
		FROM public.search_query_logs
		WHERE collection_id = $1 AND created_at >= $2 AND query_norm <> ''
		GROUP BY query_norm
		ORDER BY count(*) DESC, max(created_at) DESC
		LIMIT $3`, col.ID, since, opts.Limit); err != nil {
		return nil, err
	}

	// 4. Feedback summary in the same window (human + agent utility signals)
	_ = s.Store.Pool.QueryRow(ctx, `
		SELECT
			count(*) FILTER (WHERE action = 'impression')::bigint,
			count(*) FILTER (WHERE action = 'click')::bigint,
			count(*) FILTER (WHERE action = 'cite')::bigint,
			count(*) FILTER (WHERE action = 'context_open')::bigint,
			count(*) FILTER (WHERE action = 'thumbs_up')::bigint,
			count(*) FILTER (WHERE action = 'thumbs_down')::bigint
		FROM public.feedback_events
		WHERE collection_id = $1 AND created_at >= $2`,
		col.ID, since,
	).Scan(
		&rep.Feedback.Impressions,
		&rep.Feedback.Clicks,
		&rep.Feedback.Cites,
		&rep.Feedback.ContextOpens,
		&rep.Feedback.ThumbsUp,
		&rep.Feedback.ThumbsDown,
	)

	return rep, nil
}

func (s *Service) queryBuckets(ctx context.Context, colID int, since time.Time, colExpr string) ([]Bucket, error) {
	// colExpr is strictly internal allowlisted column name (mode | outcome | profile_name).
	switch colExpr {
	case "mode", "outcome", "profile_name":
	default:
		return nil, fmt.Errorf("invalid bucket column %q", colExpr)
	}
	rows, err := s.Store.Pool.Query(ctx, fmt.Sprintf(`
		SELECT %s, count(*)::bigint, count(*) FILTER (WHERE hit_count = 0)::bigint, COALESCE(avg(latency_ms), 0)
		FROM public.search_query_logs
		WHERE collection_id = $1 AND created_at >= $2
		GROUP BY %s
		ORDER BY count(*) DESC, %s ASC`, colExpr, colExpr, colExpr),
		colID, since,
	)
	if err != nil {
		return nil, fmt.Errorf("analytics buckets %s: %w", colExpr, err)
	}
	defer rows.Close()
	out := []Bucket{}
	for rows.Next() {
		var b Bucket
		if err := rows.Scan(&b.Key, &b.Count, &b.ZeroHitCount, &b.AvgMs); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

func (s *Service) queryTop(ctx context.Context, sql string, args ...any) ([]QueryStat, error) {
	rows, err := s.Store.Pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("analytics top queries: %w", err)
	}
	defer rows.Close()
	out := []QueryStat{}
	for rows.Next() {
		var qs QueryStat
		if err := rows.Scan(&qs.Query, &qs.Count, &qs.ZeroHitCount, &qs.AvgLatencyMs, &qs.AvgTopScore, &qs.LastSeen); err != nil {
			return nil, err
		}
		out = append(out, qs)
	}
	return out, rows.Err()
}

// PurgeBefore deletes search_query_logs rows older than cutoff for bounded storage retention.
func (s *Service) PurgeBefore(ctx context.Context, cutoff time.Time) (int64, error) {
	tag, err := s.Store.Pool.Exec(ctx, `DELETE FROM public.search_query_logs WHERE created_at < $1`, cutoff)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
