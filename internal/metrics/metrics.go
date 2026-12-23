package metrics

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shedrachokonofua/delphi/internal/db"
)

const (
	// ExpositionContentType is Prometheus text exposition format 0.0.4.
	ExpositionContentType = "text/plain; version=0.0.4; charset=utf-8"

	defaultDBCacheTTL  = 15 * time.Second
	maxProfileLabelCap = 32
)

var (
	defaultDurationBuckets = []float64{0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	judgeDurationBuckets   = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
	fuzzyCandidateBuckets  = []float64{0, 1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000}
	ingestLagBuckets       = []float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300}
	fuzzySimBuckets        = []float64{0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9, 0.95, 1.0}

	knownJobKinds    = []string{"embed", "tag", "eval", "reindex_fields"}
	knownJobStatuses = []string{"pending", "processing", "failed"}
)

// PoolStat captures pgxpool connection gauge values without coupling tests to pgxpool.Stat.
type PoolStat struct {
	Acquired int32
	Idle     int32
	Total    int32
	Max      int32
}

// DBStatsSource supplies cached PostgreSQL counts and live pgxpool connection stats on scrape.
type DBStatsSource interface {
	QueryDBCounts(ctx context.Context) (collections int64, jobs map[string]map[string]int64, err error)
	PoolStats() (rw *PoolStat, ro *PoolStat)
}

type storeStatsSource struct {
	store *db.Store
}

// NewStoreStatsSource wraps a *db.Store for Prometheus scrape-time DB gauges.
func NewStoreStatsSource(store *db.Store) DBStatsSource {
	if store == nil {
		return nil
	}
	return &storeStatsSource{store: store}
}

func (s *storeStatsSource) QueryDBCounts(ctx context.Context) (int64, map[string]map[string]int64, error) {
	if s == nil || s.store == nil || s.store.Pool == nil {
		return 0, nil, fmt.Errorf("store not initialized")
	}
	qCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	var cols int64
	if err := s.store.Pool.QueryRow(qCtx, `SELECT count(*) FROM collections`).Scan(&cols); err != nil {
		return 0, nil, err
	}

	jobs := make(map[string]map[string]int64, len(knownJobKinds))
	for _, k := range knownJobKinds {
		jobs[k] = make(map[string]int64, len(knownJobStatuses))
		for _, st := range knownJobStatuses {
			jobs[k][st] = 0
		}
	}

	rows, err := s.store.Pool.Query(qCtx, `SELECT job_kind, status, count(*) FROM jobs GROUP BY job_kind, status`)
	if err != nil {
		return cols, jobs, err
	}
	defer rows.Close()
	for rows.Next() {
		var kind, status string
		var cnt int64
		if err := rows.Scan(&kind, &status, &cnt); err != nil {
			return cols, jobs, err
		}
		if _, ok := jobs[kind]; !ok {
			kind = "other"
			if _, exists := jobs[kind]; !exists {
				jobs[kind] = map[string]int64{}
			}
		}
		jobs[kind][status] += cnt
	}
	return cols, jobs, rows.Err()
}

func (s *storeStatsSource) PoolStats() (*PoolStat, *PoolStat) {
	if s == nil || s.store == nil {
		return nil, nil
	}
	return poolStatFromPGX(s.store.Pool), poolStatFromPGX(s.store.DedicatedReadOnlyPool())
}

func poolStatFromPGX(pool *pgxpool.Pool) *PoolStat {
	if pool == nil {
		return nil
	}
	st := pool.Stat()
	return &PoolStat{
		Acquired: st.AcquiredConns(),
		Idle:     st.IdleConns(),
		Total:    st.TotalConns(),
		Max:      st.MaxConns(),
	}
}

type histogramSeries struct {
	buckets []uint64 // cumulative per upper bound in parent histogram's bounds slice
	count   uint64
	sum     float64
}

type counterVec struct {
	name       string
	help       string
	labelNames []string
	mu         sync.RWMutex
	values     map[string]uint64
	labelsByK  map[string][]string
}

func newCounterVec(name, help string, labelNames ...string) *counterVec {
	return &counterVec{
		name:       name,
		help:       help,
		labelNames: labelNames,
		values:     make(map[string]uint64),
		labelsByK:  make(map[string][]string),
	}
}

func (c *counterVec) inc(labelValues ...string) { c.add(1, labelValues...) }

func (c *counterVec) add(n uint64, labelValues ...string) {
	if len(labelValues) != len(c.labelNames) {
		return
	}
	key := strings.Join(labelValues, "\x00")
	c.mu.Lock()
	c.values[key] += n
	if _, ok := c.labelsByK[key]; !ok {
		cp := make([]string, len(labelValues))
		copy(cp, labelValues)
		c.labelsByK[key] = cp
	}
	c.mu.Unlock()
}

func (c *counterVec) writePrometheus(buf *bytes.Buffer) {
	c.mu.RLock()
	keys := make([]string, 0, len(c.values))
	for k := range c.values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	type entry struct {
		labels []string
		val    uint64
	}
	entries := make([]entry, 0, len(keys))
	for _, k := range keys {
		entries = append(entries, entry{labels: c.labelsByK[k], val: c.values[k]})
	}
	c.mu.RUnlock()

	writeHeader(buf, c.name, c.help, "counter")
	for _, e := range entries {
		buf.WriteString(c.name)
		writeLabels(buf, c.labelNames, e.labels)
		buf.WriteByte(' ')
		buf.WriteString(strconv.FormatUint(e.val, 10))
		buf.WriteByte('\n')
	}
}

type histogramVec struct {
	name       string
	help       string
	labelNames []string
	bounds     []float64
	mu         sync.RWMutex
	series     map[string]*histogramSeries
	labelsByK  map[string][]string
}

func newHistogramVec(name, help string, bounds []float64, labelNames ...string) *histogramVec {
	cp := make([]float64, len(bounds))
	copy(cp, bounds)
	return &histogramVec{
		name:       name,
		help:       help,
		labelNames: labelNames,
		bounds:     cp,
		series:     make(map[string]*histogramSeries),
		labelsByK:  make(map[string][]string),
	}
}

func (h *histogramVec) observe(v float64, labelValues ...string) {
	if len(labelValues) != len(h.labelNames) || math.IsNaN(v) || math.IsInf(v, 0) {
		return
	}
	if v < 0 {
		v = 0
	}
	key := strings.Join(labelValues, "\x00")
	h.mu.Lock()
	s := h.series[key]
	if s == nil {
		s = &histogramSeries{buckets: make([]uint64, len(h.bounds))}
		h.series[key] = s
		cp := make([]string, len(labelValues))
		copy(cp, labelValues)
		h.labelsByK[key] = cp
	}
	for i, b := range h.bounds {
		if v <= b {
			s.buckets[i]++
		}
	}
	s.count++
	s.sum += v
	h.mu.Unlock()
}

func (h *histogramVec) writePrometheus(buf *bytes.Buffer) {
	h.mu.RLock()
	keys := make([]string, 0, len(h.series))
	for k := range h.series {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	type snap struct {
		labels  []string
		buckets []uint64
		count   uint64
		sum     float64
	}
	snaps := make([]snap, 0, len(keys))
	for _, k := range keys {
		s := h.series[k]
		bcp := make([]uint64, len(s.buckets))
		copy(bcp, s.buckets)
		snaps = append(snaps, snap{
			labels:  h.labelsByK[k],
			buckets: bcp,
			count:   s.count,
			sum:     s.sum,
		})
	}
	h.mu.RUnlock()

	writeHeader(buf, h.name, h.help, "histogram")
	bucketLabelNames := append(append([]string(nil), h.labelNames...), "le")
	for _, s := range snaps {
		for i, b := range h.bounds {
			lbls := append(append([]string(nil), s.labels...), strconv.FormatFloat(b, 'g', -1, 64))
			buf.WriteString(h.name)
			buf.WriteString("_bucket")
			writeLabels(buf, bucketLabelNames, lbls)
			buf.WriteByte(' ')
			buf.WriteString(strconv.FormatUint(s.buckets[i], 10))
			buf.WriteByte('\n')
		}
		infLbls := append(append([]string(nil), s.labels...), "+Inf")
		buf.WriteString(h.name)
		buf.WriteString("_bucket")
		writeLabels(buf, bucketLabelNames, infLbls)
		buf.WriteByte(' ')
		buf.WriteString(strconv.FormatUint(s.count, 10))
		buf.WriteByte('\n')

		buf.WriteString(h.name)
		buf.WriteString("_sum")
		writeLabels(buf, h.labelNames, s.labels)
		buf.WriteByte(' ')
		buf.WriteString(strconv.FormatFloat(s.sum, 'g', -1, 64))
		buf.WriteByte('\n')

		buf.WriteString(h.name)
		buf.WriteString("_count")
		writeLabels(buf, h.labelNames, s.labels)
		buf.WriteByte(' ')
		buf.WriteString(strconv.FormatUint(s.count, 10))
		buf.WriteByte('\n')
	}
}

// Registry is a zero-dependency Prometheus exposition registry for Delphi.
// Every Observe/Inc method is safe to call on a nil *Registry.
type Registry struct {
	httpRequests   *counterVec
	httpDuration   *histogramVec
	searchRequests *counterVec
	searchDuration *histogramVec
	searchCache    *counterVec
	judgeCalls     *counterVec
	judgeDuration  *histogramVec
	sqlQueries      *counterVec
	sqlDuration     *histogramVec
	sqlROFallback   atomic.Uint64
	workerJobs      *counterVec
	embeddings      *counterVec
	fuzzyRequests   *counterVec
	fuzzyDuration   *histogramVec
	fuzzyCandidates *histogramVec
	fuzzyTopSim     *histogramVec
	natsIngest      *counterVec
	natsIngestLag   *histogramVec
	natsDLQ         *counterVec
	reconcileItems           *counterVec
	ttlSweptRecords          *counterVec
	contextPackDuration      *histogramVec
	contextPackDedupedChunks atomic.Uint64
	analyticsDropped         atomic.Uint64

	labelMu    sync.RWMutex
	knownLabel map[string]map[string]struct{}

	profileMu    sync.RWMutex
	knownProfile map[string]struct{}

	dbSource   DBStatsSource
	dbCacheTTL time.Duration
	dbCacheMu  sync.Mutex
	dbCacheAt  time.Time
	dbCacheOK  bool
	dbCols     int64
	dbJobs     map[string]map[string]int64
}

// NewRegistry creates a new Prometheus metrics Registry backed by an optional DBStatsSource.
func NewRegistry(src DBStatsSource) *Registry {
	return &Registry{
		httpRequests: newCounterVec(
			"delphi_http_requests_total",
			"Total HTTP requests served by Delphi grouped by method, normalized route, and status class.",
			"method", "route", "status_class",
		),
		httpDuration: newHistogramVec(
			"delphi_http_request_duration_seconds",
			"HTTP request latency in seconds grouped by method and normalized route.",
			defaultDurationBuckets,
			"method", "route",
		),
		searchRequests: newCounterVec(
			"delphi_search_requests_total",
			"Total search requests grouped by profile, reranked flag, and status.",
			"profile", "reranked", "status",
		),
		searchDuration: newHistogramVec(
			"delphi_search_duration_seconds",
			"Search execution latency in seconds grouped by profile.",
			defaultDurationBuckets,
			"profile",
		),
		searchCache: newCounterVec(
			"delphi_search_cache_total",
			"Search cache lookups grouped by cache name and result.",
			"cache", "result",
		),
		judgeCalls: newCounterVec(
			"delphi_judge_calls_total",
			"Pluggable judge calls grouped by judge provider and status.",
			"judge", "status",
		),
		judgeDuration: newHistogramVec(
			"delphi_judge_duration_seconds",
			"Pluggable judge call latency in seconds grouped by judge provider.",
			judgeDurationBuckets,
			"judge",
		),
		sqlQueries: newCounterVec(
			"delphi_sql_queries_total",
			"Safe analytical SQL executions grouped by mode (single/cross) and status.",
			"mode", "status",
		),
		sqlDuration: newHistogramVec(
			"delphi_sql_duration_seconds",
			"Safe analytical SQL execution latency in seconds grouped by mode.",
			defaultDurationBuckets,
			"mode",
		),
		workerJobs: newCounterVec(
			"delphi_worker_jobs_total",
			"Background worker job completions grouped by kind and status.",
			"kind", "status",
		),
		embeddings: newCounterVec(
			"delphi_embeddings_total",
			"Passage embeddings stored by the worker, computed by the model or reused from identical text.",
			"source",
		),
		fuzzyRequests: newCounterVec(
			"delphi_fuzzy_requests_total",
			"Field-scoped fuzzy lexical matching requests grouped by op, match_mode, fallback, and outcome.",
			"op", "match_mode", "fallback", "outcome",
		),
		fuzzyDuration: newHistogramVec(
			"delphi_fuzzy_duration_seconds",
			"Field-scoped fuzzy matching execution latency in seconds grouped by op and match_mode.",
			defaultDurationBuckets,
			"op", "match_mode",
		),
		fuzzyCandidates: newHistogramVec(
			"delphi_fuzzy_candidates",
			"Bounded candidate counts evaluated per field-scoped fuzzy match grouped by op.",
			fuzzyCandidateBuckets,
			"op",
		),
		fuzzyTopSim: newHistogramVec(
			"delphi_fuzzy_top_similarity",
			"Top match similarity score (0..1) observed per field-scoped fuzzy match grouped by op.",
			fuzzySimBuckets,
			"op",
		),
		natsIngest: newCounterVec(
			"delphi_nats_ingest_messages_total",
			"JetStream ingest/control messages handled, grouped by stream, collection, producer source (Delphi-Source header), op, and outcome (ack|retry|dlq).",
			"stream", "collection", "source", "op", "outcome",
		),
		natsIngestLag: newHistogramVec(
			"delphi_nats_ingest_lag_seconds",
			"Producer-to-applied lag in seconds: Delphi-Produced-At header (else JetStream publish time) to successful apply, grouped by collection and source.",
			ingestLagBuckets,
			"collection", "source",
		),
		natsDLQ: newCounterVec(
			"delphi_nats_dlq_total",
			"Total JetStream ingest/control messages routed to the DLQ grouped by stream, collection, and op.",
			"stream", "collection", "op",
		),
		reconcileItems: newCounterVec(
			"delphi_reconcile_items_total",
			"Fenced (pg_delphi) reconcile outcomes grouped by collection and kind (checked|repaired|orphaned).",
			"collection", "kind",
		),
		ttlSweptRecords: newCounterVec(
			"delphi_ttl_swept_records_total",
			"Total expired records soft-deleted by the valid_until background TTL sweeper grouped by collection.",
			"collection",
		),
		contextPackDuration: newHistogramVec(
			"delphi_context_pack_duration_seconds",
			"Batch context packing latency in seconds.",
			defaultDurationBuckets,
			"status",
		),
		knownLabel:   make(map[string]map[string]struct{}),
		knownProfile: make(map[string]struct{}),
		dbSource:     src,
		dbCacheTTL:   defaultDBCacheTTL,
	}
}

func (r *Registry) normalizeProfile(profile string) string {
	profile = strings.TrimSpace(profile)
	if profile == "" {
		return "default"
	}
	r.profileMu.RLock()
	_, ok := r.knownProfile[profile]
	n := len(r.knownProfile)
	r.profileMu.RUnlock()
	if ok {
		return profile
	}
	if n >= maxProfileLabelCap {
		return "other"
	}
	r.profileMu.Lock()
	defer r.profileMu.Unlock()
	if _, ok := r.knownProfile[profile]; ok {
		return profile
	}
	if len(r.knownProfile) >= maxProfileLabelCap {
		return "other"
	}
	r.knownProfile[profile] = struct{}{}
	return profile
}

// capLabel bounds label cardinality per dimension (collections, sources) to maxProfileLabelCap
// distinct values; the rest collapse into "other".
func (r *Registry) capLabel(dim, v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return "unknown"
	}
	r.labelMu.RLock()
	known := r.knownLabel[dim]
	_, ok := known[v]
	n := len(known)
	r.labelMu.RUnlock()
	if ok {
		return v
	}
	if n >= maxProfileLabelCap*2 {
		return "other"
	}
	r.labelMu.Lock()
	defer r.labelMu.Unlock()
	if r.knownLabel[dim] == nil {
		r.knownLabel[dim] = make(map[string]struct{})
	}
	if _, ok := r.knownLabel[dim][v]; ok {
		return v
	}
	if len(r.knownLabel[dim]) >= maxProfileLabelCap*2 {
		return "other"
	}
	r.knownLabel[dim][v] = struct{}{}
	return v
}

// ObserveNATSIngest records one JetStream ingest/control message outcome and, when lag > 0 on ack,
// its producer-to-applied lag.
func (r *Registry) ObserveNATSIngest(stream, collection, source, op, outcome string, lag time.Duration) {
	if r == nil {
		return
	}
	col := r.capLabel("collection", collection)
	src := r.capLabel("source", source)
	r.natsIngest.inc(stream, col, src, op, outcome)
	if outcome == "dlq" {
		r.natsDLQ.inc(stream, col, op)
	}
	if outcome == "ack" && lag > 0 {
		r.natsIngestLag.observe(lag.Seconds(), col, src)
	}
}

// AddTTLSwept records expired records tombstoned by the valid_until TTL sweeper.
func (r *Registry) AddTTLSwept(collection string, n int) {
	if r == nil || n <= 0 {
		return
	}
	col := r.capLabel("collection", collection)
	r.ttlSweptRecords.add(uint64(n), col)
}

// AddReconcileItems records fenced reconcile counts (checked | repaired | orphaned).
func (r *Registry) AddReconcileItems(collection, kind string, n int) {
	if r == nil || n <= 0 {
		return
	}
	col := r.capLabel("collection", collection)
	r.reconcileItems.add(uint64(n), col, kind)
}

// ObserveHTTP records one HTTP request's count and duration.
func (r *Registry) ObserveHTTP(method, path string, statusCode int, dur time.Duration) {
	if r == nil {
		return
	}
	m := NormalizeMethod(method)
	route := NormalizeRoute(path)
	cls := StatusClass(statusCode)
	r.httpRequests.inc(m, route, cls)
	r.httpDuration.observe(dur.Seconds(), m, route)
}

// ObserveSearch records one search execution's outcome and duration.
func (r *Registry) ObserveSearch(profile string, reranked bool, status string, dur time.Duration) {
	if r == nil {
		return
	}
	p := r.normalizeProfile(profile)
	rr := "false"
	if reranked {
		rr = "true"
	}
	switch status {
	case "ok", "degraded", "error":
	default:
		status = "ok"
	}
	r.searchRequests.inc(p, rr, status)
	r.searchDuration.observe(dur.Seconds(), p)
}

// IncSearchCache records one search cache hit or miss (`embed` or `route`).
func (r *Registry) IncSearchCache(cache string, hit bool) {
	if hit {
		r.IncSearchCacheTier(cache, "hit")
		return
	}
	r.IncSearchCacheTier(cache, "miss")
}

// IncSearchCacheTier records a search cache lookup outcome (`hit`, `l2_hit`, or `miss`).
func (r *Registry) IncSearchCacheTier(cache, result string) {
	if r == nil {
		return
	}
	switch cache {
	case "embed", "route":
	default:
		cache = "other"
	}
	switch result {
	case "hit", "l2_hit", "miss":
	default:
		result = "miss"
	}
	r.searchCache.inc(cache, result)
}

// ObserveJudge records one judge invocation's outcome and duration.
func (r *Registry) ObserveJudge(judgeName, status string, dur time.Duration) {
	if r == nil {
		return
	}
	if judgeName == "" {
		judgeName = "unknown"
	}
	switch status {
	case "ok", "timeout", "error":
	default:
		status = "error"
	}
	r.judgeCalls.inc(judgeName, status)
	r.judgeDuration.observe(dur.Seconds(), judgeName)
}

// ObserveSQL records one analytical SQL query execution (`single` or `cross`).
func (r *Registry) ObserveSQL(mode, status string, dur time.Duration) {
	if r == nil {
		return
	}
	if mode != "single" && mode != "cross" {
		mode = "single"
	}
	switch status {
	case "ok", "rejected", "error":
	default:
		status = "error"
	}
	r.sqlQueries.inc(mode, status)
	r.sqlDuration.observe(dur.Seconds(), mode)
}

// IncSQLROFallback records a transparent fallback from the dedicated read-only standby pool
// to a READ ONLY transaction on the primary pool.
func (r *Registry) IncSQLROFallback() {
	if r == nil {
		return
	}
	r.sqlROFallback.Add(1)
}

// SQLROFallbackCount returns the current fallback counter value (useful for tests).
func (r *Registry) SQLROFallbackCount() uint64 {
	if r == nil {
		return 0
	}
	return r.sqlROFallback.Load()
}

// IncWorkerJob records one background worker job completion (`embed`, `tag`, `eval`, `reindex_fields`).
func (r *Registry) IncWorkerJob(kind, status string) {
	if r == nil {
		return
	}
	switch kind {
	case "embed", "tag", "eval", "reindex_fields":
	default:
		kind = "other"
	}
	if status != "ok" && status != "error" {
		status = "error"
	}
	r.workerJobs.inc(kind, status)
}

// AddEmbeddings counts the passage embeddings of one batch.
func (r *Registry) AddEmbeddings(computed, reused int) {
	if r == nil {
		return
	}
	r.embeddings.add(uint64(computed), "model")
	r.embeddings.add(uint64(reused), "reused")
}

// ObserveContextPack records batch context packing latency and deduplicated chunk savings.
func (r *Registry) ObserveContextPack(status string, dedupedChunks int, dur time.Duration) {
	if r == nil {
		return
	}
	if status != "ok" && status != "error" {
		status = "error"
	}
	r.contextPackDuration.observe(dur.Seconds(), status)
	if dedupedChunks > 0 {
		r.contextPackDedupedChunks.Add(uint64(dedupedChunks))
	}
}

// IncAnalyticsDropped records a search analytics log event dropped due to a saturated async buffer.
func (r *Registry) IncAnalyticsDropped() {
	if r == nil {
		return
	}
	r.analyticsDropped.Add(1)
}

// ObserveFuzzy records latency, candidate count, match quality, and fallback behavior for field-scoped fuzzy matching.
func (r *Registry) ObserveFuzzy(op, matchMode, fallback, outcome string, candidates int, topSim float64, dur time.Duration) {
	if r == nil {
		return
	}
	switch op {
	case "filter", "match", "sql":
	default:
		op = "other"
	}
	switch matchMode {
	case "auto", "exact", "prefix", "substring", "trigram":
	default:
		matchMode = "auto"
	}
	if fallback == "" {
		fallback = "none"
	}
	switch outcome {
	case "hit", "empty", "error":
	default:
		outcome = "hit"
	}
	r.fuzzyRequests.inc(op, matchMode, fallback, outcome)
	r.fuzzyDuration.observe(dur.Seconds(), op, matchMode)
	r.fuzzyCandidates.observe(float64(candidates), op)
	if topSim > 0 {
		r.fuzzyTopSim.observe(topSim, op)
	}
}

// Render emits all metrics in Prometheus text exposition format 0.0.4.
func (r *Registry) Render(ctx context.Context) []byte {
	var buf bytes.Buffer
	buf.Grow(4096)

	writeHeader(&buf, "delphi_up", "Delphi process liveness indicator (1 = up).", "gauge")
	buf.WriteString("delphi_up 1\n")

	r.httpRequests.writePrometheus(&buf)
	r.httpDuration.writePrometheus(&buf)
	r.searchRequests.writePrometheus(&buf)
	r.searchDuration.writePrometheus(&buf)
	r.searchCache.writePrometheus(&buf)
	r.judgeCalls.writePrometheus(&buf)
	r.judgeDuration.writePrometheus(&buf)
	r.sqlQueries.writePrometheus(&buf)
	r.sqlDuration.writePrometheus(&buf)

	writeHeader(&buf, "delphi_sql_ro_fallback_total", "Total analytical SQL queries that fell back from the read-only standby pool to a primary READ ONLY transaction.", "counter")
	buf.WriteString("delphi_sql_ro_fallback_total ")
	buf.WriteString(strconv.FormatUint(r.sqlROFallback.Load(), 10))
	buf.WriteByte('\n')

	r.workerJobs.writePrometheus(&buf)
	r.embeddings.writePrometheus(&buf)
	r.fuzzyRequests.writePrometheus(&buf)
	r.fuzzyDuration.writePrometheus(&buf)
	r.fuzzyCandidates.writePrometheus(&buf)
	r.fuzzyTopSim.writePrometheus(&buf)
	r.natsIngest.writePrometheus(&buf)
	r.natsIngestLag.writePrometheus(&buf)
	r.natsDLQ.writePrometheus(&buf)
	r.reconcileItems.writePrometheus(&buf)
	r.ttlSweptRecords.writePrometheus(&buf)
	r.contextPackDuration.writePrometheus(&buf)

	writeHeader(&buf, "delphi_context_pack_deduped_chunks_total", "Total overlapping chunks deduplicated by batch context packing.", "counter")
	buf.WriteString("delphi_context_pack_deduped_chunks_total ")
	buf.WriteString(strconv.FormatUint(r.contextPackDedupedChunks.Load(), 10))
	buf.WriteByte('\n')

	writeHeader(&buf, "delphi_analytics_dropped_total", "Total search analytics log events dropped because the async ring buffer was full.", "counter")
	buf.WriteString("delphi_analytics_dropped_total ")
	buf.WriteString(strconv.FormatUint(r.analyticsDropped.Load(), 10))
	buf.WriteByte('\n')

	if r.dbSource != nil {
		cols, jobs, ok := r.cachedDBCounts(ctx)
		if ok {
			writeHeader(&buf, "delphi_jobs_queue", "Current PostgreSQL background jobs queue depth grouped by kind and status.", "gauge")
			kinds := make([]string, 0, len(jobs))
			for k := range jobs {
				kinds = append(kinds, k)
			}
			sort.Strings(kinds)
			for _, k := range kinds {
				statuses := make([]string, 0, len(jobs[k]))
				for st := range jobs[k] {
					statuses = append(statuses, st)
				}
				sort.Strings(statuses)
				for _, st := range statuses {
					buf.WriteString("delphi_jobs_queue")
					writeLabels(&buf, []string{"kind", "status"}, []string{k, st})
					buf.WriteByte(' ')
					buf.WriteString(strconv.FormatInt(jobs[k][st], 10))
					buf.WriteByte('\n')
				}
			}

			writeHeader(&buf, "delphi_collections_total", "Total number of collections in PostgreSQL.", "gauge")
			buf.WriteString("delphi_collections_total ")
			buf.WriteString(strconv.FormatInt(cols, 10))
			buf.WriteByte('\n')
		}

		rw, ro := r.dbSource.PoolStats()
		if rw != nil || ro != nil {
			writeHeader(&buf, "delphi_db_pool_conns", "Current pgxpool connection counts grouped by pool (rw/ro) and state.", "gauge")
			writePoolStat(&buf, "rw", rw)
			writePoolStat(&buf, "ro", ro)
		}
	}

	return buf.Bytes()
}

func (r *Registry) cachedDBCounts(ctx context.Context) (int64, map[string]map[string]int64, bool) {
	r.dbCacheMu.Lock()
	defer r.dbCacheMu.Unlock()

	if r.dbCacheOK && time.Since(r.dbCacheAt) < r.dbCacheTTL {
		return r.dbCols, r.dbJobs, true
	}
	cols, jobs, err := r.dbSource.QueryDBCounts(ctx)
	if err != nil {
		if r.dbCacheOK {
			return r.dbCols, r.dbJobs, true
		}
		return 0, nil, false
	}
	r.dbCols = cols
	r.dbJobs = jobs
	r.dbCacheAt = time.Now()
	r.dbCacheOK = true
	return cols, jobs, true
}

func writePoolStat(buf *bytes.Buffer, pool string, st *PoolStat) {
	if st == nil {
		return
	}
	pairs := []struct {
		state string
		val   int32
	}{
		{"acquired", st.Acquired},
		{"idle", st.Idle},
		{"max", st.Max},
		{"total", st.Total},
	}
	for _, p := range pairs {
		buf.WriteString("delphi_db_pool_conns")
		writeLabels(buf, []string{"pool", "state"}, []string{pool, p.state})
		buf.WriteByte(' ')
		buf.WriteString(strconv.FormatInt(int64(p.val), 10))
		buf.WriteByte('\n')
	}
}

// Handler returns an http.Handler serving ONLY GET /metrics on the dedicated private metrics listener.
func (r *Registry) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, req *http.Request) {
		body := r.Render(req.Context())
		w.Header().Set("Content-Type", ExpositionContentType)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	})
	return mux
}

// HTTPMiddleware instruments HTTP handlers with low-cardinality normalized route patterns
// while preserving http.Flusher and Unwrap() for Streamable HTTP MCP streaming.
func (r *Registry) HTTPMiddleware(next http.Handler) http.Handler {
	if r == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		t0 := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, req)
		r.ObserveHTTP(req.Method, req.URL.Path, sw.status, time.Since(t0))
	})
}

type statusWriter struct {
	http.ResponseWriter
	status      int
	wroteHeader bool
}

func (w *statusWriter) WriteHeader(code int) {
	if !w.wroteHeader {
		w.status = code
		w.wroteHeader = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(b []byte) (int, error) {
	if !w.wroteHeader {
		w.status = http.StatusOK
		w.wroteHeader = true
	}
	return w.ResponseWriter.Write(b)
}

func (w *statusWriter) Flush() {
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w *statusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

// NormalizeMethod bounds HTTP method label cardinality to standard RFC methods.
func NormalizeMethod(method string) string {
	switch strings.ToUpper(strings.TrimSpace(method)) {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodDelete,
		http.MethodPatch, http.MethodHead, http.MethodOptions:
		return strings.ToUpper(strings.TrimSpace(method))
	default:
		return "OTHER"
	}
}

// StatusClass buckets HTTP response codes into 2xx/3xx/4xx/5xx/other.
func StatusClass(code int) string {
	switch {
	case code >= 200 && code < 300:
		return "2xx"
	case code >= 300 && code < 400:
		return "3xx"
	case code >= 400 && code < 500:
		return "4xx"
	case code >= 500 && code < 600:
		return "5xx"
	default:
		return "other"
	}
}

// NormalizeRoute converts concrete HTTP paths into a strictly bounded set of route templates
// so collection names, external IDs, session IDs, and arbitrary scanner URLs never leak into labels.
func NormalizeRoute(path string) string {
	if path == "" || path == "/" {
		return "/"
	}
	trimmed := strings.TrimSuffix(path, "/")
	if trimmed == "" {
		return "/"
	}

	switch trimmed {
	case "/healthz", "/readyz", "/mcp", "/docs",
		"/openapi.json", "/openapi.yaml", "/openapi-3.0.json",
		"/v1/collections", "/v1/stats", "/v1/feedback",
		"/v1/search/federated", "/v1/namespace-grants", "/v1/sql":
		return trimmed
	}

	if !strings.HasPrefix(trimmed, "/v1/collections/") {
		return "other"
	}
	rest := strings.TrimPrefix(trimmed, "/v1/collections/")
	parts := strings.Split(rest, "/")
	if len(parts) == 0 || parts[0] == "" {
		return "other"
	}
	if len(parts) == 1 {
		return "/v1/collections/{col}"
	}
	switch parts[1] {
	case "search":
		if len(parts) == 2 {
			return "/v1/collections/{col}/search"
		}
	case "sql":
		if len(parts) == 2 {
			return "/v1/collections/{col}/sql"
		}
		if len(parts) == 3 && parts[2] == "schema" {
			return "/v1/collections/{col}/sql/schema"
		}
	case "records":
		if len(parts) == 2 {
			return "/v1/collections/{col}/records"
		}
		if len(parts) == 3 && parts[2] == "batch" {
			return "/v1/collections/{col}/records/batch"
		}
		if len(parts) == 3 {
			return "/v1/collections/{col}/records"
		}
	case "context":
		if len(parts) == 2 {
			return "/v1/collections/{col}/context"
		}
		if len(parts) == 3 && parts[2] == "pack" {
			return "/v1/collections/{col}/context/pack"
		}
	case "analytics":
		if len(parts) == 2 {
			return "/v1/collections/{col}/analytics"
		}
	case "fields":
		if len(parts) == 3 && parts[2] == "reindex" {
			return "/v1/collections/{col}/fields/reindex"
		}
		if len(parts) == 4 && parts[2] == "reindex" {
			return "/v1/collections/{col}/fields/reindex/{run_id}"
		}
		if len(parts) == 4 && parts[3] == "match" {
			return "/v1/collections/{col}/fields/{field}/match"
		}
	case "recommend":
		if len(parts) == 2 {
			return "/v1/collections/{col}/recommend"
		}
	case "grants":
		if len(parts) == 2 {
			return "/v1/collections/{col}/grants"
		}
	case "epochs":
		if len(parts) == 2 {
			return "/v1/collections/{col}/epochs"
		}
	case "taggers":
		if len(parts) == 2 {
			return "/v1/collections/{col}/taggers"
		}
	case "ingest-status":
		if len(parts) == 2 {
			return "/v1/collections/{col}/ingest-status"
		}
	case "reconcile":
		return "/v1/collections/{col}/reconcile"
	case "eval":
		return "/v1/collections/{col}/eval"
	case "generations":
		return "/v1/collections/{col}/generations"
	}
	return "other"
}

func writeHeader(buf *bytes.Buffer, name, help, typ string) {
	buf.WriteString("# HELP ")
	buf.WriteString(name)
	buf.WriteByte(' ')
	buf.WriteString(escapeHelp(help))
	buf.WriteByte('\n')
	buf.WriteString("# TYPE ")
	buf.WriteString(name)
	buf.WriteByte(' ')
	buf.WriteString(typ)
	buf.WriteByte('\n')
}

func writeLabels(buf *bytes.Buffer, names, values []string) {
	if len(names) == 0 {
		return
	}
	buf.WriteByte('{')
	for i := range names {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteString(names[i])
		buf.WriteString(`="`)
		buf.WriteString(escapeLabelValue(values[i]))
		buf.WriteByte('"')
	}
	buf.WriteByte('}')
}

func escapeHelp(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, "\n", `\n`)
	return s
}

func escapeLabelValue(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	s = strings.ReplaceAll(s, "\n", `\n`)
	return s
}
