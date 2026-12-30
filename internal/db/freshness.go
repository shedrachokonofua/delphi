package db

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

const (
	// coverageTTL is how long a count stays current while nothing changes.
	coverageTTL = 5 * time.Second
	// coverageRest spaces counts out: after one that took t, none starts for coverageRest*t. Counting
	// therefore never takes more than about 5% of a database connection, however large the collection.
	coverageRest = 20
	// coverageWait is the most a search waits for a count. It is long enough for small collections to
	// report exact coverage, and every other search answers with the last known value.
	coverageWait = 25 * time.Millisecond
	// coverageCountLimit stops a count that would otherwise run for as long as the database lets it.
	coverageCountLimit = 2 * time.Minute
)

// freshnessCacheEntry is the last known embedding coverage of one generation.
type freshnessCacheEntry struct {
	generationCoverage float64
	known              bool // a count has succeeded
	triedAt            time.Time
	took               time.Duration
	stale              bool          // something was written since triedAt
	counting           chan struct{} // closed when the count in progress ends, nil when none runs
}

// due reports whether a new count should start.
func (e freshnessCacheEntry) due(now time.Time, embedding bool) bool {
	if e.counting != nil {
		return false
	}
	age := now.Sub(e.triedAt)
	if age < coverageRest*e.took {
		return false
	}
	return e.stale || embedding || age >= coverageTTL
}

// InvalidateFreshness marks a collection's embedding coverage as out of date after its passages changed.
func (s *Store) InvalidateFreshness(colID int) {
	if s == nil {
		return
	}
	prefix := fmt.Sprintf("c%d:", colID)
	s.freshMu.Lock()
	defer s.freshMu.Unlock()
	for k, ent := range s.freshCache {
		if strings.HasPrefix(k, prefix) {
			ent.stale = true
			s.freshCache[k] = ent
		}
	}
}

// GetFreshness reports how far indexing and embedding have come. The write sequence and the queue length are
// always current. Coverage needs a count of the whole collection, which takes seconds on a large one, so it is
// counted in the background and reported as last known.
func (s *Store) GetFreshness(ctx context.Context, col *Collection) (Freshness, error) {
	f := Freshness{IndexedWriteSeq: col.WriteSeq, GenerationCoverage: 1}
	hasVectors := col.HasManagedVectors() && col.ActiveGeneration != 0
	var seq int64
	if err := s.Pool.QueryRow(ctx, `
		SELECT (SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM delphi_write_seq),
		       CASE WHEN $2 THEN (SELECT count(*) FROM jobs
		                          WHERE collection_id = $1 AND job_kind = 'embed' AND status IN ('pending', 'processing'))
		            ELSE 0 END`,
		col.ID, hasVectors,
	).Scan(&seq, &f.PendingEmbedJobs); err != nil {
		return f, err
	}
	f.IndexedWriteSeq = max(f.IndexedWriteSeq, seq)
	if hasVectors && col.HasPassages() {
		f.GenerationCoverage = s.coverage(ctx, col, f.PendingEmbedJobs > 0)
	}
	return f, nil
}

func (s *Store) coverage(ctx context.Context, col *Collection, embedding bool) float64 {
	key := fmt.Sprintf("c%d:g%d", col.ID, col.ActiveGeneration)

	s.freshMu.Lock()
	ent := s.freshCache[key]
	if ent.due(time.Now(), embedding) {
		if s.freshCache == nil {
			s.freshCache = map[string]freshnessCacheEntry{}
		}
		ent.counting = make(chan struct{})
		ent.stale = false
		s.freshCache[key] = ent
		go s.countCoverage(context.WithoutCancel(ctx), col, key, ent.counting)
	}
	s.freshMu.Unlock()

	// A count that was slow last time will be slow again, so only wait for one that can make it.
	if ent.counting != nil && ent.took < coverageWait {
		timer := time.NewTimer(coverageWait)
		defer timer.Stop()
		select {
		case <-ent.counting:
		case <-timer.C:
		case <-ctx.Done():
		}
		s.freshMu.RLock()
		ent = s.freshCache[key]
		s.freshMu.RUnlock()
	}
	if !ent.known {
		return s.estimateCoverage(ctx, col)
	}
	return ent.generationCoverage
}

func (s *Store) countCoverage(ctx context.Context, col *Collection, key string, done chan struct{}) {
	ctx, cancel := context.WithTimeout(ctx, coverageCountLimit)
	defer cancel()
	start := time.Now()
	var total, embedded int64
	err := s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT (SELECT count(*) FROM %s), (SELECT count(*) FROM %s)`,
		col.PassagesTable(), col.BitsTable())).Scan(&total, &embedded)

	s.freshMu.Lock()
	defer s.freshMu.Unlock()
	defer close(done)
	ent := s.freshCache[key]
	ent.counting = nil
	ent.triedAt = time.Now()
	ent.took = ent.triedAt.Sub(start)
	if err != nil {
		slog.Warn("count embedding coverage", "collection", col.Name, "error", err)
		ent.took = max(ent.took, time.Second) // a count that fails at once must not be repeated by every search
	} else {
		ent.known = true
		ent.generationCoverage = coverageOf(embedded, total)
	}
	s.freshCache[key] = ent
}

// estimateCoverage answers from planner statistics until the first count of a large collection ends.
func (s *Store) estimateCoverage(ctx context.Context, col *Collection) float64 {
	var total, embedded float64
	if err := s.Pool.QueryRow(ctx, `
		SELECT COALESCE(max(reltuples) FILTER (WHERE oid = to_regclass($1)), -1),
		       COALESCE(max(reltuples) FILTER (WHERE oid = to_regclass($2)), -1)
		FROM pg_class WHERE oid IN (to_regclass($1), to_regclass($2))`,
		"public."+col.PassagesTable(), "public."+col.BitsTable(),
	).Scan(&total, &embedded); err != nil || total < 0 || embedded < 0 {
		return 0 // unknown: claim no coverage rather than full coverage
	}
	return coverageOf(int64(embedded), int64(total))
}

func coverageOf(embedded, total int64) float64 {
	if total <= 0 {
		return 1
	}
	return min(1, float64(embedded)/float64(total))
}
