package db

import (
	"context"
	"fmt"
	"time"
)

// SemanticCoverage honestly discloses the exact processing footprint of any semantic operation
// (clustering, deduplication, exhaustive search, similarity, graph traversal, recommendation)
// so callers can always distinguish exhaustive answers from bounded or degraded samples.
type SemanticCoverage struct {
	Eligible     int64    `json:"eligible"`
	Processed    int64    `json:"processed"`
	Excluded     int64    `json:"excluded"`
	Unembedded   int64    `json:"unembedded"`
	Capped       bool     `json:"capped"`
	Limit        int      `json:"limit,omitempty"`
	Exhaustive   bool     `json:"exhaustive"`
	CountsKnown  *bool    `json:"counts_known,omitempty"`
	DegradedLegs []string `json:"degraded_legs,omitempty"`
}

// Finalize computes Exhaustive strictly from the measured counters and degraded legs.
func (c *SemanticCoverage) Finalize() {
	if c.Excluded < 0 {
		c.Excluded = 0
	}
	if c.Unembedded < 0 {
		c.Unembedded = 0
	}
	known := c.CountsKnown == nil || *c.CountsKnown
	c.Exhaustive = known && !c.Capped && c.Unembedded == 0 && c.Excluded == 0 && len(c.DegradedLegs) == 0
}

// AddDegradedLeg appends a unique degradation reason tag.
func (c *SemanticCoverage) AddDegradedLeg(reason string) {
	if reason == "" {
		return
	}
	for _, existing := range c.DegradedLegs {
		if existing == reason {
			return
		}
	}
	c.DegradedLegs = append(c.DegradedLegs, reason)
}

// CoverageStats reports collection-level freshness and embedding coverage counts.
type CoverageStats struct {
	Collection         string    `json:"collection"`
	StorageClass       string    `json:"storage_class"`
	ActiveGeneration   int64     `json:"active_generation"`
	IndexedWriteSeq    int64     `json:"indexed_write_seq"`
	TotalRecords       int64     `json:"total_records"`
	TotalPassages      int64     `json:"total_passages"`
	EmbeddedPassages   int64     `json:"embedded_passages"`
	UnembeddedPassages int64     `json:"unembedded_passages"`
	PendingEmbedJobs   int64     `json:"pending_embed_jobs"`
	FailedEmbedJobs    int64     `json:"failed_embed_jobs"`
	GenerationCoverage float64   `json:"generation_coverage"`
	CoverageKnown      bool      `json:"coverage_known"`
	Exact              bool      `json:"exact"`
	MeasuredAt         time.Time `json:"measured_at"`
}

// GetCoverage computes unscoped collection-level freshness and embedding coverage counts.
func (s *Store) GetCoverage(ctx context.Context, col *Collection, exact bool) (CoverageStats, error) {
	return s.GetCoverageScoped(ctx, col, exact, "", nil)
}

// GetCoverageScoped computes collection-level freshness and embedding coverage counts.
// When scopeSQL is non-empty (a precompiled predicate over alias "r" with placeholders starting at $1),
// exact scoped SQL counts are always enforced so tenants never observe other tenants' totals or jobs.
// When unscoped and exact is false, O(1) pg_class.reltuples estimates are used without scanning records,
// and CoverageKnown stays false whenever planner statistics are unavailable (reltuples = -1).
func (s *Store) GetCoverageScoped(ctx context.Context, col *Collection, exact bool, scopeSQL string, scopeArgs []any) (CoverageStats, error) {
	scoped := scopeSQL != "" && scopeSQL != "TRUE"
	if scoped {
		exact = true
	}
	st := CoverageStats{
		Collection:       col.Name,
		StorageClass:     col.EffectiveStorageClass(),
		ActiveGeneration: col.ActiveGeneration,
		IndexedWriteSeq:  col.WriteSeq,
		Exact:            exact,
		MeasuredAt:       time.Now().UTC(),
	}

	hasManaged := col.HasManagedVectors() && col.ActiveGeneration > 0 && col.HasPassages()

	if scoped {
		colArgIdx := len(scopeArgs) + 1
		jobArgs := append(append([]any(nil), scopeArgs...), col.ID)
		if err := s.Pool.QueryRow(ctx, fmt.Sprintf(`
			SELECT
				(SELECT count(*) FROM public.%s r WHERE NOT r.deleted AND (%s)),
				(SELECT COALESCE(max(r.write_seq), 0) FROM public.%s r WHERE (%s)),
				(SELECT count(*) FROM public.jobs j JOIN public.%s r ON r.id = j.record_id
				 WHERE j.collection_id = $%d AND j.job_kind = 'embed' AND j.status IN ('pending', 'processing') AND NOT r.deleted AND (%s)),
				(SELECT count(*) FROM public.jobs j JOIN public.%s r ON r.id = j.record_id
				 WHERE j.collection_id = $%d AND j.job_kind = 'embed' AND j.status = 'failed' AND NOT r.deleted AND (%s))`,
			col.RecordsTable(), scopeSQL,
			col.RecordsTable(), scopeSQL,
			col.RecordsTable(), colArgIdx, scopeSQL,
			col.RecordsTable(), colArgIdx, scopeSQL,
		), jobArgs...).Scan(&st.TotalRecords, &st.IndexedWriteSeq, &st.PendingEmbedJobs, &st.FailedEmbedJobs); err != nil {
			return st, err
		}
		if !col.HasPassages() {
			if col.Vector != nil {
				if err := s.Pool.QueryRow(ctx, fmt.Sprintf(`
					SELECT count(*) FROM public.%s v
					JOIN public.%s r ON r.id = v.record_id
					WHERE NOT r.deleted AND (%s)`, col.RecordVectorsTable(), col.RecordsTable(), scopeSQL), scopeArgs...).
					Scan(&st.EmbeddedPassages); err != nil {
					return st, err
				}
				st.TotalPassages = st.TotalRecords
				st.UnembeddedPassages = max(0, st.TotalRecords-st.EmbeddedPassages)
				st.GenerationCoverage = coverageOf(st.EmbeddedPassages, st.TotalRecords)
			} else {
				st.GenerationCoverage = 1
			}
			st.CoverageKnown = true
			return st, nil
		}
		if err := s.Pool.QueryRow(ctx, fmt.Sprintf(`
			SELECT count(*) FROM public.%s p
			JOIN public.%s r ON r.id = p.record_id
			WHERE NOT r.deleted AND (%s)`, col.PassagesTable(), col.RecordsTable(), scopeSQL), scopeArgs...).
			Scan(&st.TotalPassages); err != nil {
			return st, err
		}
		if hasManaged {
			if err := s.Pool.QueryRow(ctx, fmt.Sprintf(`
				SELECT count(*) FROM public.%s b
				JOIN public.%s r ON r.id = b.record_id
				WHERE NOT r.deleted AND (%s)`, col.BitsTable(), col.RecordsTable(), scopeSQL), scopeArgs...).
				Scan(&st.EmbeddedPassages); err != nil {
				return st, err
			}
			st.UnembeddedPassages = max(0, st.TotalPassages-st.EmbeddedPassages)
			st.GenerationCoverage = coverageOf(st.EmbeddedPassages, st.TotalPassages)
		} else if col.Vector != nil {
			if err := s.Pool.QueryRow(ctx, fmt.Sprintf(`
				SELECT count(*) FROM public.%s v
				JOIN public.%s r ON r.id = v.record_id
				WHERE NOT r.deleted AND (%s)`, col.RecordVectorsTable(), col.RecordsTable(), scopeSQL), scopeArgs...).
				Scan(&st.EmbeddedPassages); err != nil {
				return st, err
			}
			st.UnembeddedPassages = max(0, st.TotalRecords-st.EmbeddedPassages)
			st.GenerationCoverage = coverageOf(st.EmbeddedPassages, st.TotalRecords)
		} else {
			st.GenerationCoverage = 1
		}
		st.CoverageKnown = true
		return st, nil
	}

	if err := s.Pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM jobs WHERE collection_id = $1 AND job_kind = 'embed' AND status IN ('pending', 'processing')),
		       (SELECT count(*) FROM jobs WHERE collection_id = $1 AND job_kind = 'embed' AND status = 'failed')`,
		col.ID,
	).Scan(&st.PendingEmbedJobs, &st.FailedEmbedJobs); err != nil {
		return st, err
	}

	if exact {
		if err := s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FILTER (WHERE NOT deleted), COALESCE(max(write_seq), 0) FROM public.%s`, col.RecordsTable())).Scan(&st.TotalRecords, &st.IndexedWriteSeq); err != nil {
			return st, err
		}
		if !col.HasPassages() {
			if col.Vector != nil {
				if err := s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM public.%s`, col.RecordVectorsTable())).Scan(&st.EmbeddedPassages); err != nil {
					return st, err
				}
				st.TotalPassages = st.TotalRecords
				st.UnembeddedPassages = max(0, st.TotalRecords-st.EmbeddedPassages)
				st.GenerationCoverage = coverageOf(st.EmbeddedPassages, st.TotalRecords)
			} else {
				st.GenerationCoverage = 1
			}
			st.CoverageKnown = true
			return st, nil
		}
		if err := s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM public.%s`, col.PassagesTable())).Scan(&st.TotalPassages); err != nil {
			return st, err
		}
		if hasManaged {
			if err := s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM public.%s`, col.BitsTable())).Scan(&st.EmbeddedPassages); err != nil {
				return st, err
			}
			st.UnembeddedPassages = max(0, st.TotalPassages-st.EmbeddedPassages)
			st.GenerationCoverage = coverageOf(st.EmbeddedPassages, st.TotalPassages)
		} else if col.Vector != nil {
			if err := s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM public.%s`, col.RecordVectorsTable())).Scan(&st.EmbeddedPassages); err != nil {
				return st, err
			}
			st.UnembeddedPassages = max(0, st.TotalRecords-st.EmbeddedPassages)
			st.GenerationCoverage = coverageOf(st.EmbeddedPassages, st.TotalRecords)
		} else {
			st.GenerationCoverage = 1
		}
		st.CoverageKnown = true
		return st, nil
	}

	// Estimated mode (exact=false, unscoped): O(1) pg_class.reltuples only — zero full-table scans!
	recTbl := "public." + col.RecordsTable()
	pasTbl := ""
	if col.HasPassages() {
		pasTbl = "public." + col.PassagesTable()
	}
	vecTbl := ""
	if hasManaged {
		vecTbl = "public." + col.BitsTable()
	} else if col.Vector != nil {
		vecTbl = "public." + col.RecordVectorsTable()
	}
	var recEst, pasEst, vecEst float64
	if err := s.Pool.QueryRow(ctx, `
		SELECT COALESCE(max(reltuples) FILTER (WHERE oid = to_regclass($1)), -1),
		       COALESCE(max(reltuples) FILTER (WHERE $2 <> '' AND oid = to_regclass($2)), -1),
		       COALESCE(max(reltuples) FILTER (WHERE $3 <> '' AND oid = to_regclass($3)), -1)
		FROM pg_class
		WHERE oid IN (to_regclass($1), to_regclass(NULLIF($2, '')), to_regclass(NULLIF($3, '')))`,
		recTbl, pasTbl, vecTbl,
	).Scan(&recEst, &pasEst, &vecEst); err != nil {
		return st, err
	}
	if recEst >= 0 {
		st.TotalRecords = int64(recEst)
	}
	if !col.HasPassages() {
		if col.Vector != nil {
			if recEst >= 0 && vecEst >= 0 {
				st.TotalPassages = int64(recEst)
				st.EmbeddedPassages = int64(vecEst)
				st.UnembeddedPassages = max(0, st.TotalRecords-st.EmbeddedPassages)
				st.GenerationCoverage = coverageOf(st.EmbeddedPassages, st.TotalRecords)
				st.CoverageKnown = true
			}
		} else {
			st.GenerationCoverage = 1
			st.CoverageKnown = true
		}
		return st, nil
	}
	if pasEst >= 0 {
		st.TotalPassages = int64(pasEst)
	}
	if hasManaged {
		if pasEst >= 0 && vecEst >= 0 {
			st.EmbeddedPassages = int64(vecEst)
			st.UnembeddedPassages = max(0, st.TotalPassages-st.EmbeddedPassages)
			st.GenerationCoverage = coverageOf(st.EmbeddedPassages, st.TotalPassages)
			st.CoverageKnown = true
		}
	} else if col.Vector != nil {
		if recEst >= 0 && vecEst >= 0 {
			st.EmbeddedPassages = int64(vecEst)
			st.UnembeddedPassages = max(0, st.TotalRecords-st.EmbeddedPassages)
			st.GenerationCoverage = coverageOf(st.EmbeddedPassages, st.TotalRecords)
			st.CoverageKnown = true
		}
	} else {
		st.GenerationCoverage = 1
		st.CoverageKnown = true
	}
	return st, nil
}
