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
	c.Exhaustive = !c.Capped && c.Unembedded == 0 && c.Excluded == 0 && len(c.DegradedLegs) == 0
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
	Exact              bool      `json:"exact"`
	MeasuredAt         time.Time `json:"measured_at"`
}

// GetCoverage computes collection-level freshness and embedding coverage counts.
// When exact is false, it uses pg_class.reltuples estimates for O(1) instant responses.
func (s *Store) GetCoverage(ctx context.Context, col *Collection, exact bool) (CoverageStats, error) {
	st := CoverageStats{
		Collection:         col.Name,
		StorageClass:       col.EffectiveStorageClass(),
		ActiveGeneration:   col.ActiveGeneration,
		IndexedWriteSeq:    col.WriteSeq,
		GenerationCoverage: 1,
		Exact:              exact,
		MeasuredAt:         time.Now().UTC(),
	}
	var seq int64
	if err := s.Pool.QueryRow(ctx, `
		SELECT (SELECT CASE WHEN is_called THEN last_value ELSE 0 END FROM delphi_write_seq),
		       (SELECT count(*) FROM jobs WHERE collection_id = $1 AND job_kind = 'embed' AND status IN ('pending', 'processing')),
		       (SELECT count(*) FROM jobs WHERE collection_id = $1 AND job_kind = 'embed' AND status = 'failed')`,
		col.ID,
	).Scan(&seq, &st.PendingEmbedJobs, &st.FailedEmbedJobs); err != nil {
		return st, err
	}
	st.IndexedWriteSeq = max(st.IndexedWriteSeq, seq)
	if err := s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM public.%s WHERE NOT deleted`, col.RecordsTable())).Scan(&st.TotalRecords); err != nil {
		return st, err
	}
	hasManaged := col.HasManagedVectors() && col.ActiveGeneration > 0 && col.HasPassages()
	if !col.HasPassages() {
		if col.Vector != nil {
			_ = s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM public.%s`, col.RecordVectorsTable())).Scan(&st.EmbeddedPassages)
			st.TotalPassages = st.TotalRecords
			st.UnembeddedPassages = max(0, st.TotalRecords-st.EmbeddedPassages)
			st.GenerationCoverage = coverageOf(st.EmbeddedPassages, st.TotalRecords)
		}
		st.Exact = true
		return st, nil
	}
	if exact {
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
			_ = s.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM public.%s`, col.RecordVectorsTable())).Scan(&st.EmbeddedPassages)
			st.UnembeddedPassages = max(0, st.TotalRecords-st.EmbeddedPassages)
			st.GenerationCoverage = coverageOf(st.EmbeddedPassages, st.TotalRecords)
		}
		return st, nil
	}
	var totEst, embEst float64
	bitsTbl := ""
	if hasManaged {
		bitsTbl = "public." + col.BitsTable()
	}
	if err := s.Pool.QueryRow(ctx, `
		SELECT COALESCE(max(reltuples) FILTER (WHERE oid = to_regclass($1)), -1),
		       COALESCE(max(reltuples) FILTER (WHERE oid = to_regclass($2)), -1)
		FROM pg_class WHERE oid IN (to_regclass($1), to_regclass($2))`,
		"public."+col.PassagesTable(), bitsTbl,
	).Scan(&totEst, &embEst); err == nil && totEst >= 0 {
		st.TotalPassages = int64(totEst)
		if hasManaged && embEst >= 0 {
			st.EmbeddedPassages = int64(embEst)
			st.UnembeddedPassages = max(0, st.TotalPassages-st.EmbeddedPassages)
			st.GenerationCoverage = coverageOf(st.EmbeddedPassages, st.TotalPassages)
		}
	}
	return st, nil
}
