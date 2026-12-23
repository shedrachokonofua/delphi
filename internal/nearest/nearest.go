// Package nearest finds the passages closest to a query vector under a filter.
//
// It works in three steps. The first picks the closest rows of the narrow passage_bits table by Hamming distance,
// restricted by whatever that table knows about the filter: hashed filter tokens and a few copied columns. The second
// reads the records of only those rows and applies the full filter, so a hash collision or a stale copy never
// decides what a caller may see. The third ranks the survivors by exact cosine similarity.
//
// Joining every record before ranking gives the same result, but reads the whole collection to keep a few rows.
package nearest

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	pgvector "github.com/pgvector/pgvector-go"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

// Filter selects the passages that may be returned. Its zero value allows every live passage.
type Filter struct {
	Mandatory         *filter.Node // the caller's access scope
	Where             *filter.Node
	Refinements       map[string][]string
	AsOf              *time.Time
	Modalities        []string
	RecordIDs         []int64 // only these records, when not empty
	ExcludeExternalID string
}

// Passage is one result with the parts of its record that ranking needs.
type Passage struct {
	ID, RecordID, Version int64
	ExternalID, GroupKey  string
	OccurredAt            *time.Time
	Cosine                float64
}

const (
	// widenFirst is how many times the wanted rows to check when the filter has parts that only records can decide.
	widenFirst = 4
	// maxChecked bounds the records checked closest-first. A filter that rejects more is rare enough that joining
	// the records costs less.
	maxChecked = 10000
)

// Find returns the depth passages with the smallest Hamming distance to vec that f allows, ordered by exact cosine
// similarity. bits is the binary form of vec.
func Find(ctx context.Context, store *db.Store, col *db.Collection, vec []float32, bits string, depth int, f Filter) ([]Passage, error) {
	s, err := newSearch(store, col, bits, len(vec), f)
	if err != nil {
		return nil, err
	}
	found, err := s.closest(ctx, depth)
	if err != nil || len(found) == 0 {
		return nil, err
	}
	return rank(ctx, store, col, vec, found)
}

type search struct {
	store *db.Store
	col   *db.Collection
	bits  string
	dim   int

	near     string // condition on passage_bits b that every allowed row satisfies; arguments start at $3
	nearArgs []any
	exact    bool // near alone decides, collisions and stale copies aside

	check     string // full condition on records r; arguments start at $2
	checkArgs []any
	join      string // the same condition, numbered to follow nearArgs
}

func newSearch(store *db.Store, col *db.Collection, bits string, dim int, f Filter) (*search, error) {
	s := &search{store: store, col: col, bits: bits, dim: cmp.Or(dim, 1024)}
	var near []string
	arg := func(v any) string {
		s.nearArgs = append(s.nearArgs, v)
		return fmt.Sprintf("$%d", 2+len(s.nearArgs))
	}
	if col.VectorFilterReady {
		pd := filter.PushdownFor(col, f.Refinements, f.Mandatory, f.Where)
		if pd.TSQuery != "" {
			sql, args := pd.SQL("b.filter_tokens", 3+len(s.nearArgs))
			near, s.nearArgs = append(near, sql), append(s.nearArgs, args...)
		}
		s.exact = pd.Exact && f.AsOf == nil && col.ValidTimeDefault != "current"
	}
	copied, err := filter.CompileScoped(col, f.Mandatory, f.Where, f.Refinements, "", f.AsOf, "b", "r", 3+len(s.nearArgs))
	if err != nil {
		return nil, err
	}
	if !copied.NeedsRecordsJoin {
		near, s.nearArgs = append(near, copied.SQL), append(s.nearArgs, copied.Args...)
		s.exact = true
	}
	if len(f.Modalities) > 0 {
		near = append(near, fmt.Sprintf("b.modality = ANY(%s::text[])", arg(f.Modalities)))
	}
	if len(f.RecordIDs) > 0 {
		near = append(near, fmt.Sprintf("b.record_id = ANY(%s::bigint[])", arg(f.RecordIDs)))
	}
	s.near = cmp.Or(strings.Join(near, " AND "), "TRUE")

	if s.check, s.checkArgs, err = recordCondition(col, f, 2); err != nil {
		return nil, err
	}
	if s.join, _, err = recordCondition(col, f, 3+len(s.nearArgs)); err != nil {
		return nil, err
	}
	s.exact = s.exact && f.ExcludeExternalID == ""
	return s, nil
}

func recordCondition(col *db.Collection, f Filter, startArg int) (string, []any, error) {
	compiled, err := filter.CompileScoped(col, f.Mandatory, f.Where, f.Refinements, "", f.AsOf, "r", "r", startArg)
	if err != nil {
		return "", nil, err
	}
	sql, args := "NOT r.deleted AND ("+compiled.SQL+")", compiled.Args
	if f.ExcludeExternalID != "" {
		sql += fmt.Sprintf(" AND r.external_id <> $%d", startArg+len(args))
		args = append(slices.Clone(args), f.ExcludeExternalID)
	}
	return sql, args, nil
}

// closest returns up to depth allowed passages by increasing Hamming distance.
func (s *search) closest(ctx context.Context, depth int) ([]Passage, error) {
	limit := depth
	if !s.exact {
		limit = max(depth, min(widenFirst*depth, maxChecked))
	}
	for {
		near, err := s.nearest(ctx, limit)
		if err != nil {
			return nil, err
		}
		found, err := s.allowed(ctx, near)
		if err != nil {
			return nil, err
		}
		// The closest rows come first, so enough allowed ones among them are the closest allowed ones.
		if len(found) >= depth || len(near) < limit {
			return found[:min(depth, len(found))], nil
		}
		if len(found) == 0 || limit >= maxChecked {
			break
		}
		// Aim past the share that was allowed this time.
		limit = max(2*limit, 2*limit*depth/len(found))
		if limit > maxChecked {
			break
		}
	}
	near, err := s.nearestJoined(ctx, depth)
	if err != nil {
		return nil, err
	}
	return s.allowed(ctx, near)
}

// nearest ranks by what passage_bits alone can tell. Equal distances are common and need a fixed order, so that the
// same search always returns the same passages.
func (s *search) nearest(ctx context.Context, limit int) ([]Passage, error) {
	return s.passages(ctx, fmt.Sprintf(`
		SELECT b.passage_id, b.record_id FROM %s b
		WHERE %s
		ORDER BY b.bits <~> $1::bit(%d), b.passage_id
		LIMIT $2`, s.col.BitsTable(), s.near, s.dim), limit, s.nearArgs)
}

// nearestJoined applies the full filter before ranking.
func (s *search) nearestJoined(ctx context.Context, limit int) ([]Passage, error) {
	return s.passages(ctx, fmt.Sprintf(`
		SELECT b.passage_id, b.record_id FROM %s b JOIN %s r ON r.id = b.record_id
		WHERE %s AND %s
		ORDER BY b.bits <~> $1::bit(%d), b.passage_id
		LIMIT $2`, s.col.BitsTable(), s.col.RecordsTable(), s.near, s.join, s.dim), limit, append(slices.Clone(s.nearArgs), s.checkArgs...))
}

func (s *search) passages(ctx context.Context, sql string, limit int, args []any) ([]Passage, error) {
	rows, err := s.store.Pool.Query(ctx, sql, append([]any{s.bits, limit}, args...)...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (p Passage, err error) {
		err = row.Scan(&p.ID, &p.RecordID)
		return p, err
	})
}

// allowed keeps the passages whose record passes the full filter, in their order, and fills in the record's part.
func (s *search) allowed(ctx context.Context, near []Passage) ([]Passage, error) {
	if len(near) == 0 {
		return nil, nil
	}
	ids := make([]int64, len(near))
	for i, p := range near {
		ids[i] = p.RecordID
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	records := make(map[int64]Passage, len(ids))
	if err := s.store.QueryByID(ctx, fmt.Sprintf(`
		SELECT r.id, r.external_id, r.version, COALESCE(r.group_key, ''), r.occurred_at
		FROM %s r WHERE r.id = ANY($1) AND %s`, s.col.RecordsTable(), s.check),
		append([]any{ids}, s.checkArgs...),
		func(rows pgx.Rows) error {
			var r Passage
			if err := rows.Scan(&r.RecordID, &r.ExternalID, &r.Version, &r.GroupKey, &r.OccurredAt); err != nil {
				return err
			}
			records[r.RecordID] = r
			return nil
		}); err != nil {
		return nil, err
	}
	found := make([]Passage, 0, len(near))
	for _, p := range near {
		if r, ok := records[p.RecordID]; ok {
			r.ID = p.ID
			found = append(found, r)
		}
	}
	return found, nil
}

// rank orders passages by the cosine similarity of their full vectors.
func rank(ctx context.Context, store *db.Store, col *db.Collection, vec []float32, ps []Passage) ([]Passage, error) {
	ids := make([]int64, len(ps))
	for i, p := range ps {
		ids[i] = p.ID
	}
	cosines := make(map[int64]float64, len(ps))
	if err := store.QueryByID(ctx, fmt.Sprintf(`
		SELECT passage_id, 1.0 - (embedding <=> $1)
		FROM %s WHERE generation_id = %d AND passage_id = ANY($2)`, col.VectorsTable(), col.ActiveGeneration),
		[]any{pgvector.NewHalfVector(vec), ids},
		func(rows pgx.Rows) error {
			var id int64
			var cosine float64
			if err := rows.Scan(&id, &cosine); err != nil {
				return err
			}
			cosines[id] = cosine
			return nil
		}); err != nil {
		return nil, err
	}
	ranked := make([]Passage, 0, len(ps))
	for _, p := range ps {
		if c, ok := cosines[p.ID]; ok {
			p.Cosine = c
			ranked = append(ranked, p)
		}
	}
	slices.SortFunc(ranked, func(a, b Passage) int {
		return cmp.Or(cmp.Compare(b.Cosine, a.Cosine), cmp.Compare(a.ID, b.ID))
	})
	return ranked, nil
}
