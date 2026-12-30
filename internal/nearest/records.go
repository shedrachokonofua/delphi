package nearest

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	pgvector "github.com/pgvector/pgvector-go"
	"github.com/shedrachokonofua/delphi/internal/db"
)

// Record is a match in a caller-supplied vector space. Score is always
// higher-is-better, including negative inner products.
type Record struct {
	ID, Version          int64
	ExternalID, GroupKey string
	OccurredAt           *time.Time
	Score                float64
}

// Records filters before applying the candidate bound. The expression is
// selected from a closed set. All coordinates and predicates remain parameters.
func Records(ctx context.Context, store *db.Store, col *db.Collection, q []float32, limit int, f Filter) ([]Record, error) {
	where, args, err := recordCondition(col, f, 2)
	if err != nil {
		return nil, err
	}
	args = append([]any{pgvector.NewVector(q)}, args...)
	if len(f.RecordIDs) > 0 {
		where += fmt.Sprintf(" AND r.id=ANY($%d::bigint[])", len(args)+1)
		args = append(args, f.RecordIDs)
	}
	var score string
	switch col.Vector.Metric {
	case "inner_product":
		score = "-(v.embedding <#> $1::vector)"
	case "cosine":
		score = "1 - (v.embedding <=> $1::vector)"
	default:
		return nil, fmt.Errorf("invalid record vector metric")
	}
	args = append(args, limit)
	sql := fmt.Sprintf(`SELECT r.id, r.version, r.external_id, COALESCE(r.group_key,''), r.occurred_at, %s AS score
        FROM %s r JOIN %s v ON v.record_id=r.id
        WHERE %s ORDER BY score DESC, r.id ASC LIMIT $%d`, score, col.RecordsTable(), col.RecordVectorsTable(), where, len(args))
	rows, err := store.Pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Record, error) {
		var r Record
		err := row.Scan(&r.ID, &r.Version, &r.ExternalID, &r.GroupKey, &r.OccurredAt, &r.Score)
		return r, err
	})
}

// Seed applies the same access and time predicates as the candidate query.
// User refinements and exclusions restrict results, never the reference row.
func Seed(ctx context.Context, store *db.Store, col *db.Collection, id string, f Filter) ([]float32, error) {
	condition, args, err := recordCondition(col, Filter{Mandatory: f.Mandatory, AsOf: f.AsOf}, 2)
	if err != nil {
		return nil, err
	}
	var v pgvector.Vector
	err = store.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT v.embedding
        FROM %s r JOIN %s v ON v.record_id=r.id
        WHERE r.external_id=$1 AND %s`, col.RecordsTable(), col.RecordVectorsTable(), condition),
		append([]any{id}, args...)...).Scan(&v)
	if err != nil {
		return nil, err
	}
	return v.Slice(), nil
}
