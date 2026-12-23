package db

import (
	"context"

	"github.com/jackc/pgx/v5"
)

// QueryByID runs a query that finds many scattered rows by key (`id = ANY($1)`) and calls scan for each row.
//
// An index scan reads such rows one after another and waits for each read. A bitmap scan knows all the pages first and
// asks for about 16 at a time, which on network storage is the difference between hundreds of milliseconds and tens.
// The planner prices both alike, so the plain index scan is switched off. The setting travels in the same pipelined
// implicit transaction, so it costs no round trip and never leaks into the pooled connection.
func (s *Store) QueryByID(ctx context.Context, sql string, args []any, scan func(pgx.Rows) error) error {
	batch := &pgx.Batch{}
	batch.Queue(`SELECT set_config('enable_indexscan', 'off', true)`)
	batch.Queue(sql, args...).Query(func(rows pgx.Rows) error {
		for rows.Next() {
			if err := scan(rows); err != nil {
				return err
			}
		}
		return rows.Err()
	})
	return s.Pool.SendBatch(ctx, batch).Close()
}
