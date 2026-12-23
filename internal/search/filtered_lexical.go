package search

import (
	"context"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

// pg_textsearch evaluates at most this many exact operands inside the index, and rejects a larger query.
const maxIndexOperands = 64

// indexConditions builds the tsqueries that restrict a ranked BM25 scan to rows carrying the filter's tokens.
//
// pg_textsearch keeps the ordered scan only when the condition proves that every match contains a ranking
// term, so the query's lexemes are part of it. A query with more lexemes than fit is split into several
// conditions: every passage that can score satisfies at least one of them.
func indexConditions(pd filter.Pushdown, lexemes []string) []string {
	var out []string
	for group := range slices.Chunk(lexemes, maxIndexOperands-pd.Tokens) {
		quoted := make([]string, len(group))
		for i, l := range group {
			quoted[i] = quoteLexeme(l)
		}
		out = append(out, pd.TSQuery+" & ("+strings.Join(quoted, " | ")+")")
	}
	return out
}

func quoteLexeme(l string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(l) + "'"
}

// queryLexemes returns the terms PostgreSQL ranks a query by. They must be the index's own lexemes: an
// unstemmed word would break the proof above and cost an exhaustive scan.
func (e *Engine) queryLexemes(ctx context.Context, textConfig, query string) ([]string, error) {
	key := textConfig + "\x00" + query
	if cached, ok := e.lexemeCache.Get(key); ok {
		return cached, nil
	}
	var lexemes []string
	if err := e.Store.Pool.QueryRow(ctx, `SELECT tsvector_to_array(to_tsvector($1::text::regconfig, $2))`, textConfig, query).Scan(&lexemes); err != nil {
		return nil, err
	}
	e.lexemeCache.Set(key, lexemes)
	return lexemes, nil
}

const (
	lexemeCacheSize = 2048
	lexemeCacheTTL  = time.Hour
)

// lexicalRow is one ranked passage, or one ranked record when passageID is 0.
type lexicalRow struct {
	recordID, passageID, version int64
	externalID, groupVal         string
	occurredAt                   *time.Time
	negBM25                      float64 // as pg_textsearch returns it: lower ranks first
}

func scanLexicalRow(row pgx.CollectableRow) (r lexicalRow, err error) {
	err = row.Scan(&r.recordID, &r.passageID, &r.externalID, &r.version, &r.groupVal, &r.occurredAt, &r.negBM25)
	return r, err
}

// rankWithinIndex runs a ranked query once per index condition and returns the best limit rows overall. The
// condition is passed as the query's last argument.
//
// The planner prices scoring a row outside the index at almost nothing, although it re-parses the whole text
// (about 0.35 ms per passage). Left alone it fetches every matching row, scores each and sorts, which takes
// seconds for a large filter. Without sorts, the ordered index scan is the only way to satisfy ORDER BY.
//
// The settings travel in the same pipelined implicit transaction, so they cost no round trip and never leak
// into the pooled connection.
func (e *Engine) rankWithinIndex(ctx context.Context, textConfig, sql string, args []any, conditions []string, limit int) ([]lexicalRow, error) {
	var found []lexicalRow
	batch := &pgx.Batch{}
	// `text @@ tsquery` parses the text with this setting, which must match the index's configuration.
	batch.Queue(`SELECT set_config('enable_sort', 'off', true), set_config('default_text_search_config', $1, true)`, textConfig)
	for _, cond := range conditions {
		batch.Queue(sql, append(slices.Clone(args), cond)...).Query(func(rows pgx.Rows) error {
			part, err := pgx.CollectRows(rows, scanLexicalRow)
			found = append(found, part...)
			return err
		})
	}
	if err := e.Store.Pool.SendBatch(ctx, batch).Close(); err != nil {
		return nil, err
	}
	if len(conditions) == 1 {
		return found, nil
	}
	return bestRows(found, limit), nil
}

// bestRows merges ranked lists that may share passages.
func bestRows(rows []lexicalRow, limit int) []lexicalRow {
	slices.SortFunc(rows, func(a, b lexicalRow) int {
		switch {
		case a.negBM25 < b.negBM25:
			return -1
		case a.negBM25 > b.negBM25:
			return 1
		}
		return int(a.passageID - b.passageID)
	})
	rows = slices.CompactFunc(rows, func(a, b lexicalRow) bool { return a.passageID == b.passageID })
	return rows[:min(limit, len(rows))]
}
