package sqlquery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/search"
)

// Searcher is satisfied by *search.Engine and used to evaluate delphi_score(...) macros.
type Searcher interface {
	Search(ctx context.Context, col *db.Collection, req search.Request) (*search.Response, error)
}

// QueryRequest specifies one analytical SQL execution.
type QueryRequest struct {
	SQL       string
	Params    map[string]Param
	MaxRows   int
	TimeoutMs int
}

// Column describes one result column returned by Postgres.
type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// Cell is a strongly-typed, OpenAPI 3.0.3-safe value cell (zero oneOf / untyped any).
type Cell struct {
	Kind        string     // null | string | int | float | bool | timestamp | strings | json
	StringValue *string
	IntValue    *string    // 64-bit integer encoded as decimal string
	FloatValue  *float64
	BoolValue   *bool
	TimeValue   *time.Time
	Strings     []string
	JSONValue   *string
}

// ToAny converts a typed Cell into a native JSON-serializable Go value (used by MCP formatting).
func (c Cell) ToAny() any {
	switch c.Kind {
	case "null":
		return nil
	case "string":
		if c.StringValue != nil {
			return *c.StringValue
		}
		return ""
	case "int":
		if c.IntValue != nil {
			if v, err := strconv.ParseInt(*c.IntValue, 10, 64); err == nil {
				return v
			}
			return *c.IntValue
		}
		return int64(0)
	case "float":
		if c.FloatValue != nil {
			return *c.FloatValue
		}
		return float64(0)
	case "bool":
		if c.BoolValue != nil {
			return *c.BoolValue
		}
		return false
	case "timestamp":
		if c.TimeValue != nil {
			return c.TimeValue.UTC().Format(time.RFC3339Nano)
		}
		return nil
	case "strings":
		if c.Strings == nil {
			return []string{}
		}
		return c.Strings
	case "json":
		if c.JSONValue != nil {
			var decoded any
			if err := json.Unmarshal([]byte(*c.JSONValue), &decoded); err == nil {
				return decoded
			}
			return *c.JSONValue
		}
		return nil
	default:
		return nil
	}
}

// MacroCoverage pairs one semantic SQL macro identity with its honest processing coverage.
type MacroCoverage struct {
	Macro      string `json:"macro"`
	Collection string `json:"collection"`
	db.SemanticCoverage
}

// Result holds decoded analytical SQL rows and execution metadata.
type Result struct {
	Columns    []Column
	Rows       [][]Cell
	RowCount   int
	Truncated  bool
	Exhaustive bool
	Coverage   []MacroCoverage
	TimingMs   int
}

// ToMapRows renders Result rows into LLM-friendly JSON objects keyed by column name.
func (r *Result) ToMapRows() []map[string]any {
	colKeys := make([]string, len(r.Columns))
	seen := make(map[string]int, len(r.Columns))
	for i, c := range r.Columns {
		base := c.Name
		if base == "" {
			base = fmt.Sprintf("col_%d", i+1)
		}
		seen[base]++
		if seen[base] == 1 {
			colKeys[i] = base
		} else {
			colKeys[i] = fmt.Sprintf("%s_%d", base, seen[base])
		}
	}
	out := make([]map[string]any, 0, len(r.Rows))
	for _, row := range r.Rows {
		m := make(map[string]any, len(colKeys))
		for i, k := range colKeys {
			if i < len(row) {
				m[k] = row[i].ToAny()
			} else {
				m[k] = nil
			}
		}
		out = append(out, m)
	}
	return out
}

// Executor compiles and executes safe read-only analytical SQL + delphi_score() macros against PostgreSQL.
type Executor struct {
	Store   *db.Store
	Search  Searcher
	Metrics *metrics.Registry
	Logger  *slog.Logger
}

func NewExecutor(store *db.Store, searcher Searcher) *Executor {
	return &Executor{Store: store, Search: searcher}
}

// QueryCollection runs a safe read-only SQL query over a single authorized collection (`records` & `links`).
func (e *Executor) QueryCollection(
	ctx context.Context,
	col AuthorizedCollection,
	readableCols []AuthorizedCollection,
	req QueryRequest,
) (*Result, error) {
	cat := BuildSingleCollectionCatalog(col, readableCols)
	return e.execute(ctx, "single", cat, req)
}

// QueryCrossCollection runs a safe read-only SQL query across all collections the caller can read.
func (e *Executor) QueryCrossCollection(
	ctx context.Context,
	readableCols []AuthorizedCollection,
	req QueryRequest,
) (*Result, error) {
	cat := BuildCrossCollectionCatalog(readableCols)
	return e.execute(ctx, "cross", cat, req)
}

func (e *Executor) execute(ctx context.Context, mode string, cat *Catalog, req QueryRequest) (res *Result, retErr error) {
	t0 := time.Now()
	defer func() {
		status := "ok"
		if retErr != nil {
			if errors.Is(retErr, ErrInvalid) || errors.Is(retErr, ErrForbidden) {
				status = "rejected"
			} else {
				status = "error"
			}
		}
		e.Metrics.ObserveSQL(mode, status, time.Since(t0))
	}()

	maxRows := req.MaxRows
	if maxRows <= 0 {
		maxRows = DefaultQueryRows
	}
	if maxRows > MaxQueryRows {
		maxRows = MaxQueryRows
	}
	timeoutMs := req.TimeoutMs
	if timeoutMs <= 0 {
		timeoutMs = DefaultTimeoutMs
	}
	if timeoutMs < 100 {
		timeoutMs = 100
	}
	if timeoutMs > MaxTimeoutMs {
		timeoutMs = MaxTimeoutMs
	}

	plan, err := CompileWithParams(cat, req.SQL, req.Params)
	if err != nil {
		return nil, err
	}

	// Evaluate all extracted delphi_score(...) / semantic macros concurrently BEFORE opening the PG read-only tx.
	macroResults, macroCoverages, err := e.evalMacros(ctx, plan.Macros)
	if err != nil {
		return nil, err
	}

	compiled, err := plan.Finalize(macroResults, maxRows)
	if err != nil {
		return nil, err
	}

	tx, err := e.beginReadOnlyTx(ctx, timeoutMs)
	if err != nil {
		return nil, mapPGError(err)
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, compiled.SQL, compiled.Args...)
	if err != nil {
		return nil, mapPGError(err)
	}
	defer rows.Close()

	fds := rows.FieldDescriptions()
	cols := make([]Column, len(fds))
	for i, fd := range fds {
		cols[i] = Column{
			Name: string(fd.Name),
			Type: pgOIDTypeName(fd.DataTypeOID),
		}
	}

	decodedRows := make([][]Cell, 0, min(maxRows, 64))
	totalBytes := 0
	truncated := false

	for rows.Next() {
		if len(decodedRows) >= maxRows {
			truncated = true
			break
		}
		vals, err := rows.Values()
		if err != nil {
			return nil, mapPGError(err)
		}
		cells := make([]Cell, len(vals))
		rowBytes := 2
		for i, v := range vals {
			oid := uint32(0)
			if i < len(fds) {
				oid = fds[i].DataTypeOID
			}
			cell := convertPGValue(v, oid)
			cells[i] = cell
			rowBytes += estimateCellBytes(cell) + 2
		}
		if len(decodedRows) > 0 && totalBytes+rowBytes > MaxQueryBytes {
			truncated = true
			break
		}
		totalBytes += rowBytes
		decodedRows = append(decodedRows, cells)
	}
	if err := rows.Err(); err != nil {
		return nil, mapPGError(err)
	}

	exhaustive := !truncated
	for _, mc := range macroCoverages {
		if !mc.Exhaustive {
			exhaustive = false
			break
		}
	}
	return &Result{
		Columns:    cols,
		Rows:       decodedRows,
		RowCount:   len(decodedRows),
		Truncated:  truncated,
		Exhaustive: exhaustive,
		Coverage:   macroCoverages,
		TimingMs:   int(time.Since(t0).Milliseconds()),
	}, nil
}

// beginReadOnlyTx starts a READ ONLY transaction with statement_timeout set.
// When a dedicated read-only standby pool is configured and temporarily unreachable before
// query execution (e.g. standby scaling, reboot, or switchover), it transparently falls back
// to a READ ONLY transaction on the primary pool and increments delphi_sql_ro_fallback_total.
func (e *Executor) beginReadOnlyTx(ctx context.Context, timeoutMs int) (pgx.Tx, error) {
	if e.Store == nil {
		return nil, fmt.Errorf("database pool is not initialized")
	}
	roPool := e.Store.DedicatedReadOnlyPool()
	rwPool := e.Store.Pool
	if roPool == nil {
		if rwPool == nil {
			return nil, fmt.Errorf("database pool is not initialized")
		}
		return beginConfiguredReadOnlyTx(ctx, rwPool, timeoutMs)
	}
	tx, err := beginConfiguredReadOnlyTx(ctx, roPool, timeoutMs)
	if err == nil {
		return tx, nil
	}
	if rwPool == nil || !shouldFallbackFromReadOnly(ctx, err) {
		return nil, err
	}
	logger := e.Logger
	if logger == nil {
		logger = slog.Default()
	}
	logger.Warn("readonly standby pool unavailable for analytical SQL; falling back to primary READ ONLY transaction", "err", err)
	e.Metrics.IncSQLROFallback()
	return beginConfiguredReadOnlyTx(ctx, rwPool, timeoutMs)
}

func beginConfiguredReadOnlyTx(ctx context.Context, pool *pgxpool.Pool, timeoutMs int) (pgx.Tx, error) {
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL statement_timeout = '%dms'", timeoutMs)); err != nil {
		_ = tx.Rollback(ctx)
		return nil, err
	}
	_, _ = tx.Exec(ctx, `SET LOCAL plan_cache_mode = force_custom_plan`)
	return tx, nil
}

func shouldFallbackFromReadOnly(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		// Fall back on PostgreSQL connection exceptions (08xxx) or standby shutdown/startup/recovery (57P01-57P03).
		// Never mask SQL syntax, authentication (28xxx), or permission (42501) errors.
		if strings.HasPrefix(pgErr.Code, "08") ||
			pgErr.Code == "57P01" || pgErr.Code == "57P02" || pgErr.Code == "57P03" {
			return true
		}
		return false
	}
	return true
}

func (e *Executor) evalMacros(ctx context.Context, macros []SearchMacro) ([][]ScoredRecord, []MacroCoverage, error) {
	if len(macros) == 0 {
		return nil, nil, nil
	}

	mCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	out := make([][]ScoredRecord, len(macros))
	covs := make([]MacroCoverage, len(macros))
	errs := make([]error, len(macros))
	var wg sync.WaitGroup

	for i, m := range macros {
		wg.Add(1)
		go func(idx int, macro SearchMacro) {
			defer wg.Done()
			covs[idx] = MacroCoverage{
				Macro:      macro.Kind,
				Collection: macro.Collection,
			}
			switch macro.Kind {
			case "similar":
				recs, cov, err := e.evalSimilarMacro(mCtx, macro)
				if err != nil {
					errs[idx] = err
					cancel()
					return
				}
				out[idx] = recs
				covs[idx].SemanticCoverage = cov
				return
			case "neighbors":
				recs, cov, err := e.evalNeighborsMacro(mCtx, macro)
				if err != nil {
					errs[idx] = err
					cancel()
					return
				}
				out[idx] = recs
				covs[idx].SemanticCoverage = cov
				return
			case "cluster":
				recs, cov, err := e.evalClusterMacro(mCtx, macro)
				if err != nil {
					errs[idx] = err
					cancel()
					return
				}
				out[idx] = recs
				covs[idx].SemanticCoverage = cov
				return
			case "deduplicate":
				recs, cov, err := e.evalDeduplicateMacro(mCtx, macro)
				if err != nil {
					errs[idx] = err
					cancel()
					return
				}
				out[idx] = recs
				covs[idx].SemanticCoverage = cov
				return
			case "fuzzy":
				recs, cov, err := e.evalFuzzyMacro(mCtx, macro)
				if err != nil {
					errs[idx] = err
					cancel()
					return
				}
				out[idx] = recs
				covs[idx].SemanticCoverage = cov
				return
			}

			// Default: "score" (delphi_score / delphi_match)
			if e.Search == nil {
				errs[idx] = fmt.Errorf("%w: delphi_score() requires search engine", ErrInvalid)
				cancel()
				return
			}
			_, prof, err := macro.AuthCol.Collection.ResolveProfile(macro.Profile)
			if err != nil {
				errs[idx] = fmt.Errorf("%w: %v", ErrInvalid, err)
				cancel()
				return
			}

			// Pillar 3: Lift 250-result cap using exhaustive full-collection scoring when backed by *search.Engine!
			if eng, ok := e.Search.(*search.Engine); ok && eng != nil && e.Store != nil && e.Store.Pool != nil {
				exScores, cov, err := eng.ScoreExhaustive(mCtx, macro.AuthCol.Collection, macro.AuthCol.MandatoryFilter, macro.Query, macro.Profile, 25000)
				if err != nil {
					if errors.Is(err, search.ErrBadRequest) {
						errs[idx] = fmt.Errorf("%w: %v", ErrInvalid, err)
					} else {
						errs[idx] = err
					}
					cancel()
					return
				}
				recs := make([]ScoredRecord, len(exScores))
				for j, s := range exScores {
					recs[j] = ScoredRecord{ExternalID: s.ExternalID, Score: s.Score}
				}
				out[idx] = recs
				covs[idx].SemanticCoverage = cov
				return
			}

			// Fallback for unit-test mock Searcher
			view := "ids_only"
			if prof.JudgeProvider != "" && prof.JudgeProvider != "none" {
				view = "compact"
			}
			q := macro.Query
			resp, err := e.Search.Search(mCtx, macro.AuthCol.Collection, search.Request{
				Profile:         macro.Profile,
				Query:           &q,
				Target:          "records",
				Limit:           250,
				View:            view,
				MandatoryFilter: macro.AuthCol.MandatoryFilter,
				ScopeHash:       macro.AuthCol.ScopeHash,
			})
			if err != nil {
				if errors.Is(err, search.ErrBadRequest) {
					errs[idx] = fmt.Errorf("%w: %v", ErrInvalid, err)
				} else {
					errs[idx] = err
				}
				cancel()
				return
			}
			byID := make(map[string]float64, len(resp.Hits))
			order := make([]string, 0, len(resp.Hits))
			for _, h := range resp.Hits {
				if prev, ok := byID[h.RecordExternalID]; ok {
					if h.Score > prev {
						byID[h.RecordExternalID] = h.Score
					}
					continue
				}
				byID[h.RecordExternalID] = h.Score
				order = append(order, h.RecordExternalID)
			}
			recs := make([]ScoredRecord, 0, len(order))
			for _, id := range order {
				recs = append(recs, ScoredRecord{ExternalID: id, Score: byID[id]})
			}
			out[idx] = recs
			cov := db.SemanticCoverage{
				Eligible:  int64(len(order)),
				Processed: int64(len(order)),
				Limit:     250,
				Capped:    len(resp.Hits) >= 250,
			}
			if resp.Execution.Degraded {
				cov.AddDegradedLeg("search_degraded")
			}
			cov.Finalize()
			covs[idx].SemanticCoverage = cov
		}(i, m)
	}
	wg.Wait()

	for _, err := range errs {
		if err != nil {
			return nil, nil, err
		}
	}
	return out, covs, nil
}

func mapPGError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w: %v", ErrTimeout, err)
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		if pgErr.Code == "57014" {
			return fmt.Errorf("%w: %s", ErrTimeout, pgErr.Message)
		}
		if strings.HasPrefix(pgErr.Code, "22") || strings.HasPrefix(pgErr.Code, "42") {
			return fmt.Errorf("%w: %s", ErrInvalid, pgErr.Message)
		}
	}
	return err
}

func convertPGValue(v any, oid uint32) Cell {
	if v == nil {
		return Cell{Kind: "null"}
	}
	switch x := v.(type) {
	case bool:
		b := x
		return Cell{Kind: "bool", BoolValue: &b}
	case int16:
		s := strconv.FormatInt(int64(x), 10)
		return Cell{Kind: "int", IntValue: &s}
	case int32:
		s := strconv.FormatInt(int64(x), 10)
		return Cell{Kind: "int", IntValue: &s}
	case int64:
		s := strconv.FormatInt(x, 10)
		return Cell{Kind: "int", IntValue: &s}
	case uint32:
		s := strconv.FormatUint(uint64(x), 10)
		return Cell{Kind: "int", IntValue: &s}
	case float32:
		f := float64(x)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			s := strconv.FormatFloat(f, 'g', -1, 64)
			return Cell{Kind: "string", StringValue: &s}
		}
		return Cell{Kind: "float", FloatValue: &f}
	case float64:
		f := x
		if math.IsNaN(f) || math.IsInf(f, 0) {
			s := strconv.FormatFloat(f, 'g', -1, 64)
			return Cell{Kind: "string", StringValue: &s}
		}
		return Cell{Kind: "float", FloatValue: &f}
	case pgtype.Numeric:
		if !x.Valid || x.NaN || x.InfinityModifier != pgtype.Finite {
			return Cell{Kind: "null"}
		}
		if fv, err := x.Float64Value(); err == nil && fv.Valid {
			f := fv.Float64
			return Cell{Kind: "float", FloatValue: &f}
		}
		raw, err := x.MarshalJSON()
		if err == nil {
			s := string(raw)
			return Cell{Kind: "string", StringValue: &s}
		}
		return Cell{Kind: "null"}
	case time.Time:
		t := x.UTC()
		return Cell{Kind: "timestamp", TimeValue: &t}
	case pgtype.Interval:
		if !x.Valid {
			return Cell{Kind: "null"}
		}
		s := fmt.Sprintf("%d mons %d days %d us", x.Months, x.Days, x.Microseconds)
		return Cell{Kind: "string", StringValue: &s}
	case string:
		if oid == pgtype.JSONOID || oid == pgtype.JSONBOID {
			s := x
			return Cell{Kind: "json", JSONValue: &s}
		}
		s := x
		return Cell{Kind: "string", StringValue: &s}
	case []byte:
		s := string(x)
		if oid == pgtype.JSONOID || oid == pgtype.JSONBOID {
			return Cell{Kind: "json", JSONValue: &s}
		}
		return Cell{Kind: "string", StringValue: &s}
	case [16]byte:
		s := uuid.UUID(x).String()
		return Cell{Kind: "string", StringValue: &s}
	case []string:
		cp := make([]string, len(x))
		copy(cp, x)
		return Cell{Kind: "strings", Strings: cp}
	case []any:
		if oid == pgtype.JSONOID || oid == pgtype.JSONBOID {
			b, _ := json.Marshal(x)
			s := string(b)
			return Cell{Kind: "json", JSONValue: &s}
		}
		// Convert PostgreSQL array (e.g. text[] decoded as []any by pgx Values()) into []string if all strings/nulls, else JSON.
		allStr := true
		strs := make([]string, 0, len(x))
		for _, elem := range x {
			switch ev := elem.(type) {
			case string:
				strs = append(strs, ev)
			case nil:
				strs = append(strs, "")
			default:
				allStr = false
			}
		}
		if allStr {
			return Cell{Kind: "strings", Strings: strs}
		}
		b, _ := json.Marshal(x)
		s := string(b)
		return Cell{Kind: "json", JSONValue: &s}
	case map[string]any:
		b, _ := json.Marshal(x)
		s := string(b)
		return Cell{Kind: "json", JSONValue: &s}
	default:
		b, err := json.Marshal(x)
		if err == nil {
			s := string(b)
			if len(s) > 0 && (s[0] == '{' || s[0] == '[') {
				return Cell{Kind: "json", JSONValue: &s}
			}
		}
		s := fmt.Sprintf("%v", x)
		return Cell{Kind: "string", StringValue: &s}
	}
}

func estimateCellBytes(c Cell) int {
	switch c.Kind {
	case "null":
		return 4
	case "bool":
		return 5
	case "int":
		if c.IntValue != nil {
			return len(*c.IntValue) + 2
		}
		return 2
	case "float":
		return 16
	case "timestamp":
		return 32
	case "string":
		if c.StringValue != nil {
			return len(*c.StringValue) + 2
		}
		return 2
	case "json":
		if c.JSONValue != nil {
			return len(*c.JSONValue) + 2
		}
		return 2
	case "strings":
		n := 2
		for _, s := range c.Strings {
			n += len(s) + 3
		}
		return n
	default:
		return 8
	}
}

func pgOIDTypeName(oid uint32) string {
	switch oid {
	case pgtype.BoolOID:
		return "boolean"
	case pgtype.Int2OID:
		return "smallint"
	case pgtype.Int4OID:
		return "integer"
	case pgtype.Int8OID:
		return "bigint"
	case pgtype.Float4OID:
		return "real"
	case pgtype.Float8OID:
		return "double precision"
	case pgtype.NumericOID:
		return "numeric"
	case pgtype.TextOID, pgtype.VarcharOID, pgtype.BPCharOID, pgtype.NameOID:
		return "text"
	case pgtype.TextArrayOID, pgtype.VarcharArrayOID:
		return "text[]"
	case pgtype.Int4ArrayOID:
		return "integer[]"
	case pgtype.Int8ArrayOID:
		return "bigint[]"
	case pgtype.DateOID:
		return "date"
	case pgtype.TimestampOID:
		return "timestamp"
	case pgtype.TimestamptzOID:
		return "timestamptz"
	case pgtype.IntervalOID:
		return "interval"
	case pgtype.JSONOID:
		return "json"
	case pgtype.JSONBOID:
		return "jsonb"
	case pgtype.UUIDOID:
		return "uuid"
	default:
		return "text"
	}
}
