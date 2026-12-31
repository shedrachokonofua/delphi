package sqlquery

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	pgvector "github.com/pgvector/pgvector-go"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/fuzzy"
)

func (c *compiler) resolveMacroCollection(name string) (*AuthorizedCollection, error) {
	ac, ok := c.catalog.ColsByLookup[strings.ToLower(strings.TrimSpace(name))]
	if !ok {
		return nil, fmt.Errorf("%w: unknown or unauthorized collection %q", ErrInvalid, name)
	}
	return ac, nil
}

func rejectMacroClauses(fc *FuncCallExpr) error {
	if fc.Filter != nil || fc.Over != nil || fc.Distinct || fc.Star || len(fc.OrderBy) > 0 {
		return fmt.Errorf("%w: %s() does not accept DISTINCT, *, ORDER BY, FILTER, or OVER", ErrInvalid, fc.Name)
	}
	return nil
}

// delphi_match('query' [, threshold]) | delphi_match('col', 'query' [, threshold])
// Compiles to an index-pushed boolean predicate against exhaustive delphi_score().
func (c *compiler) compileDelphiMatchMacro(fc *FuncCallExpr, scope *selectScope) (string, error) {
	if err := rejectMacroClauses(fc); err != nil {
		return "", err
	}
	var targetCol *AuthorizedCollection
	var queryStr string
	threshold := 0.001
	var err error

	if c.catalog.SingleCollection {
		targetCol = c.catalog.PrimaryCol
		switch len(fc.Args) {
		case 1:
			qv, ok, aerr := c.extractStringArg(fc.Args[0])
			if aerr != nil {
				return "", aerr
			}
			if !ok {
				return "", fmt.Errorf("%w: delphi_match('query' [, threshold]) requires string literal or :param query", ErrInvalid)
			}
			queryStr = qv
		case 2:
			qv, ok0, aerr := c.extractStringArg(fc.Args[0])
			if aerr != nil {
				return "", aerr
			}
			th, ok1, terr := c.extractNumericArg(fc.Args[1])
			if terr != nil {
				return "", terr
			}
			if !ok0 || !ok1 {
				return "", fmt.Errorf("%w: delphi_match('query', threshold) requires string literal/:param query and numeric literal/:param threshold", ErrInvalid)
			}
			queryStr = qv
			threshold = th
		default:
			return "", fmt.Errorf("%w: delphi_match() takes 1 or 2 args in single-collection SQL", ErrInvalid)
		}
	} else {
		switch len(fc.Args) {
		case 2:
			cv, ok0, cerr := c.extractStringArg(fc.Args[0])
			if cerr != nil {
				return "", cerr
			}
			qv, ok1, qerr := c.extractStringArg(fc.Args[1])
			if qerr != nil {
				return "", qerr
			}
			if !ok0 || !ok1 {
				return "", fmt.Errorf("%w: delphi_match('col', 'query' [, threshold]) requires string literals or :params", ErrInvalid)
			}
			targetCol, err = c.resolveMacroCollection(cv)
			if err != nil {
				return "", err
			}
			queryStr = qv
		case 3:
			cv, ok0, cerr := c.extractStringArg(fc.Args[0])
			if cerr != nil {
				return "", cerr
			}
			qv, ok1, qerr := c.extractStringArg(fc.Args[1])
			if qerr != nil {
				return "", qerr
			}
			th, ok2, terr := c.extractNumericArg(fc.Args[2])
			if terr != nil {
				return "", terr
			}
			if !ok0 || !ok1 || !ok2 {
				return "", fmt.Errorf("%w: delphi_match('col', 'query', threshold) requires string literals/:params and numeric threshold", ErrInvalid)
			}
			targetCol, err = c.resolveMacroCollection(cv)
			if err != nil {
				return "", err
			}
			queryStr = qv
			threshold = th
		default:
			return "", fmt.Errorf("%w: delphi_match() takes 2 or 3 args in cross-collection SQL", ErrInvalid)
		}
	}

	idSQL, err := inferExternalIDExpr(scope, targetCol.Collection.ID)
	if err != nil {
		return "", err
	}
	slot, err := c.registerMacro(targetCol, queryStr, "")
	if err != nil {
		return "", err
	}
	pThresh, err := c.pushArg(threshold)
	if err != nil {
		return "", err
	}
	semCTE := quoteIdent(fmt.Sprintf("%ssem_%d", internalPrefix, slot))
	semMapCTE := quoteIdent(fmt.Sprintf("%ssem_%d_map", internalPrefix, slot))
	scoreSQL := fmt.Sprintf(`COALESCE(((SELECT scores FROM %s) ->> %s)::double precision, 0.0)`, semMapCTE, idSQL)
	if threshold > 0 {
		return fmt.Sprintf("(%s = ANY(SELECT external_id FROM %s) AND %s >= %s)", idSQL, semCTE, scoreSQL, pThresh), nil
	}
	return fmt.Sprintf("(%s >= %s)", scoreSQL, pThresh), nil
}

// delphi_similar('seed_external_id') | delphi_similar('col', 'seed_external_id')
func (c *compiler) compileDelphiSimilarMacro(fc *FuncCallExpr, scope *selectScope) (string, error) {
	if err := rejectMacroClauses(fc); err != nil {
		return "", err
	}
	var targetCol *AuthorizedCollection
	var seedID string
	var err error
	if c.catalog.SingleCollection {
		if len(fc.Args) != 1 {
			return "", fmt.Errorf("%w: delphi_similar('external_id') takes 1 argument", ErrInvalid)
		}
		sv, ok, serr := c.extractStringArg(fc.Args[0])
		if serr != nil {
			return "", serr
		}
		if !ok || strings.TrimSpace(sv) == "" {
			return "", fmt.Errorf("%w: delphi_similar() requires non-empty string literal or :param external_id", ErrInvalid)
		}
		targetCol = c.catalog.PrimaryCol
		seedID = strings.TrimSpace(sv)
	} else {
		if len(fc.Args) != 2 {
			return "", fmt.Errorf("%w: delphi_similar('col', 'external_id') takes 2 arguments", ErrInvalid)
		}
		cv, ok0, cerr := c.extractStringArg(fc.Args[0])
		if cerr != nil {
			return "", cerr
		}
		sv, ok1, serr := c.extractStringArg(fc.Args[1])
		if serr != nil {
			return "", serr
		}
		if !ok0 || !ok1 || strings.TrimSpace(sv) == "" {
			return "", fmt.Errorf("%w: delphi_similar('col', 'external_id') requires string literals or :params", ErrInvalid)
		}
		targetCol, err = c.resolveMacroCollection(cv)
		if err != nil {
			return "", err
		}
		seedID = strings.TrimSpace(sv)
	}
	idSQL, err := inferExternalIDExpr(scope, targetCol.Collection.ID)
	if err != nil {
		return "", err
	}
	slot, err := c.registerGenericMacro(SearchMacro{
		Kind:             "similar",
		Collection:       targetCol.Collection.Name,
		AuthCol:          targetCol,
		TargetExternalID: seedID,
	})
	if err != nil {
		return "", err
	}
	semMapCTE := quoteIdent(fmt.Sprintf("%ssem_%d_map", internalPrefix, slot))
	return fmt.Sprintf(`COALESCE(((SELECT scores FROM %s) ->> %s)::double precision, 0.0)`, semMapCTE, idSQL), nil
}

// delphi_neighbors('seed_external_id' [, hops]) | delphi_neighbors('col', 'seed_external_id' [, hops])
func (c *compiler) compileDelphiNeighborsMacro(fc *FuncCallExpr, scope *selectScope) (string, error) {
	if err := rejectMacroClauses(fc); err != nil {
		return "", err
	}
	var targetCol *AuthorizedCollection
	var seedID string
	hops := 2
	var err error
	if c.catalog.SingleCollection {
		targetCol = c.catalog.PrimaryCol
		switch len(fc.Args) {
		case 1:
			sv, ok, serr := c.extractStringArg(fc.Args[0])
			if serr != nil {
				return "", serr
			}
			if !ok {
				return "", fmt.Errorf("%w: delphi_neighbors('external_id' [, hops]) requires string literal or :param", ErrInvalid)
			}
			seedID = strings.TrimSpace(sv)
		case 2:
			sv, ok0, serr := c.extractStringArg(fc.Args[0])
			if serr != nil {
				return "", serr
			}
			hv, ok1, herr := c.extractNumericArg(fc.Args[1])
			if herr != nil {
				return "", herr
			}
			if !ok0 || !ok1 {
				return "", fmt.Errorf("%w: delphi_neighbors('external_id', hops) requires string literal/:param and integer hops", ErrInvalid)
			}
			seedID = strings.TrimSpace(sv)
			hops = int(hv)
		default:
			return "", fmt.Errorf("%w: delphi_neighbors() takes 1 or 2 args", ErrInvalid)
		}
	} else {
		switch len(fc.Args) {
		case 2:
			cv, ok0, cerr := c.extractStringArg(fc.Args[0])
			if cerr != nil {
				return "", cerr
			}
			sv, ok1, serr := c.extractStringArg(fc.Args[1])
			if serr != nil {
				return "", serr
			}
			if !ok0 || !ok1 {
				return "", fmt.Errorf("%w: delphi_neighbors('col', 'external_id' [, hops]) requires string literals or :params", ErrInvalid)
			}
			targetCol, err = c.resolveMacroCollection(cv)
			if err != nil {
				return "", err
			}
			seedID = strings.TrimSpace(sv)
		case 3:
			cv, ok0, cerr := c.extractStringArg(fc.Args[0])
			if cerr != nil {
				return "", cerr
			}
			sv, ok1, serr := c.extractStringArg(fc.Args[1])
			if serr != nil {
				return "", serr
			}
			hv, ok2, herr := c.extractNumericArg(fc.Args[2])
			if herr != nil {
				return "", herr
			}
			if !ok0 || !ok1 || !ok2 {
				return "", fmt.Errorf("%w: delphi_neighbors('col', 'external_id', hops) requires string literals/:params and integer hops", ErrInvalid)
			}
			targetCol, err = c.resolveMacroCollection(cv)
			if err != nil {
				return "", err
			}
			seedID = strings.TrimSpace(sv)
			hops = int(hv)
		default:
			return "", fmt.Errorf("%w: delphi_neighbors() takes 2 or 3 args in cross-collection SQL", ErrInvalid)
		}
	}
	if seedID == "" {
		return "", fmt.Errorf("%w: delphi_neighbors() requires non-empty external_id", ErrInvalid)
	}
	if hops < 1 {
		hops = 1
	}
	if hops > 2 {
		hops = 2
	}
	idSQL, err := inferExternalIDExpr(scope, targetCol.Collection.ID)
	if err != nil {
		return "", err
	}
	slot, err := c.registerGenericMacro(SearchMacro{
		Kind:             "neighbors",
		Collection:       targetCol.Collection.Name,
		AuthCol:          targetCol,
		TargetExternalID: seedID,
		Hops:             hops,
	})
	if err != nil {
		return "", err
	}
	semMapCTE := quoteIdent(fmt.Sprintf("%ssem_%d_map", internalPrefix, slot))
	return fmt.Sprintf(`COALESCE(((SELECT scores FROM %s) ->> %s)::double precision, 0.0)`, semMapCTE, idSQL), nil
}

// delphi_cluster(k) | delphi_cluster('col', k) -> integer cluster id (0..k-1, or -1 if unembedded)
func (c *compiler) compileDelphiClusterMacro(fc *FuncCallExpr, scope *selectScope) (string, error) {
	if err := rejectMacroClauses(fc); err != nil {
		return "", err
	}
	var targetCol *AuthorizedCollection
	var k int
	var err error
	if c.catalog.SingleCollection {
		if len(fc.Args) != 1 {
			return "", fmt.Errorf("%w: delphi_cluster(k) takes 1 integer argument", ErrInvalid)
		}
		kv, ok, kerr := c.extractNumericArg(fc.Args[0])
		if kerr != nil {
			return "", kerr
		}
		if !ok || kv < 1 || kv > 64 {
			return "", fmt.Errorf("%w: delphi_cluster(k) requires 1 <= k <= 64", ErrInvalid)
		}
		targetCol = c.catalog.PrimaryCol
		k = int(kv)
	} else {
		if len(fc.Args) != 2 {
			return "", fmt.Errorf("%w: delphi_cluster('col', k) takes 2 arguments", ErrInvalid)
		}
		cv, ok0, cerr := c.extractStringArg(fc.Args[0])
		if cerr != nil {
			return "", cerr
		}
		kv, ok1, kerr := c.extractNumericArg(fc.Args[1])
		if kerr != nil {
			return "", kerr
		}
		if !ok0 || !ok1 || kv < 1 || kv > 64 {
			return "", fmt.Errorf("%w: delphi_cluster('col', k) requires collection string/:param and 1 <= k <= 64", ErrInvalid)
		}
		targetCol, err = c.resolveMacroCollection(cv)
		if err != nil {
			return "", err
		}
		k = int(kv)
	}
	idSQL, err := inferExternalIDExpr(scope, targetCol.Collection.ID)
	if err != nil {
		return "", err
	}
	slot, err := c.registerGenericMacro(SearchMacro{
		Kind:       "cluster",
		Collection: targetCol.Collection.Name,
		AuthCol:    targetCol,
		K:          k,
	})
	if err != nil {
		return "", err
	}
	semMapCTE := quoteIdent(fmt.Sprintf("%ssem_%d_map", internalPrefix, slot))
	return fmt.Sprintf(`COALESCE(((SELECT scores FROM %s) ->> %s)::integer, -1)`, semMapCTE, idSQL), nil
}

// delphi_deduplicate([threshold]) | delphi_deduplicate('col' [, threshold]) -> boolean (true = canonical)
func (c *compiler) compileDelphiDeduplicateMacro(fc *FuncCallExpr, scope *selectScope) (string, error) {
	if err := rejectMacroClauses(fc); err != nil {
		return "", err
	}
	var targetCol *AuthorizedCollection
	threshold := 0.92
	var err error
	if c.catalog.SingleCollection {
		targetCol = c.catalog.PrimaryCol
		switch len(fc.Args) {
		case 0:
		case 1:
			tv, ok, terr := c.extractNumericArg(fc.Args[0])
			if terr != nil {
				return "", terr
			}
			if !ok || tv <= 0 || tv > 1.0 {
				return "", fmt.Errorf("%w: delphi_deduplicate(threshold) requires 0 < threshold <= 1.0", ErrInvalid)
			}
			threshold = tv
		default:
			return "", fmt.Errorf("%w: delphi_deduplicate([threshold]) takes 0 or 1 argument", ErrInvalid)
		}
	} else {
		switch len(fc.Args) {
		case 1:
			cv, ok, cerr := c.extractStringArg(fc.Args[0])
			if cerr != nil {
				return "", cerr
			}
			if !ok {
				return "", fmt.Errorf("%w: delphi_deduplicate('col' [, threshold]) requires collection string or :param", ErrInvalid)
			}
			targetCol, err = c.resolveMacroCollection(cv)
			if err != nil {
				return "", err
			}
		case 2:
			cv, ok0, cerr := c.extractStringArg(fc.Args[0])
			if cerr != nil {
				return "", cerr
			}
			tv, ok1, terr := c.extractNumericArg(fc.Args[1])
			if terr != nil {
				return "", terr
			}
			if !ok0 || !ok1 || tv <= 0 || tv > 1.0 {
				return "", fmt.Errorf("%w: delphi_deduplicate('col', threshold) requires collection string/:param and 0 < threshold <= 1.0", ErrInvalid)
			}
			targetCol, err = c.resolveMacroCollection(cv)
			if err != nil {
				return "", err
			}
			threshold = tv
		default:
			return "", fmt.Errorf("%w: delphi_deduplicate() takes 1 or 2 args in cross-collection SQL", ErrInvalid)
		}
	}
	idSQL, err := inferExternalIDExpr(scope, targetCol.Collection.ID)
	if err != nil {
		return "", err
	}
	slot, err := c.registerGenericMacro(SearchMacro{
		Kind:       "deduplicate",
		Collection: targetCol.Collection.Name,
		AuthCol:    targetCol,
		Threshold:  threshold,
	})
	if err != nil {
		return "", err
	}
	semMapCTE := quoteIdent(fmt.Sprintf("%ssem_%d_map", internalPrefix, slot))
	return fmt.Sprintf(`(COALESCE(((SELECT scores FROM %s) ->> %s)::double precision, 1.0) >= 0.5)`, semMapCTE, idSQL), nil
}

// delphi_fuzzy('field', 'query' [, threshold [, 'match_mode']])
// delphi_fuzzy('col', 'field', 'query' [, threshold [, 'match_mode']])
// Returns double precision similarity score (0..1), resolving aliases & canonical entities.
func (c *compiler) compileDelphiFuzzyMacro(fc *FuncCallExpr, scope *selectScope) (string, error) {
	if err := rejectMacroClauses(fc); err != nil {
		return "", err
	}
	var targetCol *AuthorizedCollection
	var fieldName, queryStr, matchMode string
	threshold := 0.0
	var err error

	argOffset := 0
	if c.catalog.SingleCollection {
		targetCol = c.catalog.PrimaryCol
		if len(fc.Args) < 2 || len(fc.Args) > 4 {
			return "", fmt.Errorf("%w: delphi_fuzzy('field', 'query' [, threshold [, 'match_mode']]) takes 2 to 4 arguments", ErrInvalid)
		}
	} else {
		if len(fc.Args) < 3 || len(fc.Args) > 5 {
			return "", fmt.Errorf("%w: delphi_fuzzy('col', 'field', 'query' [, threshold [, 'match_mode']]) takes 3 to 5 arguments", ErrInvalid)
		}
		cv, ok, cerr := c.extractStringArg(fc.Args[0])
		if cerr != nil {
			return "", cerr
		}
		if !ok {
			return "", fmt.Errorf("%w: delphi_fuzzy() first arg in cross-collection SQL must be collection string literal or :param", ErrInvalid)
		}
		targetCol, err = c.resolveMacroCollection(cv)
		if err != nil {
			return "", err
		}
		argOffset = 1
	}

	fv, okF, ferr := c.extractStringArg(fc.Args[argOffset])
	if ferr != nil {
		return "", ferr
	}
	qv, okQ, qerr := c.extractStringArg(fc.Args[argOffset+1])
	if qerr != nil {
		return "", qerr
	}
	if !okF || !okQ || strings.TrimSpace(fv) == "" || strings.TrimSpace(qv) == "" {
		return "", fmt.Errorf("%w: delphi_fuzzy() requires non-empty string literal or :param field and query", ErrInvalid)
	}
	fieldName = strings.TrimSpace(fv)
	queryStr = strings.TrimSpace(qv)

	if len(fc.Args) > argOffset+2 {
		th, okT, terr := c.extractNumericArg(fc.Args[argOffset+2])
		if terr != nil {
			return "", terr
		}
		if !okT || th <= 0 || th > 1.0 {
			return "", fmt.Errorf("%w: delphi_fuzzy() threshold must be numeric in (0, 1]", ErrInvalid)
		}
		threshold = th
	}
	if len(fc.Args) > argOffset+3 {
		mv, okM, merr := c.extractStringArg(fc.Args[argOffset+3])
		if merr != nil {
			return "", merr
		}
		if !okM {
			return "", fmt.Errorf("%w: delphi_fuzzy() match_mode must be a string literal or :param", ErrInvalid)
		}
		matchMode = strings.TrimSpace(mv)
	}

	idSQL, err := inferExternalIDExpr(scope, targetCol.Collection.ID)
	if err != nil {
		return "", err
	}
	slot, err := c.registerGenericMacro(SearchMacro{
		Kind:       "fuzzy",
		Collection: targetCol.Collection.Name,
		AuthCol:    targetCol,
		Field:      fieldName,
		Query:      queryStr,
		Threshold:  threshold,
		MatchMode:  matchMode,
	})
	if err != nil {
		return "", err
	}
	semMapCTE := quoteIdent(fmt.Sprintf("%ssem_%d_map", internalPrefix, slot))
	return fmt.Sprintf(`COALESCE(((SELECT scores FROM %s) ->> %s)::double precision, 0.0)`, semMapCTE, idSQL), nil
}

func (e *Executor) evalFuzzyMacro(ctx context.Context, m SearchMacro) ([]ScoredRecord, db.SemanticCoverage, error) {
	cov := db.SemanticCoverage{Exhaustive: true}
	if e.Store == nil || e.Store.Pool == nil {
		return nil, cov, nil
	}
	fe := fuzzy.NewEngine(e.Store, e.Metrics)
	res, err := fe.ResolveFilter(ctx, m.AuthCol.Collection, fuzzy.FilterSpec{
		Field:     m.Field,
		Value:     m.Query,
		MatchMode: m.MatchMode,
		Threshold: m.Threshold,
		MetricOp:  "sql",
	}, m.AuthCol.MandatoryFilter)
	if err != nil {
		return nil, cov, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	out := make([]ScoredRecord, 0, len(res.MatchByExternalID))
	for ext, fm := range res.MatchByExternalID {
		out = append(out, ScoredRecord{ExternalID: ext, Score: fm.Similarity})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		return out[i].ExternalID < out[j].ExternalID
	})
	cov.Eligible = int64(len(out))
	cov.Processed = int64(len(out))
	cov.Limit = res.Limit
	cov.Capped = res.Truncated
	if res.FallbackUsed != "" {
		cov.AddDegradedLeg("fuzzy_fallback:" + res.FallbackUsed)
	}
	if res.Truncated {
		cov.AddDegradedLeg("fuzzy_candidate_limit")
	}
	cov.Finalize()
	return out, cov, nil
}

// --- Evaluators for Semantic SQL Macros ---

func (e *Executor) countAuthorizedRecordCoverage(ctx context.Context, ac *AuthorizedCollection) (eligible int64, embedded int64, err error) {
	if e.Store == nil || e.Store.Pool == nil || ac == nil || ac.Collection == nil {
		return 0, 0, nil
	}
	col := ac.Collection
	compiled, err := filter.CompilePredicateOnly(col, ac.MandatoryFilter, "r", "r", 1)
	if err != nil {
		return 0, 0, err
	}
	if err := e.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT count(*) FROM %s r WHERE NOT r.deleted AND (%s)`,
		col.RecordsTable(), compiled.SQL), compiled.Args...,
	).Scan(&eligible); err != nil {
		return 0, 0, err
	}
	if !col.HasManagedVectors() || col.ActiveGeneration == 0 || !col.HasPassages() {
		return eligible, 0, nil
	}
	embCompiled, err := filter.CompilePredicateOnly(col, ac.MandatoryFilter, "r", "r", 2)
	if err != nil {
		return eligible, 0, err
	}
	embArgs := append([]any{col.ActiveGeneration}, embCompiled.Args...)
	if err := e.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT count(DISTINCT b.record_id)
		FROM %s b
		JOIN %s r ON r.id = b.record_id
		WHERE b.generation_id = $1 AND NOT r.deleted AND (%s)`,
		col.BitsTable(), col.RecordsTable(), embCompiled.SQL), embArgs...,
	).Scan(&embedded); err != nil {
		return eligible, 0, err
	}
	return eligible, embedded, nil
}

func (e *Executor) evalSimilarMacro(ctx context.Context, m SearchMacro) ([]ScoredRecord, db.SemanticCoverage, error) {
	const similarCap = 25000
	cov := db.SemanticCoverage{Limit: similarCap}
	if e.Store == nil || e.Store.Pool == nil {
		cov.Finalize()
		return nil, cov, nil
	}
	col := m.AuthCol.Collection
	eligible, embedded, cerr := e.countAuthorizedRecordCoverage(ctx, m.AuthCol)
	if cerr != nil {
		return nil, cov, cerr
	}
	cov.Eligible = eligible
	cov.Unembedded = max(0, eligible-embedded)
	if !col.HasManagedVectors() || col.ActiveGeneration == 0 {
		cov.AddDegradedLeg("vector_unavailable")
		cov.Excluded = eligible
		cov.Finalize()
		return nil, cov, nil
	}
	compiled, err := filter.CompilePredicateOnly(col, m.AuthCol.MandatoryFilter, "r", "r", 3)
	if err != nil {
		return nil, cov, fmt.Errorf("%w: %v", ErrForbidden, err)
	}
	// Load seed vector enforcing MandatoryFilter
	seedArgs := append([]any{m.TargetExternalID, col.ActiveGeneration}, compiled.Args...)
	var seedHV pgvector.HalfVector
	err = e.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT v.embedding
		FROM %s r
		JOIN %s p ON p.set_id = r.current_set_id
		JOIN %s v ON v.generation_id = $2 AND v.passage_id = p.id
		WHERE r.external_id = $1 AND NOT r.deleted AND (%s)
		ORDER BY p.chunk_index ASC
		LIMIT 1`, col.RecordsTable(), col.PassagesTable(), col.VectorsTable(), compiled.SQL), seedArgs...,
	).Scan(&seedHV)
	if errors.Is(err, pgx.ErrNoRows) {
		cov.AddDegradedLeg("seed_missing_or_unembedded")
		cov.Excluded = eligible
		cov.Finalize()
		return nil, cov, nil
	}
	if err != nil {
		return nil, cov, err
	}

	// Score authorized records by exact FP16 cosine similarity (fetch cap+1 to detect truncation honestly)
	compiled2, err := filter.CompilePredicateOnly(col, m.AuthCol.MandatoryFilter, "r", "r", 3)
	if err != nil {
		return nil, cov, err
	}
	args := append([]any{seedHV, col.ActiveGeneration}, compiled2.Args...)
	rows, err := e.Store.Pool.Query(ctx, fmt.Sprintf(`
		SELECT r.external_id, MAX(1.0 - (v.embedding <=> $1)) AS cosine
		FROM %s r
		JOIN %s p ON p.set_id = r.current_set_id
		JOIN %s v ON v.generation_id = $2 AND v.passage_id = p.id
		WHERE NOT r.deleted AND (%s)
		GROUP BY r.external_id
		ORDER BY cosine DESC
		LIMIT %d`, col.RecordsTable(), col.PassagesTable(), col.VectorsTable(), compiled2.SQL, similarCap+1), args...)
	if err != nil {
		return nil, cov, err
	}
	defer rows.Close()
	var out []ScoredRecord
	seen := 0
	for rows.Next() {
		var ext string
		var cos float64
		if rows.Scan(&ext, &cos) == nil {
			seen++
			if seen > similarCap {
				cov.Capped = true
				break
			}
			if cos > 0 {
				out = append(out, ScoredRecord{ExternalID: ext, Score: cos})
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, cov, err
	}
	cov.Processed = int64(min(seen, similarCap))
	cov.Excluded = max(0, embedded-cov.Processed)
	cov.Finalize()
	return out, cov, nil
}

func (e *Executor) evalNeighborsMacro(ctx context.Context, m SearchMacro) ([]ScoredRecord, db.SemanticCoverage, error) {
	cov := db.SemanticCoverage{}
	if e.Store == nil || e.Store.Pool == nil {
		cov.Finalize()
		return nil, cov, nil
	}
	col := m.AuthCol.Collection
	hops := m.Hops
	if hops <= 0 {
		hops = 2
	}
	alpha := 0.15
	scores := map[string]float64{m.TargetExternalID: 1.0}
	frontier := []string{m.TargetExternalID}

	// Compile MandatoryFilter once so every traversed hop enforces NOT deleted + MandatoryFilter.
	srcScope, err := filter.CompilePredicateOnly(col, m.AuthCol.MandatoryFilter, "sr", "sr", 3)
	if err != nil {
		return nil, cov, fmt.Errorf("%w: %v", ErrForbidden, err)
	}
	dstScope, err := filter.CompilePredicateOnly(col, m.AuthCol.MandatoryFilter, "dr", "dr", 3)
	if err != nil {
		return nil, cov, fmt.Errorf("%w: %v", ErrForbidden, err)
	}

	// Verify seed node itself is authorized before traversing out from it.
	seedCheckArgs := append([]any{col.ID, []string{m.TargetExternalID}}, srcScope.Args...)
	var seedOK bool
	if err := e.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT EXISTS (
			SELECT 1 FROM %s sr
			WHERE sr.collection_id = $1 AND sr.external_id = ANY($2) AND NOT sr.deleted AND (%s)
		)`, col.RecordsTable(), srcScope.SQL), seedCheckArgs...).Scan(&seedOK); err != nil || !seedOK {
		if err != nil {
			return nil, cov, err
		}
		cov.AddDegradedLeg("seed_not_found")
		cov.Finalize()
		return nil, cov, nil
	}

	type edge struct {
		dst string
		w   float64
	}
	adj := map[string][]edge{}
	for hop := 0; hop < hops && len(frontier) > 0; hop++ {
		args := append([]any{col.ID, frontier}, srcScope.Args...)
		rows, err := e.Store.Pool.Query(ctx, fmt.Sprintf(`
			SELECT rl.src_external_id, rl.dst_external_id, rl.weight
			FROM record_links rl
			JOIN %s sr ON sr.external_id = rl.src_external_id AND NOT sr.deleted AND (%s)
			JOIN %s dr ON dr.external_id = rl.dst_external_id AND NOT dr.deleted AND (%s)
			WHERE rl.src_collection_id = $1 AND rl.dst_collection_id = $1 AND rl.src_external_id = ANY($2)
			UNION ALL
			SELECT rl.dst_external_id, rl.src_external_id, rl.weight * 0.7
			FROM record_links rl
			JOIN %s sr ON sr.external_id = rl.dst_external_id AND NOT sr.deleted AND (%s)
			JOIN %s dr ON dr.external_id = rl.src_external_id AND NOT dr.deleted AND (%s)
			WHERE rl.src_collection_id = $1 AND rl.dst_collection_id = $1 AND rl.dst_external_id = ANY($2)`,
			col.RecordsTable(), srcScope.SQL, col.RecordsTable(), dstScope.SQL,
			col.RecordsTable(), srcScope.SQL, col.RecordsTable(), dstScope.SQL,
		), args...)
		if err != nil {
			return nil, cov, err
		}
		nextSet := map[string]bool{}
		for rows.Next() {
			var src, dst string
			var w float64
			if rows.Scan(&src, &dst, &w) == nil {
				adj[src] = append(adj[src], edge{dst: dst, w: w})
				if _, seen := scores[dst]; !seen {
					nextSet[dst] = true
				}
			}
		}
		if rerr := rows.Err(); rerr != nil {
			rows.Close()
			return nil, cov, rerr
		}
		rows.Close()
		nextScores := map[string]float64{}
		for u, sc := range scores {
			nextScores[u] += alpha * sc
			es := adj[u]
			sumW := 0.0
			for _, ed := range es {
				sumW += ed.w
			}
			if sumW <= 0 {
				continue
			}
			for _, ed := range es {
				nextScores[ed.dst] += (1.0 - alpha) * sc * (ed.w / sumW)
			}
		}
		scores = nextScores
		frontier = frontier[:0]
		for ext := range nextSet {
			frontier = append(frontier, ext)
		}
	}

	out := make([]ScoredRecord, 0, len(scores))
	for ext, sc := range scores {
		if sc > 0 {
			out = append(out, ScoredRecord{ExternalID: ext, Score: sc})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Score > out[j].Score })
	cov.Eligible = int64(len(out))
	cov.Processed = int64(len(out))
	cov.Finalize()
	return out, cov, nil
}

type recordVec struct {
	extID string
	vec   []float32
}

func (e *Executor) loadAuthorizedRecordVectors(ctx context.Context, ac *AuthorizedCollection, maxRows int) ([]recordVec, bool, error) {
	if e.Store == nil || e.Store.Pool == nil || !ac.Collection.HasManagedVectors() || ac.Collection.ActiveGeneration == 0 {
		return nil, false, nil
	}
	col := ac.Collection
	compiled, err := filter.CompilePredicateOnly(col, ac.MandatoryFilter, "r", "r", 2)
	if err != nil {
		return nil, false, err
	}
	args := append([]any{col.ActiveGeneration}, compiled.Args...)
	rows, err := e.Store.Pool.Query(ctx, fmt.Sprintf(`
		SELECT DISTINCT ON (r.external_id) r.external_id, v.embedding
		FROM %s r
		JOIN %s p ON p.set_id = r.current_set_id
		JOIN %s v ON v.generation_id = $1 AND v.passage_id = p.id
		WHERE NOT r.deleted AND (%s)
		ORDER BY r.external_id ASC, p.chunk_index ASC
		LIMIT %d`, col.RecordsTable(), col.PassagesTable(), col.VectorsTable(), compiled.SQL, maxRows+1), args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var out []recordVec
	capped := false
	for rows.Next() {
		var ext string
		var hv pgvector.HalfVector
		if rows.Scan(&ext, &hv) == nil {
			if len(out) >= maxRows {
				capped = true
				break
			}
			out = append(out, recordVec{extID: ext, vec: normalizeF32(hv.Slice())})
		}
	}
	return out, capped, rows.Err()
}

// evalClusterMacro runs deterministic farthest-point spherical k-means over FP16 embeddings,
// honestly disclosing eligible, processed, excluded, unembedded, capped, and limit counts.
func (e *Executor) evalClusterMacro(ctx context.Context, m SearchMacro) ([]ScoredRecord, db.SemanticCoverage, error) {
	const clusterCap = 5000
	cov := db.SemanticCoverage{Limit: clusterCap}
	eligible, embedded, err := e.countAuthorizedRecordCoverage(ctx, m.AuthCol)
	if err != nil {
		return nil, cov, err
	}
	cov.Eligible = eligible
	cov.Unembedded = max(0, eligible-embedded)

	vecs, capped, err := e.loadAuthorizedRecordVectors(ctx, m.AuthCol, clusterCap)
	if err != nil {
		return nil, cov, err
	}
	if len(vecs) == 0 {
		if !m.AuthCol.Collection.HasManagedVectors() || m.AuthCol.Collection.ActiveGeneration == 0 {
			cov.AddDegradedLeg("vector_unavailable")
		}
		cov.Excluded = eligible
		cov.Finalize()
		return nil, cov, nil
	}
	cov.Processed = int64(len(vecs))
	cov.Capped = capped || embedded > int64(clusterCap)
	cov.Excluded = max(0, eligible-cov.Processed-cov.Unembedded)
	cov.Finalize()

	k := m.K
	if k > len(vecs) {
		k = len(vecs)
	}
	dim := len(vecs[0].vec)
	centroids := make([][]float32, 0, k)
	centroids = append(centroids, append([]float32(nil), vecs[0].vec...))
	for len(centroids) < k {
		bestIdx := 0
		bestMinSim := math.MaxFloat64
		for i, rv := range vecs {
			maxSim := -1.0
			for _, c := range centroids {
				if s := dotF32(rv.vec, c); s > maxSim {
					maxSim = s
				}
			}
			if maxSim < bestMinSim {
				bestMinSim = maxSim
				bestIdx = i
			}
		}
		centroids = append(centroids, append([]float32(nil), vecs[bestIdx].vec...))
	}

	assign := make([]int, len(vecs))
	for iter := 0; iter < 10; iter++ {
		changed := false
		for i, rv := range vecs {
			bestC := 0
			bestSim := -math.MaxFloat64
			for ci, c := range centroids {
				if s := dotF32(rv.vec, c); s > bestSim {
					bestSim = s
					bestC = ci
				}
			}
			if assign[i] != bestC {
				assign[i] = bestC
				changed = true
			}
		}
		if !changed && iter > 0 {
			break
		}
		sums := make([][]float64, k)
		counts := make([]int, k)
		for ci := range k {
			sums[ci] = make([]float64, dim)
		}
		for i, rv := range vecs {
			ci := assign[i]
			counts[ci]++
			for d := range dim {
				sums[ci][d] += float64(rv.vec[d])
			}
		}
		for ci := range k {
			if counts[ci] == 0 {
				continue
			}
			next := make([]float32, dim)
			for d := range dim {
				next[d] = float32(sums[ci][d] / float64(counts[ci]))
			}
			centroids[ci] = normalizeF32(next)
		}
	}

	out := make([]ScoredRecord, len(vecs))
	for i, rv := range vecs {
		out[i] = ScoredRecord{ExternalID: rv.extID, Score: float64(assign[i])}
	}
	return out, cov, nil
}

// evalDeduplicateMacro marks canonical representatives as 1.0 and near-duplicates (>= threshold) as 0.0,
// honestly disclosing eligible, processed, excluded, unembedded, capped, and limit counts.
func (e *Executor) evalDeduplicateMacro(ctx context.Context, m SearchMacro) ([]ScoredRecord, db.SemanticCoverage, error) {
	const dedupCap = 5000
	cov := db.SemanticCoverage{Limit: dedupCap}
	eligible, embedded, err := e.countAuthorizedRecordCoverage(ctx, m.AuthCol)
	if err != nil {
		return nil, cov, err
	}
	cov.Eligible = eligible
	cov.Unembedded = max(0, eligible-embedded)

	vecs, capped, err := e.loadAuthorizedRecordVectors(ctx, m.AuthCol, dedupCap)
	if err != nil {
		return nil, cov, err
	}
	if len(vecs) == 0 {
		if !m.AuthCol.Collection.HasManagedVectors() || m.AuthCol.Collection.ActiveGeneration == 0 {
			cov.AddDegradedLeg("vector_unavailable")
		}
		cov.Excluded = eligible
		cov.Finalize()
		return nil, cov, nil
	}
	cov.Processed = int64(len(vecs))
	cov.Capped = capped || embedded > int64(dedupCap)
	cov.Excluded = max(0, eligible-cov.Processed-cov.Unembedded)
	cov.Finalize()

	thresh := m.Threshold
	if thresh <= 0 {
		thresh = 0.92
	}
	var kept [][]float32
	out := make([]ScoredRecord, 0, len(vecs))
	for _, rv := range vecs {
		isDup := false
		for _, kv := range kept {
			if dotF32(rv.vec, kv) >= thresh {
				isDup = true
				break
			}
		}
		if isDup {
			out = append(out, ScoredRecord{ExternalID: rv.extID, Score: 0.0})
		} else {
			kept = append(kept, rv.vec)
			out = append(out, ScoredRecord{ExternalID: rv.extID, Score: 1.0})
		}
	}
	return out, cov, nil
}

func normalizeF32(v []float32) []float32 {
	var sum float64
	for _, x := range v {
		sum += float64(x) * float64(x)
	}
	if sum == 0 {
		return v
	}
	inv := float32(1.0 / math.Sqrt(sum))
	out := make([]float32, len(v))
	for i, x := range v {
		out[i] = x * inv
	}
	return out
}

func dotF32(a, b []float32) float64 {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	var s float64
	for i := range n {
		s += float64(a[i]) * float64(b[i])
	}
	return s
}
