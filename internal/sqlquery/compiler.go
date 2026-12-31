package sqlquery

import (
	"fmt"
	"math"
	"strings"
	"unicode/utf8"

	"github.com/shedrachokonofua/delphi/internal/filter"
)

// SearchMacro describes one deduplicated semantic SQL macro extracted from SQL
// (delphi_score, delphi_match, delphi_similar, delphi_neighbors, delphi_cluster, delphi_deduplicate, delphi_fuzzy).
type SearchMacro struct {
	Kind             string // score | similar | neighbors | cluster | deduplicate | fuzzy
	Collection       string
	AuthCol          *AuthorizedCollection
	Query            string
	Profile          string
	Field            string
	MatchMode        string
	TargetExternalID string
	Hops             int
	K                int
	Threshold        float64
}

// ScoredRecord carries one (record_external_id, score) pair produced by a search macro.
type ScoredRecord struct {
	ExternalID string
	Score      float64
}

// Plan holds the compiled AST query body before binding search macro results and final LIMIT.
type Plan struct {
	catalog       *Catalog
	compiledBody  string
	rootLimit     *int64
	rootOffset    *int64
	userCTEs      []compiledCTE
	usedTables    map[string]*VirtualTable // CTEName -> *VirtualTable
	usedOrder     []string                 // deterministic emission order of used virtual CTEs
	Macros        []SearchMacro
	userArgs      []any
}

type compiledCTE struct {
	header string
	body   string
}

// CompiledQuery is the finalized, 100% parameterized PostgreSQL SQL query ready for execution.
type CompiledQuery struct {
	SQL  string
	Args []any
}

// Compile parses, validates, and compiles untrusted SQL (without named params) against the authorized virtual Catalog.
func Compile(cat *Catalog, sql string) (*Plan, error) {
	return CompileWithParams(cat, sql, nil)
}

// CompileWithParams parses, validates, and compiles untrusted SQL with strictly typed :name parameters
// bound natively via PostgreSQL $N placeholders. Missing, unused, or incorrectly typed parameters fail closed.
func CompileWithParams(cat *Catalog, sql string, params map[string]Param) (*Plan, error) {
	if cat == nil {
		return nil, fmt.Errorf("%w: missing virtual catalog", ErrInvalid)
	}
	resolved := make(map[string]resolvedParam, len(params))
	for name, p := range params {
		rp, err := validateAndResolveParam(name, p)
		if err != nil {
			return nil, err
		}
		resolved[name] = rp
	}
	q, err := Parse(sql)
	if err != nil {
		return nil, err
	}
	c := &compiler{
		catalog:      cat,
		usedTables:   map[string]*VirtualTable{},
		userCTENames: map[string]bool{},
		macroIndex:   map[string]int{},
		params:       resolved,
		paramUsed:    make(map[string]bool, len(resolved)),
		paramSlots:   make(map[string]string, len(resolved)),
	}
	if q.LimitParam != nil {
		v, err := c.extractNonNegIntParam(*q.LimitParam, "LIMIT")
		if err != nil {
			return nil, err
		}
		q.Limit = &v
	}
	if q.OffsetParam != nil {
		v, err := c.extractNonNegIntParam(*q.OffsetParam, "OFFSET")
		if err != nil {
			return nil, err
		}
		q.Offset = &v
	}
	userCTEs, body, err := c.compileRootQuery(q)
	if err != nil {
		return nil, err
	}
	for name := range c.params {
		if !c.paramUsed[name] {
			return nil, fmt.Errorf("%w: unused parameter :%s", ErrInvalid, name)
		}
	}
	return &Plan{
		catalog:      cat,
		compiledBody: body,
		rootLimit:    q.Limit,
		rootOffset:   q.Offset,
		userCTEs:     userCTEs,
		usedTables:   c.usedTables,
		usedOrder:    c.usedOrder,
		Macros:       c.macros,
		userArgs:     c.args,
	}, nil
}

// Finalize emits the complete WITH-scoped PostgreSQL SQL query and positional bind args ($1..$N).
// macroScores must have the exact same length as p.Macros.
func (p *Plan) Finalize(macroScores [][]ScoredRecord, maxRows int) (*CompiledQuery, error) {
	if len(macroScores) != len(p.Macros) {
		return nil, fmt.Errorf("%w: macro result count mismatch (%d != %d)", ErrInvalid, len(macroScores), len(p.Macros))
	}
	if maxRows <= 0 {
		maxRows = DefaultQueryRows
	}
	if maxRows > MaxQueryRows {
		maxRows = MaxQueryRows
	}

	args := make([]any, len(p.userArgs))
	copy(args, p.userArgs)
	addArg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}

	var ctes []string

	// 1. Emit ONLY referenced mandatory-scoped base virtual table CTEs.
	for _, cteName := range p.usedOrder {
		vt := p.usedTables[cteName]
		var cteSQL string
		var err error
		if vt.IsLinks {
			cteSQL, err = buildLinksCTESQL(p.catalog, vt, &args)
		} else if vt.IsMedia {
			cteSQL, err = buildMediaCTESQL(p.catalog, vt, &args)
		} else if vt.IsFieldTerms {
			cteSQL, err = buildFieldTermsCTESQL(p.catalog, vt, &args)
		} else {
			cteSQL, err = buildRecordsCTESQL(vt, &args)
		}
		if err != nil {
			return nil, err
		}
		ctes = append(ctes, cteSQL)
	}

	// 2. Emit MATERIALIZED search macro CTEs bound via unnest($N::text[], $M::double precision[])
	// plus a single-row JSONB map CTE so score lookups evaluate as a single InitPlan (O(log K), parallel-safe)
	// instead of an O(N*K) correlated nested-loop SubPlan across large collections.
	for idx, recs := range macroScores {
		extIDs := make([]string, len(recs))
		scores := make([]float64, len(recs))
		for i, r := range recs {
			extIDs[i] = r.ExternalID
			scores[i] = r.Score
		}
		pIDs := addArg(extIDs)
		pScores := addArg(scores)
		semName := quoteIdent(fmt.Sprintf("%ssem_%d", internalPrefix, idx))
		semMapName := quoteIdent(fmt.Sprintf("%ssem_%d_map", internalPrefix, idx))
		ctes = append(ctes, fmt.Sprintf(
			`%s AS MATERIALIZED (SELECT external_id, score FROM unnest(%s::text[], %s::double precision[]) AS t(external_id, score))`,
			semName, pIDs, pScores,
		))
		ctes = append(ctes, fmt.Sprintf(
			`%s AS MATERIALIZED (SELECT COALESCE(jsonb_object_agg(external_id, score), '{}'::jsonb) AS scores FROM %s)`,
			semMapName, semName,
		))
	}

	// 3. Emit validated non-recursive user CTEs.
	for _, uc := range p.userCTEs {
		ctes = append(ctes, fmt.Sprintf("%s AS (%s)", uc.header, uc.body))
	}

	// 4. Clamp root LIMIT to maxRows + 1 so caller detects truncation cleanly.
	capLim := int64(maxRows + 1)
	effLim := capLim
	if p.rootLimit != nil && *p.rootLimit < effLim {
		effLim = *p.rootLimit
	}
	limParam := addArg(effLim)
	tail := " LIMIT " + limParam
	if p.rootOffset != nil {
		offParam := addArg(*p.rootOffset)
		tail += " OFFSET " + offParam
	}

	var fullSQL string
	if len(ctes) > 0 {
		fullSQL = "WITH " + strings.Join(ctes, ",\n") + "\n" + p.compiledBody + tail
	} else {
		fullSQL = p.compiledBody + tail
	}
	return &CompiledQuery{SQL: fullSQL, Args: args}, nil
}

func buildRecordsCTESQL(vt *VirtualTable, args *[]any) (string, error) {
	ac := vt.Collection
	addArg := func(v any) string {
		*args = append(*args, v)
		return fmt.Sprintf("$%d", len(*args))
	}

	proj := make([]string, 0, len(vt.Columns))
	for _, col := range vt.Columns {
		qAlias := quoteIdent(col.Name)
		if col.slotExpr != "" {
			proj = append(proj, fmt.Sprintf("%s AS %s", col.slotExpr, qAlias))
			continue
		}
		keyParam := addArg(col.jsonFieldKey)
		var expr string
		switch col.jsonFieldType {
		case "bool":
			expr = fmt.Sprintf("NULLIF(r.fields ->> %s, '')::boolean", keyParam)
		case "int64":
			expr = fmt.Sprintf("NULLIF(r.fields ->> %s, '')::bigint", keyParam)
		case "timestamptz":
			expr = fmt.Sprintf("NULLIF(r.fields ->> %s, '')::timestamptz", keyParam)
		case "keyword[]":
			expr = fmt.Sprintf("CASE WHEN jsonb_typeof(r.fields -> %s) = 'array' THEN ARRAY(SELECT jsonb_array_elements_text(r.fields -> %s)) ELSE NULL END", keyParam, keyParam)
		default:
			expr = fmt.Sprintf("(r.fields ->> %s)", keyParam)
		}
		proj = append(proj, fmt.Sprintf("%s AS %s", expr, qAlias))
	}

	colIDParam := addArg(ac.Collection.ID)
	where := fmt.Sprintf("r.collection_id = %s AND r.deleted = false", colIDParam)

	if ac.MandatoryFilter != nil {
		compiled, err := filter.CompilePredicateOnly(ac.Collection, ac.MandatoryFilter, "r", "r", len(*args)+1)
		if err != nil {
			return "", fmt.Errorf("%w: compile scope_filter on %s: %v", ErrForbidden, ac.Collection.Name, err)
		}
		*args = append(*args, compiled.Args...)
		where += " AND " + compiled.SQL
	}

	return fmt.Sprintf(`%s AS NOT MATERIALIZED (SELECT %s FROM records r WHERE %s)`,
		quoteIdent(vt.CTEName), strings.Join(proj, ", "), where), nil
}

func buildLinksCTESQL(cat *Catalog, vt *VirtualTable, args *[]any) (string, error) {
	addArg := func(v any) string {
		*args = append(*args, v)
		return fmt.Sprintf("$%d", len(*args))
	}

	buildCollectionEdgeGuard := func(colRef, extRef, recAlias string, cols []AuthorizedCollection, alwaysCheckSource bool) (string, error) {
		if len(cols) == 0 {
			return "FALSE", nil
		}
		clauses := make([]string, 0, len(cols))
		for _, ac := range cols {
			idParam := addArg(ac.Collection.ID)
			if ac.MandatoryFilter != nil {
				compiled, err := filter.CompilePredicateOnly(ac.Collection, ac.MandatoryFilter, recAlias, recAlias, len(*args)+1)
				if err != nil {
					return "", fmt.Errorf("%w: compile links scope_filter on %s: %v", ErrForbidden, ac.Collection.Name, err)
				}
				*args = append(*args, compiled.Args...)
				clauses = append(clauses, fmt.Sprintf(
					"(%s = %s AND EXISTS (SELECT 1 FROM records %s WHERE %s.collection_id = %s AND %s.external_id = %s AND %s.deleted = false AND %s))",
					colRef, idParam, recAlias, recAlias, idParam, recAlias, extRef, recAlias, compiled.SQL,
				))
			} else if alwaysCheckSource {
				clauses = append(clauses, fmt.Sprintf(
					"(%s = %s AND EXISTS (SELECT 1 FROM records %s WHERE %s.collection_id = %s AND %s.external_id = %s AND %s.deleted = false))",
					colRef, idParam, recAlias, recAlias, idParam, recAlias, extRef, recAlias,
				))
			} else {
				clauses = append(clauses, fmt.Sprintf(
					"(%s = %s AND EXISTS (SELECT 1 FROM records %s WHERE %s.collection_id = %s AND %s.external_id = %s AND %s.deleted = false))",
					colRef, idParam, recAlias, recAlias, idParam, recAlias, extRef, recAlias,
				))
			}
		}
		return "(" + strings.Join(clauses, " OR ") + ")", nil
	}

	if cat.SingleCollection && cat.PrimaryCol != nil {
		srcGuard, err := buildCollectionEdgeGuard("rl.src_collection_id", "rl.src_external_id", "src", []AuthorizedCollection{*cat.PrimaryCol}, true)
		if err != nil {
			return "", err
		}
		dstGuard, err := buildCollectionEdgeGuard("rl.dst_collection_id", "rl.dst_external_id", "dst", cat.ReadableCols, false)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf(
			`%s AS NOT MATERIALIZED (SELECT rl.src_external_id AS "source_external_id", tc.name AS "target_collection", rl.dst_external_id AS "target_external_id", rl.relation AS "relation", rl.weight::double precision AS "weight" FROM record_links rl JOIN collections tc ON tc.id = rl.dst_collection_id WHERE %s AND %s)`,
			quoteIdent(vt.CTEName), srcGuard, dstGuard,
		), nil
	}

	srcGuard, err := buildCollectionEdgeGuard("rl.src_collection_id", "rl.src_external_id", "src", cat.ReadableCols, false)
	if err != nil {
		return "", err
	}
	dstGuard, err := buildCollectionEdgeGuard("rl.dst_collection_id", "rl.dst_external_id", "dst", cat.ReadableCols, false)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf(
		`%s AS NOT MATERIALIZED (SELECT sc.name AS "source_collection", rl.src_external_id AS "source_external_id", tc.name AS "target_collection", rl.dst_external_id AS "target_external_id", rl.relation AS "relation", rl.weight::double precision AS "weight" FROM record_links rl JOIN collections sc ON sc.id = rl.src_collection_id JOIN collections tc ON tc.id = rl.dst_collection_id WHERE %s AND %s)`,
		quoteIdent(vt.CTEName), srcGuard, dstGuard,
	), nil
}

func buildMediaCTESQL(cat *Catalog, vt *VirtualTable, args *[]any) (string, error) {
	addArg := func(v any) string {
		*args = append(*args, v)
		return fmt.Sprintf("$%d", len(*args))
	}

	buildOne := func(ac AuthorizedCollection, includeCol bool) (string, error) {
		colIDParam := addArg(ac.Collection.ID)
		where := fmt.Sprintf("r.collection_id = %s AND r.deleted = false AND p.collection_id = %s AND p.set_id = r.current_set_id AND p.modality != 'text'", colIDParam, colIDParam)
		if ac.MandatoryFilter != nil {
			compiled, err := filter.CompilePredicateOnly(ac.Collection, ac.MandatoryFilter, "r", "r", len(*args)+1)
			if err != nil {
				return "", fmt.Errorf("%w: compile media scope_filter on %s: %v", ErrForbidden, ac.Collection.Name, err)
			}
			*args = append(*args, compiled.Args...)
			where += " AND " + compiled.SQL
		}
		colSel := ""
		if includeCol {
			nameParam := addArg(ac.Collection.Name)
			colSel = fmt.Sprintf("%s::text AS \"collection\", ", nameParam)
		}
		return fmt.Sprintf(
			`SELECT %sr.external_id AS "record_external_id", p.chunk_id AS "chunk_id", p.modality AS "modality", p.media_uri AS "media_uri", p.media_mime AS "media_mime", p.media_sha256 AS "media_sha256", p.derived_text AS "derived_text", p.locator AS "locator", r.occurred_at AS "occurred_at", r.tags AS "tags" FROM passages p JOIN records r ON r.id = p.record_id WHERE %s`,
			colSel, where,
		), nil
	}

	if cat.SingleCollection && cat.PrimaryCol != nil {
		body, err := buildOne(*cat.PrimaryCol, false)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf(`%s AS NOT MATERIALIZED (%s)`, quoteIdent(vt.CTEName), body), nil
	}
	if len(cat.ReadableCols) == 0 {
		return fmt.Sprintf(
			`%s AS NOT MATERIALIZED (SELECT NULL::text AS "collection", NULL::text AS "record_external_id", NULL::text AS "chunk_id", NULL::text AS "modality", NULL::text AS "media_uri", NULL::text AS "media_mime", NULL::text AS "media_sha256", NULL::text AS "derived_text", NULL::jsonb AS "locator", NULL::timestamptz AS "occurred_at", NULL::text[] AS "tags" WHERE FALSE)`,
			quoteIdent(vt.CTEName),
		), nil
	}
	parts := make([]string, 0, len(cat.ReadableCols))
	for _, rc := range cat.ReadableCols {
		part, err := buildOne(rc, true)
		if err != nil {
			return "", err
		}
		parts = append(parts, "("+part+")")
	}
	return fmt.Sprintf(`%s AS NOT MATERIALIZED (%s)`, quoteIdent(vt.CTEName), strings.Join(parts, " UNION ALL ")), nil
}

func buildFieldTermsCTESQL(cat *Catalog, vt *VirtualTable, args *[]any) (string, error) {
	addArg := func(v any) string {
		*args = append(*args, v)
		return fmt.Sprintf("$%d", len(*args))
	}

	buildOne := func(ac AuthorizedCollection, includeCol bool) (string, error) {
		colIDParam := addArg(ac.Collection.ID)
		where := fmt.Sprintf("r.collection_id = %s AND r.deleted = false AND t.collection_id = %s", colIDParam, colIDParam)
		if ac.MandatoryFilter != nil {
			compiled, err := filter.CompilePredicateOnly(ac.Collection, ac.MandatoryFilter, "r", "r", len(*args)+1)
			if err != nil {
				return "", fmt.Errorf("%w: compile field_terms scope_filter on %s: %v", ErrForbidden, ac.Collection.Name, err)
			}
			*args = append(*args, compiled.Args...)
			where += " AND " + compiled.SQL
		}
		colSel := ""
		if includeCol {
			nameParam := addArg(ac.Collection.Name)
			colSel = fmt.Sprintf("%s::text AS \"collection\", ", nameParam)
		}
		return fmt.Sprintf(
			`SELECT %sr.external_id AS "record_external_id", t.field_name AS "field_name", t.raw_value AS "raw_value", t.norm_value AS "norm_value", t.canonical_id AS "canonical_id", r.occurred_at AS "occurred_at" FROM record_field_terms t JOIN records r ON r.id = t.record_id WHERE %s`,
			colSel, where,
		), nil
	}

	if cat.SingleCollection && cat.PrimaryCol != nil {
		body, err := buildOne(*cat.PrimaryCol, false)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf(`%s AS NOT MATERIALIZED (%s)`, quoteIdent(vt.CTEName), body), nil
	}
	if len(cat.ReadableCols) == 0 {
		return fmt.Sprintf(
			`%s AS NOT MATERIALIZED (SELECT NULL::text AS "collection", NULL::text AS "record_external_id", NULL::text AS "field_name", NULL::text AS "raw_value", NULL::text AS "norm_value", NULL::text AS "canonical_id", NULL::timestamptz AS "occurred_at" WHERE FALSE)`,
			quoteIdent(vt.CTEName),
		), nil
	}
	parts := make([]string, 0, len(cat.ReadableCols))
	for _, rc := range cat.ReadableCols {
		part, err := buildOne(rc, true)
		if err != nil {
			return "", err
		}
		parts = append(parts, "("+part+")")
	}
	return fmt.Sprintf(`%s AS NOT MATERIALIZED (%s)`, quoteIdent(vt.CTEName), strings.Join(parts, " UNION ALL ")), nil
}

// --- AST-Allowlist Compiler ---

type scopeTable struct {
	emittedQual string
	virtual     *VirtualTable // nil for user CTE / derived subquery
}

type selectScope struct {
	parent    *selectScope
	aliases   map[string]scopeTable
	colTables []scopeTable // non-links virtual collection tables present in FROM
}

func newSelectScope(parent *selectScope) *selectScope {
	return &selectScope{parent: parent, aliases: map[string]scopeTable{}}
}

func (s *selectScope) register(exposed string, st scopeTable) {
	key := strings.ToLower(exposed)
	s.aliases[key] = st
	if st.virtual != nil && !st.virtual.IsLinks && !st.virtual.IsMedia && !st.virtual.IsFieldTerms {
		s.colTables = append(s.colTables, st)
	}
}

func (s *selectScope) resolve(ident string) (scopeTable, bool) {
	for cur := s; cur != nil; cur = cur.parent {
		if st, ok := cur.aliases[strings.ToLower(ident)]; ok {
			return st, true
		}
	}
	return scopeTable{}, false
}

func (s *selectScope) isTimestampColumn(expr Expr) bool {
	switch e := expr.(type) {
	case *IdentExpr:
		lc := strings.ToLower(e.Name)
		if lc == "occurred_at" || lc == "valid_from" || lc == "valid_until" || lc == "updated_at" {
			return true
		}
		for _, st := range s.aliases {
			if st.virtual != nil && st.virtual.TimeCols[lc] {
				return true
			}
		}
	case *CompoundIdentExpr:
		if len(e.Parts) == 2 {
			lc := strings.ToLower(e.Parts[1])
			if lc == "occurred_at" || lc == "valid_from" || lc == "valid_until" || lc == "updated_at" {
				return true
			}
			if st, ok := s.resolve(e.Parts[0]); ok && st.virtual != nil && st.virtual.TimeCols[lc] {
				return true
			}
		}
	}
	return false
}

type compiler struct {
	catalog      *Catalog
	usedTables   map[string]*VirtualTable
	usedOrder    []string
	userCTENames map[string]bool
	macros       []SearchMacro
	macroIndex   map[string]int
	params       map[string]resolvedParam
	paramUsed    map[string]bool
	paramSlots   map[string]string
	args         []any
	depth        int
}

func (c *compiler) lookupParam(name string) (resolvedParam, error) {
	rp, ok := c.params[name]
	if !ok {
		return resolvedParam{}, fmt.Errorf("%w: missing required parameter :%s", ErrInvalid, name)
	}
	c.paramUsed[name] = true
	return rp, nil
}

func (c *compiler) bindParamSlot(name string) (string, resolvedParam, error) {
	rp, err := c.lookupParam(name)
	if err != nil {
		return "", rp, err
	}
	if rp.kind == "null" {
		// Emit SQL NULL directly so type-independent predicates like `WHERE :opt IS NULL`
		// prepare cleanly instead of failing with an indeterminate bare `$N` parameter type.
		return "NULL", rp, nil
	}
	if slot, ok := c.paramSlots[name]; ok {
		return slot, rp, nil
	}
	slot, err := c.pushArg(rp.val)
	if err != nil {
		return "", rp, err
	}
	c.paramSlots[name] = slot
	return slot, rp, nil
}

func (c *compiler) extractNonNegIntParam(name, clause string) (int64, error) {
	rp, err := c.lookupParam(name)
	if err != nil {
		return 0, err
	}
	if rp.kind != "int" || rp.intVal < 0 {
		return 0, fmt.Errorf("%w: %s parameter :%s must have kind=int and non-negative value (got %s)", ErrInvalid, clause, name, rp.kind)
	}
	return rp.intVal, nil
}

func (c *compiler) extractStringArg(e Expr) (string, bool, error) {
	switch v := e.(type) {
	case *StringLit:
		return v.Val, true, nil
	case *ParamExpr:
		rp, err := c.lookupParam(v.Name)
		if err != nil {
			return "", false, err
		}
		if rp.kind != "string" {
			return "", false, fmt.Errorf("%w: parameter :%s must have kind=string (got %s)", ErrInvalid, v.Name, rp.kind)
		}
		return rp.strVal, true, nil
	default:
		return "", false, nil
	}
}

func (c *compiler) extractNumericArg(e Expr) (float64, bool, error) {
	if n, ok := extractNumericLiteral(e); ok {
		return n, true, nil
	}
	if pe, ok := e.(*ParamExpr); ok {
		rp, err := c.lookupParam(pe.Name)
		if err != nil {
			return 0, false, err
		}
		if rp.kind != "int" && rp.kind != "float" {
			return 0, false, fmt.Errorf("%w: parameter :%s must have kind=int or float (got %s)", ErrInvalid, pe.Name, rp.kind)
		}
		return rp.numVal, true, nil
	}
	return 0, false, nil
}

func (c *compiler) enter() error {
	c.depth++
	if c.depth > MaxASTDepth {
		return fmt.Errorf("%w: query nesting exceeds maximum depth (%d)", ErrInvalid, MaxASTDepth)
	}
	return nil
}

func (c *compiler) leave() {
	if c.depth > 0 {
		c.depth--
	}
}

func (c *compiler) markUsed(vt *VirtualTable) {
	if _, ok := c.usedTables[vt.CTEName]; !ok {
		c.usedTables[vt.CTEName] = vt
		c.usedOrder = append(c.usedOrder, vt.CTEName)
	}
}

func (c *compiler) pushArg(v any) (string, error) {
	if len(c.args) >= MaxParams {
		return "", fmt.Errorf("%w: query exceeds maximum parameter count (%d)", ErrInvalid, MaxParams)
	}
	c.args = append(c.args, v)
	return fmt.Sprintf("$%d", len(c.args)), nil
}

func (c *compiler) registerMacro(ac *AuthorizedCollection, query, profile string) (int, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return 0, fmt.Errorf("%w: delphi_score() query string must not be empty", ErrInvalid)
	}
	prof := strings.TrimSpace(profile)
	return c.registerGenericMacro(SearchMacro{
		Kind:       "score",
		Collection: ac.Collection.Name,
		AuthCol:    ac,
		Query:      q,
		Profile:    prof,
	})
}

func (c *compiler) registerGenericMacro(m SearchMacro) (int, error) {
	key := fmt.Sprintf("%s\x00%s\x00%s\x00%s\x00%s\x00%s\x00%s\x00%d\x00%d\x00%.6f",
		m.Kind, m.Collection, m.Query, m.Profile, m.Field, m.MatchMode, m.TargetExternalID, m.Hops, m.K, m.Threshold)
	if idx, ok := c.macroIndex[key]; ok {
		return idx, nil
	}
	if len(c.macros) >= MaxSearchMacros {
		return 0, fmt.Errorf("%w: at most %d distinct semantic SQL macros are permitted per query", ErrInvalid, MaxSearchMacros)
	}
	idx := len(c.macros)
	c.macroIndex[key] = idx
	c.macros = append(c.macros, m)
	return idx, nil
}

func (c *compiler) compileRootQuery(q *Query) ([]compiledCTE, string, error) {
	var userCTEs []compiledCTE
	if q.With != nil {
		if err := c.compileWith(q.With, &userCTEs); err != nil {
			return nil, "", err
		}
	}
	body, scope, err := c.compileSetExpr(q.Body, nil)
	if err != nil {
		return nil, "", err
	}
	if len(q.OrderBy) > 0 {
		ob, err := c.compileOrderBy(q.OrderBy, scope)
		if err != nil {
			return nil, "", err
		}
		body += " " + ob
	}
	return userCTEs, body, nil
}

func (c *compiler) compileSubquery(q *Query, parentScope *selectScope) (string, error) {
	if err := c.enter(); err != nil {
		return "", err
	}
	defer c.leave()

	savedCTEs := make(map[string]bool, len(c.userCTENames))
	for k, v := range c.userCTENames {
		savedCTEs[k] = v
	}
	defer func() { c.userCTENames = savedCTEs }()

	var subCTEs []compiledCTE
	if q.With != nil {
		if err := c.compileWith(q.With, &subCTEs); err != nil {
			return "", err
		}
	}
	body, scope, err := c.compileSetExpr(q.Body, parentScope)
	if err != nil {
		return "", err
	}
	var out string
	if len(subCTEs) > 0 {
		parts := make([]string, len(subCTEs))
		for i, sc := range subCTEs {
			parts[i] = fmt.Sprintf("%s AS (%s)", sc.header, sc.body)
		}
		out = "WITH " + strings.Join(parts, ", ") + " " + body
	} else {
		out = body
	}
	if len(q.OrderBy) > 0 {
		ob, err := c.compileOrderBy(q.OrderBy, scope)
		if err != nil {
			return "", err
		}
		out += " " + ob
	}
	if q.LimitParam != nil {
		v, err := c.extractNonNegIntParam(*q.LimitParam, "LIMIT")
		if err != nil {
			return "", err
		}
		q.Limit = &v
	}
	if q.OffsetParam != nil {
		v, err := c.extractNonNegIntParam(*q.OffsetParam, "OFFSET")
		if err != nil {
			return "", err
		}
		q.Offset = &v
	}
	if q.Limit != nil {
		p, err := c.pushArg(*q.Limit)
		if err != nil {
			return "", err
		}
		out += " LIMIT " + p
	}
	if q.Offset != nil {
		p, err := c.pushArg(*q.Offset)
		if err != nil {
			return "", err
		}
		out += " OFFSET " + p
	}
	return out, nil
}

func (c *compiler) compileWith(w *WithClause, out *[]compiledCTE) error {
	if len(w.CTEs) > MaxCTEs {
		return fmt.Errorf("%w: at most %d CTEs are permitted per query", ErrInvalid, MaxCTEs)
	}
	for _, cte := range w.CTEs {
		if err := validateUserIdent(cte.Name); err != nil {
			return err
		}
		lower := strings.ToLower(cte.Name)
		if _, reserved := c.catalog.TablesByLookup[lower]; reserved {
			return fmt.Errorf("%w: CTE name %q cannot shadow virtual table", ErrInvalid, cte.Name)
		}
		header := quoteIdent(cte.Name)
		if len(cte.Columns) > 0 {
			cols := make([]string, len(cte.Columns))
			for i, col := range cte.Columns {
				if err := validateUserIdent(col); err != nil {
					return err
				}
				cols[i] = quoteIdent(col)
			}
			header += "(" + strings.Join(cols, ", ") + ")"
		}
		subSQL, err := c.compileSubquery(cte.Query, nil)
		if err != nil {
			return err
		}
		c.userCTENames[lower] = true
		*out = append(*out, compiledCTE{header: header, body: subSQL})
	}
	return nil
}

func (c *compiler) compileSetExpr(se SetExpr, parentScope *selectScope) (string, *selectScope, error) {
	if err := c.enter(); err != nil {
		return "", nil, err
	}
	defer c.leave()

	switch s := se.(type) {
	case *SelectStmt:
		return c.compileSelect(s, parentScope)
	case *ParenQuery:
		inner, err := c.compileSubquery(s.Query, parentScope)
		if err != nil {
			return "", nil, err
		}
		return "(" + inner + ")", newSelectScope(parentScope), nil
	case *SetOpExpr:
		l, _, err := c.compileSetExpr(s.Left, parentScope)
		if err != nil {
			return "", nil, err
		}
		r, _, err := c.compileSetExpr(s.Right, parentScope)
		if err != nil {
			return "", nil, err
		}
		op := s.Op
		if s.All {
			op += " ALL"
		}
		return fmt.Sprintf("(%s) %s (%s)", l, op, r), newSelectScope(parentScope), nil
	default:
		return "", nil, fmt.Errorf("%w: unsupported set expression", ErrInvalid)
	}
}

func (c *compiler) compileSelect(sel *SelectStmt, parentScope *selectScope) (string, *selectScope, error) {
	scope := newSelectScope(parentScope)
	var fromSQL string
	if sel.From != nil {
		var err error
		fromSQL, err = c.compileTableWithJoins(sel.From, scope)
		if err != nil {
			return "", nil, err
		}
	}

	var sb strings.Builder
	sb.WriteString("SELECT ")
	if len(sel.DistinctOn) > 0 {
		parts := make([]string, len(sel.DistinctOn))
		for i, e := range sel.DistinctOn {
			cs, err := c.compileExpr(e, scope)
			if err != nil {
				return "", nil, err
			}
			parts[i] = cs
		}
		sb.WriteString("DISTINCT ON (")
		sb.WriteString(strings.Join(parts, ", "))
		sb.WriteString(") ")
	} else if sel.Distinct {
		sb.WriteString("DISTINCT ")
	}

	if len(sel.Projection) == 0 {
		return "", nil, fmt.Errorf("%w: SELECT projection cannot be empty", ErrInvalid)
	}
	proj := make([]string, 0, len(sel.Projection))
	for _, item := range sel.Projection {
		if item.Wildcard {
			if item.Qualifier == "" {
				proj = append(proj, "*")
			} else {
				st, ok := scope.resolve(item.Qualifier)
				if !ok {
					return "", nil, fmt.Errorf("%w: unknown table or alias %q in %s.*", ErrInvalid, item.Qualifier, item.Qualifier)
				}
				proj = append(proj, st.emittedQual+".*")
			}
			continue
		}
		eSQL, err := c.compileExpr(item.Expr, scope)
		if err != nil {
			return "", nil, err
		}
		if item.Alias != "" {
			if err := validateUserIdent(item.Alias); err != nil {
				return "", nil, err
			}
			proj = append(proj, eSQL+" AS "+quoteIdent(item.Alias))
		} else {
			proj = append(proj, eSQL)
		}
	}
	sb.WriteString(strings.Join(proj, ", "))

	if fromSQL != "" {
		sb.WriteString(" FROM ")
		sb.WriteString(fromSQL)
	}
	if sel.Where != nil {
		wSQL, err := c.compileExpr(sel.Where, scope)
		if err != nil {
			return "", nil, err
		}
		sb.WriteString(" WHERE ")
		sb.WriteString(wSQL)
	}
	if len(sel.GroupBy) > 0 {
		gb := make([]string, len(sel.GroupBy))
		for i, e := range sel.GroupBy {
			gSQL, err := c.compileGroupOrOrderExpr(e, scope)
			if err != nil {
				return "", nil, err
			}
			gb[i] = gSQL
		}
		sb.WriteString(" GROUP BY ")
		sb.WriteString(strings.Join(gb, ", "))
	}
	if sel.Having != nil {
		hSQL, err := c.compileExpr(sel.Having, scope)
		if err != nil {
			return "", nil, err
		}
		sb.WriteString(" HAVING ")
		sb.WriteString(hSQL)
	}
	return sb.String(), scope, nil
}

func (c *compiler) compileTableWithJoins(twj *TableWithJoins, scope *selectScope) (string, error) {
	if len(twj.Joins) > MaxJoinsPerSelect {
		return "", fmt.Errorf("%w: at most %d JOIN clauses are permitted per SELECT", ErrInvalid, MaxJoinsPerSelect)
	}
	out, err := c.compileTableFactor(twj.Primary, scope)
	if err != nil {
		return "", err
	}
	for _, j := range twj.Joins {
		rhs, err := c.compileTableFactor(j.Right, scope)
		if err != nil {
			return "", err
		}
		var kw string
		switch j.Type {
		case "INNER":
			kw = "JOIN"
		case "LEFT":
			kw = "LEFT JOIN"
		case "RIGHT":
			kw = "RIGHT JOIN"
		case "FULL":
			kw = "FULL OUTER JOIN"
		case "CROSS":
			kw = "CROSS JOIN"
		default:
			return "", fmt.Errorf("%w: unsupported join type %q", ErrInvalid, j.Type)
		}
		if j.Type == "CROSS" {
			out += " " + kw + " " + rhs
			continue
		}
		if j.On != nil {
			onSQL, err := c.compileExpr(j.On, scope)
			if err != nil {
				return "", err
			}
			out += " " + kw + " " + rhs + " ON " + onSQL
		} else if len(j.Using) > 0 {
			cols := make([]string, len(j.Using))
			for i, col := range j.Using {
				if err := validateUserIdent(col); err != nil {
					return "", err
				}
				cols[i] = quoteIdent(col)
			}
			out += " " + kw + " " + rhs + " USING (" + strings.Join(cols, ", ") + ")"
		} else {
			return "", fmt.Errorf("%w: %s requires ON or USING", ErrInvalid, kw)
		}
	}
	return out, nil
}

var blockedSchemas = map[string]bool{
	"pg_catalog":         true,
	"information_schema": true,
	"pg_toast":           true,
	"pg_temp":            true,
	"public":             true,
}

func (c *compiler) compileTableFactor(tf TableFactor, scope *selectScope) (string, error) {
	switch f := tf.(type) {
	case *TableRef:
		var lookupName string
		if f.Schema != "" {
			if blockedSchemas[strings.ToLower(f.Schema)] || strings.HasPrefix(strings.ToLower(f.Schema), "pg_") {
				return "", fmt.Errorf("%w: schema %q is not permitted", ErrInvalid, f.Schema)
			}
			// In cross-collection mode, allow unquoted collection names containing a dot (e.g. orion.notes)
			// strictly if the full "a.b" matches an authorized virtual table!
			combined := f.Schema + "." + f.Name
			if _, ok := c.catalog.TablesByLookup[strings.ToLower(combined)]; ok {
				lookupName = combined
			} else {
				return "", fmt.Errorf("%w: unknown or unauthorized table %q", ErrInvalid, combined)
			}
		} else {
			lookupName = f.Name
		}

		lower := strings.ToLower(lookupName)
		if strings.HasPrefix(lower, internalPrefix) {
			return "", fmt.Errorf("%w: table %q is reserved", ErrInvalid, lookupName)
		}

		var emittedTable string
		var vt *VirtualTable
		if found, ok := c.catalog.TablesByLookup[lower]; ok {
			vt = found
			c.markUsed(vt)
			emittedTable = quoteIdent(vt.CTEName)
		} else if c.userCTENames[lower] {
			emittedTable = quoteIdent(lookupName)
		} else {
			return "", fmt.Errorf("%w: unknown or unauthorized table %q; available tables: %s", ErrInvalid, lookupName, c.availableTableNames())
		}

		if f.Alias != "" {
			if err := validateUserIdent(f.Alias); err != nil {
				return "", err
			}
			aliasQ := quoteIdent(f.Alias)
			out := emittedTable + " AS " + aliasQ
			if len(f.ColAliases) > 0 {
				cols := make([]string, len(f.ColAliases))
				for i, ca := range f.ColAliases {
					if err := validateUserIdent(ca); err != nil {
						return "", err
					}
					cols[i] = quoteIdent(ca)
				}
				out += "(" + strings.Join(cols, ", ") + ")"
			}
			scope.register(f.Alias, scopeTable{emittedQual: aliasQ, virtual: vt})
			return out, nil
		}

		scope.register(lookupName, scopeTable{emittedQual: emittedTable, virtual: vt})
		return emittedTable, nil

	case *SubqueryTable:
		if err := validateUserIdent(f.Alias); err != nil {
			return "", err
		}
		sub, err := c.compileSubquery(f.Query, scope.parent)
		if err != nil {
			return "", err
		}
		aliasQ := quoteIdent(f.Alias)
		out := "(" + sub + ") AS " + aliasQ
		if len(f.ColAliases) > 0 {
			cols := make([]string, len(f.ColAliases))
			for i, ca := range f.ColAliases {
				if err := validateUserIdent(ca); err != nil {
					return "", err
				}
				cols[i] = quoteIdent(ca)
			}
			out += "(" + strings.Join(cols, ", ") + ")"
		}
		scope.register(f.Alias, scopeTable{emittedQual: aliasQ, virtual: nil})
		return out, nil

	case *NestedJoinTable:
		inner, err := c.compileTableWithJoins(f.Inner, scope)
		if err != nil {
			return "", err
		}
		return "(" + inner + ")", nil

	default:
		return "", fmt.Errorf("%w: unsupported table source in FROM", ErrInvalid)
	}
}

func (c *compiler) availableTableNames() string {
	names := make([]string, 0, len(c.catalog.OrderedTables))
	for _, vt := range c.catalog.OrderedTables {
		names = append(names, vt.Name)
	}
	return strings.Join(names, ", ")
}

func (c *compiler) compileOrderBy(items []OrderByItem, scope *selectScope) (string, error) {
	parts := make([]string, len(items))
	for i, it := range items {
		s, err := c.compileGroupOrOrderExpr(it.Expr, scope)
		if err != nil {
			return "", err
		}
		if it.Desc != nil {
			if *it.Desc {
				s += " DESC"
			} else {
				s += " ASC"
			}
		}
		if it.NullsFirst != nil {
			if *it.NullsFirst {
				s += " NULLS FIRST"
			} else {
				s += " NULLS LAST"
			}
		}
		parts[i] = s
	}
	return "ORDER BY " + strings.Join(parts, ", "), nil
}

func (c *compiler) compileGroupOrOrderExpr(e Expr, scope *selectScope) (string, error) {
	// Keep small positive ordinal positions (GROUP BY 1, ORDER BY 2 DESC) as validated integer literals.
	if lit, ok := e.(*IntLit); ok && lit.Val >= 1 && lit.Val <= MaxOrdinalPos {
		return fmt.Sprintf("%d", lit.Val), nil
	}
	return c.compileExpr(e, scope)
}

func (c *compiler) compileExpr(expr Expr, scope *selectScope) (string, error) {
	if err := c.enter(); err != nil {
		return "", err
	}
	defer c.leave()
	return c.compileExprInner(expr, scope)
}

func (c *compiler) compileExprMaybeTS(expr Expr, coerceTS bool, scope *selectScope) (string, error) {
	if coerceTS {
		if sl, ok := expr.(*StringLit); ok {
			p, err := c.pushArg(sl.Val)
			if err != nil {
				return "", err
			}
			return "CAST(" + p + " AS timestamptz)", nil
		}
		if pe, ok := expr.(*ParamExpr); ok {
			slot, rp, err := c.bindParamSlot(pe.Name)
			if err != nil {
				return "", err
			}
			if rp.kind == "null" {
				return "CAST(NULL AS timestamptz)", nil
			}
			if rp.kind == "timestamp" {
				return "CAST(" + slot + " AS timestamptz)", nil
			}
			if rp.kind == "string" {
				return "CAST(" + slot + " AS timestamptz)", nil
			}
			return "", fmt.Errorf("%w: parameter :%s compared to timestamp must have kind=timestamp or string (got %s)", ErrInvalid, pe.Name, rp.kind)
		}
	}
	return c.compileExpr(expr, scope)
}

func (c *compiler) compileExprInner(expr Expr, scope *selectScope) (string, error) {
	switch e := expr.(type) {
	case *IdentExpr:
		if err := validateUserIdent(e.Name); err != nil {
			return "", err
		}
		return quoteIdent(e.Name), nil

	case *CompoundIdentExpr:
		if len(e.Parts) != 2 {
			return "", fmt.Errorf("%w: only two-part alias.column identifiers are permitted", ErrInvalid)
		}
		qual, col := e.Parts[0], e.Parts[1]
		if err := validateUserIdent(col); err != nil {
			return "", err
		}
		st, ok := scope.resolve(qual)
		if !ok {
			return "", fmt.Errorf("%w: unknown table or alias %q in %s.%s", ErrInvalid, qual, qual, col)
		}
		if st.virtual != nil {
			vc, ok := st.virtual.ColumnMap[strings.ToLower(col)]
			if !ok {
				validCols := make([]string, 0, len(st.virtual.Columns))
				for _, cc := range st.virtual.Columns {
					validCols = append(validCols, cc.Name)
				}
				return "", fmt.Errorf("%w: unknown column %q on %q; valid columns: %s", ErrInvalid, col, qual, strings.Join(validCols, ", "))
			}
			col = vc.Name
		}
		return st.emittedQual + "." + quoteIdent(col), nil

	case *StringLit:
		return c.pushArg(e.Val)

	case *IntLit:
		if e.Val >= math.MinInt32 && e.Val <= math.MaxInt32 {
			return c.pushArg(int32(e.Val))
		}
		return c.pushArg(e.Val)

	case *FloatLit:
		if math.IsNaN(e.Val) || math.IsInf(e.Val, 0) {
			return "", fmt.Errorf("%w: non-finite float literal", ErrInvalid)
		}
		return c.pushArg(e.Val)

	case *BoolLit:
		return c.pushArg(e.Val)

	case *NullLit:
		return "NULL", nil

	case *ParamExpr:
		slot, rp, err := c.bindParamSlot(e.Name)
		if err != nil {
			return "", err
		}
		if rp.castTo != "" {
			return "CAST(" + slot + " AS " + rp.castTo + ")", nil
		}
		return slot, nil

	case *ArrayLit:
		elems := make([]string, len(e.Elements))
		for i, el := range e.Elements {
			es, err := c.compileExpr(el, scope)
			if err != nil {
				return "", err
			}
			elems[i] = es
		}
		return "ARRAY[" + strings.Join(elems, ", ") + "]", nil

	case *IntervalLit:
		full := e.Value
		if e.Unit != "" {
			full = e.Value + " " + e.Unit
		}
		p, err := c.pushArg(full)
		if err != nil {
			return "", err
		}
		return "CAST(" + p + " AS interval)", nil

	case *ParenExpr:
		inner, err := c.compileExpr(e.Inner, scope)
		if err != nil {
			return "", err
		}
		return "(" + inner + ")", nil

	case *UnaryExpr:
		inner, err := c.compileExpr(e.Expr, scope)
		if err != nil {
			return "", err
		}
		switch e.Op {
		case "NOT":
			return "(NOT " + inner + ")", nil
		case "-":
			return "(-(" + inner + "))", nil
		case "+":
			return "(+(" + inner + "))", nil
		default:
			return "", fmt.Errorf("%w: unsupported unary operator %q", ErrInvalid, e.Op)
		}

	case *BinaryExpr:
		return c.compileBinary(e, scope)

	case *IsExpr:
		inner, err := c.compileExpr(e.Expr, scope)
		if err != nil {
			return "", err
		}
		neg := ""
		if e.Not {
			neg = "NOT "
		}
		switch e.Kind {
		case "NULL":
			return fmt.Sprintf("(%s IS %sNULL)", inner, neg), nil
		case "TRUE":
			return fmt.Sprintf("(%s IS %sTRUE)", inner, neg), nil
		case "FALSE":
			return fmt.Sprintf("(%s IS %sFALSE)", inner, neg), nil
		case "DISTINCT_FROM":
			rhs, err := c.compileExpr(e.Distinct, scope)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("(%s IS %sDISTINCT FROM %s)", inner, neg, rhs), nil
		default:
			return "", fmt.Errorf("%w: unsupported IS expression %q", ErrInvalid, e.Kind)
		}

	case *InExpr:
		lhs, err := c.compileExpr(e.Expr, scope)
		if err != nil {
			return "", err
		}
		kw := "IN"
		if e.Not {
			kw = "NOT IN"
		}
		if e.Subquery != nil {
			sub, err := c.compileSubquery(e.Subquery, scope)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("(%s %s (%s))", lhs, kw, sub), nil
		}
		if len(e.List) == 0 {
			return "", fmt.Errorf("%w: IN list cannot be empty", ErrInvalid)
		}
		ts := scope.isTimestampColumn(e.Expr)
		items := make([]string, len(e.List))
		for i, item := range e.List {
			s, err := c.compileExprMaybeTS(item, ts, scope)
			if err != nil {
				return "", err
			}
			items[i] = s
		}
		return fmt.Sprintf("(%s %s (%s))", lhs, kw, strings.Join(items, ", ")), nil

	case *AnyAllExpr:
		lhs, err := c.compileExpr(e.Left, scope)
		if err != nil {
			return "", err
		}
		rhs, err := c.compileExpr(e.Right, scope)
		if err != nil {
			return "", err
		}
		op := e.Op
		if op == "!=" {
			op = "<>"
		}
		return fmt.Sprintf("(%s %s %s(%s))", lhs, op, e.Quant, rhs), nil

	case *BetweenExpr:
		target, err := c.compileExpr(e.Expr, scope)
		if err != nil {
			return "", err
		}
		ts := scope.isTimestampColumn(e.Expr)
		lo, err := c.compileExprMaybeTS(e.Low, ts, scope)
		if err != nil {
			return "", err
		}
		hi, err := c.compileExprMaybeTS(e.High, ts, scope)
		if err != nil {
			return "", err
		}
		kw := "BETWEEN"
		if e.Not {
			kw = "NOT BETWEEN"
		}
		return fmt.Sprintf("(%s %s %s AND %s)", target, kw, lo, hi), nil

	case *LikeExpr:
		lhs, err := c.compileExpr(e.Expr, scope)
		if err != nil {
			return "", err
		}
		pat, err := c.compileExpr(e.Pattern, scope)
		if err != nil {
			return "", err
		}
		kw := "LIKE"
		if e.ILike {
			kw = "ILIKE"
		}
		if e.Not {
			kw = "NOT " + kw
		}
		if e.Escape != nil {
			escLit, ok := e.Escape.(*StringLit)
			if !ok || utf8.RuneCountInString(escLit.Val) != 1 {
				return "", fmt.Errorf("%w: ESCAPE must be a single-character string literal", ErrInvalid)
			}
			ep, err := c.pushArg(escLit.Val)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("(%s %s %s ESCAPE %s)", lhs, kw, pat, ep), nil
		}
		return fmt.Sprintf("(%s %s %s)", lhs, kw, pat), nil

	case *CaseExpr:
		var sb strings.Builder
		sb.WriteString("(CASE")
		if e.Operand != nil {
			opSQL, err := c.compileExpr(e.Operand, scope)
			if err != nil {
				return "", err
			}
			sb.WriteString(" ")
			sb.WriteString(opSQL)
		}
		for _, w := range e.Whens {
			cSQL, err := c.compileExpr(w.Cond, scope)
			if err != nil {
				return "", err
			}
			tSQL, err := c.compileExpr(w.Then, scope)
			if err != nil {
				return "", err
			}
			sb.WriteString(" WHEN ")
			sb.WriteString(cSQL)
			sb.WriteString(" THEN ")
			sb.WriteString(tSQL)
		}
		if e.Else != nil {
			elSQL, err := c.compileExpr(e.Else, scope)
			if err != nil {
				return "", err
			}
			sb.WriteString(" ELSE ")
			sb.WriteString(elSQL)
		}
		sb.WriteString(" END)")
		return sb.String(), nil

	case *CastExpr:
		ty, err := compileSafeType(e.TypeName, e.IsArray)
		if err != nil {
			return "", err
		}
		inner, err := c.compileExpr(e.Expr, scope)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("CAST(%s AS %s)", inner, ty), nil

	case *ExtractExpr:
		if !allowedExtractFields[e.Field] {
			return "", fmt.Errorf("%w: unsupported EXTRACT field %q", ErrInvalid, e.Field)
		}
		from, err := c.compileExpr(e.From, scope)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("EXTRACT(%s FROM %s)", strings.ToUpper(e.Field), from), nil

	case *SubstringExpr:
		target, err := c.compileExpr(e.Expr, scope)
		if err != nil {
			return "", err
		}
		from, err := c.compileExpr(e.From, scope)
		if err != nil {
			return "", err
		}
		if e.For != nil {
			fSQL, err := c.compileExpr(e.For, scope)
			if err != nil {
				return "", err
			}
			return fmt.Sprintf("SUBSTRING(%s FROM %s FOR %s)", target, from, fSQL), nil
		}
		return fmt.Sprintf("SUBSTRING(%s FROM %s)", target, from), nil

	case *TrimExpr:
		from, err := c.compileExpr(e.From, scope)
		if err != nil {
			return "", err
		}
		var sb strings.Builder
		sb.WriteString("TRIM(")
		if e.Mode != "" {
			sb.WriteString(e.Mode)
			sb.WriteString(" ")
		}
		if e.What != nil {
			wSQL, err := c.compileExpr(e.What, scope)
			if err != nil {
				return "", err
			}
			sb.WriteString(wSQL)
			sb.WriteString(" ")
		}
		if e.Mode != "" || e.What != nil {
			sb.WriteString("FROM ")
		}
		sb.WriteString(from)
		sb.WriteString(")")
		return sb.String(), nil

	case *PositionExpr:
		sub, err := c.compileExpr(e.Sub, scope)
		if err != nil {
			return "", err
		}
		inSQL, err := c.compileExpr(e.In, scope)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("POSITION(%s IN %s)", sub, inSQL), nil

	case *ExistsExpr:
		sub, err := c.compileSubquery(e.Subquery, scope)
		if err != nil {
			return "", err
		}
		if e.Not {
			return fmt.Sprintf("(NOT EXISTS (%s))", sub), nil
		}
		return fmt.Sprintf("(EXISTS (%s))", sub), nil

	case *SubqueryExpr:
		sub, err := c.compileSubquery(e.Query, scope)
		if err != nil {
			return "", err
		}
		return "(" + sub + ")", nil

	case *FuncCallExpr:
		return c.compileFuncCall(e, scope)

	default:
		return "", fmt.Errorf("%w: unsupported SQL expression", ErrInvalid)
	}
}

func (c *compiler) compileBinary(e *BinaryExpr, scope *selectScope) (string, error) {
	// Regex operators strictly require a bounded string literal or kind=string parameter pattern.
	switch e.Op {
	case "~", "~*", "!~", "!~*":
		pat, ok, err := c.extractStringArg(e.Right)
		if err != nil {
			return "", err
		}
		if !ok {
			return "", fmt.Errorf("%w: regex operator %s requires a string literal or :param pattern", ErrInvalid, e.Op)
		}
		if pat == "" {
			return "", fmt.Errorf("%w: regex pattern cannot be empty", ErrInvalid)
		}
		if utf8.RuneCountInString(pat) > MaxRegexChars {
			return "", fmt.Errorf("%w: regex pattern exceeds maximum length of %d characters", ErrInvalid, MaxRegexChars)
		}
		lhs, err := c.compileExpr(e.Left, scope)
		if err != nil {
			return "", err
		}
		var rhs string
		if pe, isParam := e.Right.(*ParamExpr); isParam {
			rhs, _, err = c.bindParamSlot(pe.Name)
		} else {
			rhs, err = c.pushArg(pat)
		}
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s %s %s)", lhs, e.Op, rhs), nil
	}

	// JSONB extraction operators -> and ->>
	if e.Op == "->" || e.Op == "->>" {
		lhs, err := c.compileExpr(e.Left, scope)
		if err != nil {
			return "", err
		}
		rhs, err := c.compileExpr(e.Right, scope)
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("(%s %s %s)", lhs, e.Op, rhs), nil
	}

	isCmp := e.Op == "=" || e.Op == "!=" || e.Op == "<>" || e.Op == "<" || e.Op == "<=" || e.Op == ">" || e.Op == ">="
	// Index-scan pushdown for positive delphi_score() threshold comparisons:
	// Because records outside __delphi_sem_N always score 0.0, (delphi_score(...) > t) for t >= 0
	// and (delphi_score(...) >= t) for t > 0 are 100% logically equivalent to
	// (external_id = ANY(SELECT external_id FROM __delphi_sem_N) AND score_expr op t),
	// enabling PostgreSQL to use the unique (collection_id, external_id) index instead of a full seq scan!
	if isCmp {
		if pushed, ok, err := c.tryCompileDelphiScorePushdown(e, scope); err != nil {
			return "", err
		} else if ok {
			return pushed, nil
		}
	}

	lhsTS := isCmp && scope.isTimestampColumn(e.Left)
	rhsTS := isCmp && scope.isTimestampColumn(e.Right)

	l, err := c.compileExprMaybeTS(e.Left, rhsTS, scope)
	if err != nil {
		return "", err
	}
	r, err := c.compileExprMaybeTS(e.Right, lhsTS, scope)
	if err != nil {
		return "", err
	}

	op := e.Op
	if op == "!=" {
		op = "<>"
	}
	switch op {
	case "AND", "OR", "=", "<>", "<", "<=", ">", ">=", "+", "-", "*", "/", "%", "||", "@>", "&&":
		return fmt.Sprintf("(%s %s %s)", l, op, r), nil
	default:
		return "", fmt.Errorf("%w: unsupported binary operator %q", ErrInvalid, e.Op)
	}
}

var aggregateFuncs = map[string]bool{
	"count": true, "sum": true, "avg": true, "min": true, "max": true,
	"bool_and": true, "bool_or": true, "array_agg": true, "string_agg": true,
}

var windowOnlyFuncs = map[string]bool{
	"row_number": true, "rank": true, "dense_rank": true,
	"lag": true, "lead": true,
	"first_value": true, "last_value": true, "nth_value": true, "ntile": true,
}

var safeScalarFuncs = map[string]bool{
	// Conditional / null
	"coalesce": true, "nullif": true, "greatest": true, "least": true,
	// String
	"lower": true, "upper": true, "trim": true, "btrim": true, "ltrim": true, "rtrim": true,
	"length": true, "char_length": true, "left": true, "right": true,
	"substring": true, "substr": true, "replace": true, "split_part": true,
	"concat": true, "concat_ws": true, "position": true, "strpos": true,
	// Math
	"abs": true, "round": true, "ceil": true, "ceiling": true, "floor": true,
	"power": true, "sqrt": true, "ln": true, "log": true,
	// Date / time
	"date_trunc": true, "date_part": true, "age": true, "to_char": true,
	// Array (non-SRF only — no unnest in user SQL to prevent row explosion)
	"cardinality": true, "array_length": true, "array_to_string": true,
	// JSONB
	"jsonb_extract_path_text": true,
}

func (c *compiler) compileFuncCall(fc *FuncCallExpr, scope *selectScope) (string, error) {
	if fc.Schema != "" {
		return "", fmt.Errorf("%w: schema-qualified function %s.%s is not permitted", ErrInvalid, fc.Schema, fc.Name)
	}
	lower := strings.ToLower(fc.Name)

	// High-level semantic SQL macros (Pillar 3)
	switch lower {
	case "delphi_score":
		return c.compileDelphiScoreMacro(fc, scope)
	case "delphi_match":
		return c.compileDelphiMatchMacro(fc, scope)
	case "delphi_similar":
		return c.compileDelphiSimilarMacro(fc, scope)
	case "delphi_neighbors":
		return c.compileDelphiNeighborsMacro(fc, scope)
	case "delphi_cluster":
		return c.compileDelphiClusterMacro(fc, scope)
	case "delphi_deduplicate":
		return c.compileDelphiDeduplicateMacro(fc, scope)
	case "delphi_fuzzy":
		return c.compileDelphiFuzzyMacro(fc, scope)
	}

	// Zero-argument clock functions
	if lower == "now" || lower == "current_timestamp" || lower == "current_date" {
		if fc.Filter != nil || fc.Over != nil || fc.Distinct || fc.Star || len(fc.Args) > 0 || len(fc.OrderBy) > 0 {
			return "", fmt.Errorf("%w: %s takes no arguments or clauses", ErrInvalid, lower)
		}
		if lower == "current_date" {
			return "CURRENT_DATE", nil
		}
		return "NOW()", nil
	}

	isAgg := aggregateFuncs[lower]
	isWin := windowOnlyFuncs[lower]
	isScalar := safeScalarFuncs[lower]

	if !isAgg && !isWin && !isScalar {
		return "", fmt.Errorf("%w: function %q is not permitted in safe analytical SQL", ErrInvalid, fc.Name)
	}
	if isWin && fc.Over == nil {
		return "", fmt.Errorf("%w: window function %q requires an OVER (...) clause", ErrInvalid, fc.Name)
	}
	if fc.Over != nil && !isWin && !isAgg {
		return "", fmt.Errorf("%w: function %q cannot be used with OVER (...)", ErrInvalid, fc.Name)
	}
	if fc.Filter != nil && !isAgg {
		return "", fmt.Errorf("%w: FILTER (WHERE ...) is only allowed on aggregate functions, not %q", ErrInvalid, fc.Name)
	}
	if (fc.Distinct || len(fc.OrderBy) > 0) && !isAgg {
		return "", fmt.Errorf("%w: DISTINCT / ORDER BY inside arguments is only allowed on aggregate functions", ErrInvalid)
	}
	if fc.Star && lower != "count" {
		return "", fmt.Errorf("%w: '*' argument is only allowed in COUNT(*)", ErrInvalid)
	}

	var argBuf strings.Builder
	if fc.Distinct {
		argBuf.WriteString("DISTINCT ")
	}
	if fc.Star {
		argBuf.WriteString("*")
	} else {
		argParts := make([]string, len(fc.Args))
		for i, a := range fc.Args {
			s, err := c.compileExpr(a, scope)
			if err != nil {
				return "", err
			}
			argParts[i] = s
		}
		argBuf.WriteString(strings.Join(argParts, ", "))
	}
	if len(fc.OrderBy) > 0 {
		ob, err := c.compileOrderBy(fc.OrderBy, scope)
		if err != nil {
			return "", err
		}
		argBuf.WriteString(" ")
		argBuf.WriteString(ob)
	}

	out := lower + "(" + argBuf.String() + ")"
	if fc.Filter != nil {
		fSQL, err := c.compileExpr(fc.Filter, scope)
		if err != nil {
			return "", err
		}
		out += " FILTER (WHERE " + fSQL + ")"
	}
	if fc.Over != nil {
		wSQL, err := c.compileWindowSpec(fc.Over, scope)
		if err != nil {
			return "", err
		}
		out += " OVER (" + wSQL + ")"
	}
	return out, nil
}

func isDelphiScoreCall(e Expr) (*FuncCallExpr, bool) {
	fc, ok := e.(*FuncCallExpr)
	if !ok {
		return nil, false
	}
	return fc, strings.ToLower(fc.Name) == "delphi_score"
}

func extractNumericLiteral(e Expr) (float64, bool) {
	switch v := e.(type) {
	case *IntLit:
		return float64(v.Val), true
	case *FloatLit:
		return v.Val, true
	case *UnaryExpr:
		if v.Op == "+" {
			return extractNumericLiteral(v.Expr)
		}
		if v.Op == "-" {
			if n, ok := extractNumericLiteral(v.Expr); ok {
				return -n, true
			}
		}
	}
	return 0, false
}

func (c *compiler) tryCompileDelphiScorePushdown(e *BinaryExpr, scope *selectScope) (string, bool, error) {
	// Case 1: delphi_score(...) > t (t >= 0) OR delphi_score(...) >= t (t > 0)
	if fc, ok := isDelphiScoreCall(e.Left); ok {
		num, okNum, err := c.extractNumericArg(e.Right)
		if err != nil {
			return "", false, err
		}
		if okNum && ((e.Op == ">" && num >= 0) || (e.Op == ">=" && num > 0)) {
			slot, idSQL, scoreSQL, err := c.compileDelphiScoreMacroParts(fc, scope)
			if err != nil {
				return "", false, err
			}
			rhs, err := c.compileExpr(e.Right, scope)
			if err != nil {
				return "", false, err
			}
			semCTE := quoteIdent(fmt.Sprintf("%ssem_%d", internalPrefix, slot))
			return fmt.Sprintf("(%s = ANY(SELECT external_id FROM %s) AND (%s %s %s))", idSQL, semCTE, scoreSQL, e.Op, rhs), true, nil
		}
	}
	// Case 2: t < delphi_score(...) (t >= 0) OR t <= delphi_score(...) (t > 0)
	if fc, ok := isDelphiScoreCall(e.Right); ok {
		num, okNum, err := c.extractNumericArg(e.Left)
		if err != nil {
			return "", false, err
		}
		if okNum && ((e.Op == "<" && num >= 0) || (e.Op == "<=" && num > 0)) {
			lhs, err := c.compileExpr(e.Left, scope)
			if err != nil {
				return "", false, err
			}
			slot, idSQL, scoreSQL, err := c.compileDelphiScoreMacroParts(fc, scope)
			if err != nil {
				return "", false, err
			}
			semCTE := quoteIdent(fmt.Sprintf("%ssem_%d", internalPrefix, slot))
			return fmt.Sprintf("(%s = ANY(SELECT external_id FROM %s) AND (%s %s %s))", idSQL, semCTE, lhs, e.Op, scoreSQL), true, nil
		}
	}
	return "", false, nil
}

func (c *compiler) compileDelphiScoreMacro(fc *FuncCallExpr, scope *selectScope) (string, error) {
	_, _, scoreSQL, err := c.compileDelphiScoreMacroParts(fc, scope)
	return scoreSQL, err
}

func (c *compiler) compileDelphiScoreMacroParts(fc *FuncCallExpr, scope *selectScope) (int, string, string, error) {
	if fc.Filter != nil || fc.Over != nil || fc.Distinct || fc.Star || len(fc.OrderBy) > 0 {
		return 0, "", "", fmt.Errorf("%w: delphi_score() does not accept DISTINCT, *, ORDER BY, FILTER, or OVER", ErrInvalid)
	}

	var (
		targetCol *AuthorizedCollection
		idSQL     string
		queryStr  string
		profStr   string
		err       error
	)

	if c.catalog.SingleCollection {
		targetCol = c.catalog.PrimaryCol
		switch len(fc.Args) {
		case 1:
			// delphi_score('query' | :query)
			qv, ok, aerr := c.extractStringArg(fc.Args[0])
			if aerr != nil {
				return 0, "", "", aerr
			}
			if !ok {
				return 0, "", "", fmt.Errorf("%w: delphi_score('query') requires a string literal or :param query", ErrInvalid)
			}
			queryStr = qv
			idSQL, err = inferExternalIDExpr(scope, targetCol.Collection.ID)
			if err != nil {
				return 0, "", "", err
			}
		case 2:
			// delphi_score('query', 'profile') OR delphi_score(external_id_expr, 'query')
			if qv, ok0, aerr := c.extractStringArg(fc.Args[0]); aerr != nil {
				return 0, "", "", aerr
			} else if ok0 {
				pv, ok1, perr := c.extractStringArg(fc.Args[1])
				if perr != nil {
					return 0, "", "", perr
				}
				if !ok1 {
					return 0, "", "", fmt.Errorf("%w: delphi_score('query', 'profile') requires a string literal or :param profile", ErrInvalid)
				}
				queryStr = qv
				profStr = pv
				idSQL, err = inferExternalIDExpr(scope, targetCol.Collection.ID)
				if err != nil {
					return 0, "", "", err
				}
			} else {
				qv, ok1, qerr := c.extractStringArg(fc.Args[1])
				if qerr != nil {
					return 0, "", "", qerr
				}
				if !ok1 {
					return 0, "", "", fmt.Errorf("%w: delphi_score(external_id, 'query') requires a string literal or :param query", ErrInvalid)
				}
				idSQL, err = c.compileExpr(fc.Args[0], scope)
				if err != nil {
					return 0, "", "", err
				}
				queryStr = qv
			}
		case 3:
			// delphi_score(external_id_expr, 'query', 'profile')
			qv, ok1, qerr := c.extractStringArg(fc.Args[1])
			if qerr != nil {
				return 0, "", "", qerr
			}
			pv, ok2, perr := c.extractStringArg(fc.Args[2])
			if perr != nil {
				return 0, "", "", perr
			}
			if !ok1 || !ok2 {
				return 0, "", "", fmt.Errorf("%w: delphi_score(external_id, 'query', 'profile') requires string literal or :param query and profile", ErrInvalid)
			}
			idSQL, err = c.compileExpr(fc.Args[0], scope)
			if err != nil {
				return 0, "", "", err
			}
			queryStr = qv
			profStr = pv
		default:
			return 0, "", "", fmt.Errorf("%w: delphi_score() takes 1 to 3 arguments in single-collection SQL: delphi_score([external_id,] 'query' [, 'profile'])", ErrInvalid)
		}
	} else {
		// Cross-collection mode:
		//   delphi_score('collection', 'query' [, 'profile'])
		//   delphi_score(alias.external_id, 'collection', 'query' [, 'profile'])
		resolveCrossCol := func(name string) (*AuthorizedCollection, error) {
			ac, ok := c.catalog.ColsByLookup[strings.ToLower(strings.TrimSpace(name))]
			if !ok {
				return nil, fmt.Errorf("%w: unknown or unauthorized collection %q in delphi_score()", ErrInvalid, name)
			}
			return ac, nil
		}
		switch len(fc.Args) {
		case 2:
			cv, ok0, cerr := c.extractStringArg(fc.Args[0])
			if cerr != nil {
				return 0, "", "", cerr
			}
			qv, ok1, qerr := c.extractStringArg(fc.Args[1])
			if qerr != nil {
				return 0, "", "", qerr
			}
			if !ok0 || !ok1 {
				return 0, "", "", fmt.Errorf("%w: 2-arg delphi_score('collection', 'query') requires string literals or :params", ErrInvalid)
			}
			targetCol, err = resolveCrossCol(cv)
			if err != nil {
				return 0, "", "", err
			}
			queryStr = qv
			idSQL, err = inferExternalIDExpr(scope, targetCol.Collection.ID)
			if err != nil {
				return 0, "", "", err
			}
		case 3:
			if cv, ok0, cerr := c.extractStringArg(fc.Args[0]); cerr != nil {
				return 0, "", "", cerr
			} else if ok0 {
				// delphi_score('collection', 'query', 'profile')
				qv, ok1, qerr := c.extractStringArg(fc.Args[1])
				if qerr != nil {
					return 0, "", "", qerr
				}
				pv, ok2, perr := c.extractStringArg(fc.Args[2])
				if perr != nil {
					return 0, "", "", perr
				}
				if !ok1 || !ok2 {
					return 0, "", "", fmt.Errorf("%w: delphi_score('collection', 'query', 'profile') requires string literals or :params", ErrInvalid)
				}
				targetCol, err = resolveCrossCol(cv)
				if err != nil {
					return 0, "", "", err
				}
				queryStr = qv
				profStr = pv
				idSQL, err = inferExternalIDExpr(scope, targetCol.Collection.ID)
				if err != nil {
					return 0, "", "", err
				}
			} else {
				// delphi_score(alias.external_id, 'collection', 'query')
				cv, ok1, cerr := c.extractStringArg(fc.Args[1])
				if cerr != nil {
					return 0, "", "", cerr
				}
				qv, ok2, qerr := c.extractStringArg(fc.Args[2])
				if qerr != nil {
					return 0, "", "", qerr
				}
				if !ok1 || !ok2 {
					return 0, "", "", fmt.Errorf("%w: delphi_score(external_id, 'collection', 'query') requires string literal or :param collection and query", ErrInvalid)
				}
				targetCol, err = resolveCrossCol(cv)
				if err != nil {
					return 0, "", "", err
				}
				idSQL, err = c.compileExpr(fc.Args[0], scope)
				if err != nil {
					return 0, "", "", err
				}
				queryStr = qv
			}
		case 4:
			// delphi_score(alias.external_id, 'collection', 'query', 'profile')
			cv, ok1, cerr := c.extractStringArg(fc.Args[1])
			if cerr != nil {
				return 0, "", "", cerr
			}
			qv, ok2, qerr := c.extractStringArg(fc.Args[2])
			if qerr != nil {
				return 0, "", "", qerr
			}
			pv, ok3, perr := c.extractStringArg(fc.Args[3])
			if perr != nil {
				return 0, "", "", perr
			}
			if !ok1 || !ok2 || !ok3 {
				return 0, "", "", fmt.Errorf("%w: delphi_score(external_id, 'collection', 'query', 'profile') requires string literal or :param collection, query, and profile", ErrInvalid)
			}
			targetCol, err = resolveCrossCol(cv)
			if err != nil {
				return 0, "", "", err
			}
			idSQL, err = c.compileExpr(fc.Args[0], scope)
			if err != nil {
				return 0, "", "", err
			}
			queryStr = qv
			profStr = pv
		default:
			return 0, "", "", fmt.Errorf("%w: delphi_score() takes 2 to 4 arguments in cross-collection SQL: delphi_score([alias.external_id,] 'collection', 'query' [, 'profile'])", ErrInvalid)
		}
	}

	slot, err := c.registerMacro(targetCol, queryStr, profStr)
	if err != nil {
		return 0, "", "", err
	}
	semMapCTE := quoteIdent(fmt.Sprintf("%ssem_%d_map", internalPrefix, slot))
	scoreSQL := fmt.Sprintf(`COALESCE(((SELECT scores FROM %s) ->> %s)::double precision, 0.0)`, semMapCTE, idSQL)
	return slot, idSQL, scoreSQL, nil
}

func inferExternalIDExpr(scope *selectScope, colID int) (string, error) {
	var matched []string
	for _, st := range scope.colTables {
		if st.virtual != nil && st.virtual.Collection != nil && st.virtual.Collection.Collection.ID == colID {
			matched = append(matched, st.emittedQual)
		}
	}
	if len(matched) == 1 {
		return matched[0] + `."external_id"`, nil
	}
	if len(matched) == 0 {
		return "", fmt.Errorf("%w: delphi_score() could not infer record external_id from FROM clause; pass external_id explicitly as first argument", ErrInvalid)
	}
	return "", fmt.Errorf("%w: delphi_score() is ambiguous across multiple aliases of the same collection; pass alias.external_id explicitly as first argument", ErrInvalid)
}

func (c *compiler) compileWindowSpec(ws *WindowSpec, scope *selectScope) (string, error) {
	var parts []string
	if len(ws.PartitionBy) > 0 {
		pb := make([]string, len(ws.PartitionBy))
		for i, e := range ws.PartitionBy {
			s, err := c.compileExpr(e, scope)
			if err != nil {
				return "", err
			}
			pb[i] = s
		}
		parts = append(parts, "PARTITION BY "+strings.Join(pb, ", "))
	}
	if len(ws.OrderBy) > 0 {
		ob, err := c.compileOrderBy(ws.OrderBy, scope)
		if err != nil {
			return "", err
		}
		parts = append(parts, ob)
	}
	if ws.Frame != nil {
		startSQL, err := c.compileWindowBound(ws.Frame.Start, scope)
		if err != nil {
			return "", err
		}
		if ws.Frame.End != nil {
			endSQL, err := c.compileWindowBound(*ws.Frame.End, scope)
			if err != nil {
				return "", err
			}
			parts = append(parts, fmt.Sprintf("%s BETWEEN %s AND %s", ws.Frame.Units, startSQL, endSQL))
		} else {
			parts = append(parts, fmt.Sprintf("%s %s", ws.Frame.Units, startSQL))
		}
	}
	return strings.Join(parts, " "), nil
}

func (c *compiler) compileWindowBound(b WindowBound, scope *selectScope) (string, error) {
	switch b.Kind {
	case "CURRENT_ROW":
		return "CURRENT ROW", nil
	case "UNBOUNDED_PRECEDING":
		return "UNBOUNDED PRECEDING", nil
	case "UNBOUNDED_FOLLOWING":
		return "UNBOUNDED FOLLOWING", nil
	case "PRECEDING":
		s, err := c.compileExpr(b.Expr, scope)
		if err != nil {
			return "", err
		}
		return s + " PRECEDING", nil
	case "FOLLOWING":
		s, err := c.compileExpr(b.Expr, scope)
		if err != nil {
			return "", err
		}
		return s + " FOLLOWING", nil
	default:
		return "", fmt.Errorf("%w: invalid window bound %q", ErrInvalid, b.Kind)
	}
}

var allowedExtractFields = map[string]bool{
	"year": true, "quarter": true, "month": true, "week": true, "day": true,
	"dow": true, "isodow": true, "doy": true, "hour": true, "minute": true,
	"second": true, "epoch": true, "milliseconds": true, "microseconds": true,
	"century": true, "decade": true,
}

func compileSafeType(base string, isArray bool) (string, error) {
	if isArray {
		switch base {
		case "text":
			return "text[]", nil
		case "int", "integer", "int4":
			return "integer[]", nil
		case "bigint", "int8":
			return "bigint[]", nil
		default:
			return "", fmt.Errorf("%w: unsupported array cast type %q", ErrInvalid, base+"[]")
		}
	}
	switch base {
	case "text":
		return "text", nil
	case "int", "integer", "int4":
		return "integer", nil
	case "bigint", "int8":
		return "bigint", nil
	case "float8", "double precision":
		return "double precision", nil
	case "numeric":
		return "numeric", nil
	case "boolean", "bool":
		return "boolean", nil
	case "timestamptz":
		return "timestamptz", nil
	case "timestamp":
		return "timestamp", nil
	case "date":
		return "date", nil
	case "interval":
		return "interval", nil
	default:
		return "", fmt.Errorf("%w: cast target type %q is not in the allowlist", ErrInvalid, base)
	}
}

func validateUserIdent(ident string) error {
	if ident == "" {
		return fmt.Errorf("%w: empty identifier", ErrInvalid)
	}
	if len(ident) > 128 {
		return fmt.Errorf("%w: identifier %q exceeds 128 bytes", ErrInvalid, ident[:32])
	}
	if strings.ContainsRune(ident, '\x00') {
		return fmt.Errorf("%w: identifier contains NUL byte", ErrInvalid)
	}
	if strings.HasPrefix(strings.ToLower(ident), internalPrefix) {
		return fmt.Errorf("%w: identifier %q uses reserved internal prefix %q", ErrInvalid, ident, internalPrefix)
	}
	return nil
}

func quoteIdent(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}
