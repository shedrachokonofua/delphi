package sqlquery

import (
	"fmt"
	"strconv"
	"strings"
)

// Parse parses a single read-only PostgreSQL SELECT/WITH query into a validated AST.
func Parse(sql string) (*Query, error) {
	trimmed := strings.TrimSpace(sql)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: SQL query cannot be empty", ErrInvalid)
	}
	toks, err := tokenize(trimmed)
	if err != nil {
		return nil, err
	}
	p := &parser{toks: toks}
	q, err := p.parseTopLevel()
	if err != nil {
		return nil, err
	}
	return q, nil
}

type parser struct {
	toks  []token
	pos   int
	depth int
}

func (p *parser) enter() error {
	p.depth++
	if p.depth > MaxASTDepth {
		return fmt.Errorf("%w: query nesting exceeds maximum depth (%d)", ErrInvalid, MaxASTDepth)
	}
	return nil
}

func (p *parser) leave() {
	if p.depth > 0 {
		p.depth--
	}
}

func (p *parser) cur() token {
	if p.pos >= len(p.toks) {
		return token{kind: tokEOF}
	}
	return p.toks[p.pos]
}

func (p *parser) peekAt(offset int) token {
	idx := p.pos + offset
	if idx < 0 || idx >= len(p.toks) {
		return token{kind: tokEOF}
	}
	return p.toks[idx]
}

func (p *parser) advance() token {
	t := p.cur()
	if p.pos < len(p.toks) {
		p.pos++
	}
	return t
}

func (p *parser) matchKeyword(kw string) bool {
	if p.cur().isKeyword(kw) {
		p.advance()
		return true
	}
	return false
}

func (p *parser) expectKeyword(kw string) error {
	if !p.matchKeyword(kw) {
		return fmt.Errorf("%w: expected keyword %s near %q", ErrInvalid, kw, p.cur().val)
	}
	return nil
}

func (p *parser) expectKind(kind tokenKind, label string) (token, error) {
	t := p.cur()
	if t.kind != kind {
		return token{}, fmt.Errorf("%w: expected %s near %q", ErrInvalid, label, t.val)
	}
	p.advance()
	return t, nil
}

var forbiddenLeadingKeywords = map[string]bool{
	"INSERT": true, "UPDATE": true, "DELETE": true, "DROP": true, "ALTER": true,
	"CREATE": true, "COPY": true, "DO": true, "CALL": true, "SET": true,
	"LOCK": true, "EXPLAIN": true, "TRUNCATE": true, "GRANT": true, "REVOKE": true,
	"VACUUM": true, "ANALYZE": true, "PREPARE": true, "EXECUTE": true, "DEALLOCATE": true,
	"MERGE": true, "SHOW": true, "RESET": true, "LISTEN": true, "NOTIFY": true,
	"BEGIN": true, "COMMIT": true, "ROLLBACK": true, "SAVEPOINT": true, "VALUES": true,
	"TABLE": true, "DISCARD": true, "REINDEX": true, "CLUSTER": true, "COMMENT": true,
}

func (p *parser) parseTopLevel() (*Query, error) {
	t := p.cur()
	if t.kind == tokEOF {
		return nil, fmt.Errorf("%w: SQL query cannot be empty", ErrInvalid)
	}
	if t.kind == tokIdent && forbiddenLeadingKeywords[t.upper] {
		return nil, fmt.Errorf("%w: only read-only SELECT queries are permitted (%s is forbidden)", ErrInvalid, t.upper)
	}
	if !t.isKeyword("SELECT") && !t.isKeyword("WITH") && t.kind != tokLParen {
		return nil, fmt.Errorf("%w: only read-only SELECT/WITH queries are permitted near %q", ErrInvalid, t.val)
	}

	q, err := p.parseQuery()
	if err != nil {
		return nil, err
	}

	// Allow at most one optional trailing semicolon; reject any additional statements.
	if p.cur().kind == tokSemicolon {
		p.advance()
	}
	if p.cur().kind != tokEOF {
		if p.cur().kind == tokSemicolon {
			return nil, fmt.Errorf("%w: multiple statements are not permitted", ErrInvalid)
		}
		return nil, fmt.Errorf("%w: unexpected token %q after query", ErrInvalid, p.cur().val)
	}
	return q, nil
}

func (p *parser) parseQuery() (*Query, error) {
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer p.leave()

	q := &Query{}
	if p.cur().isKeyword("WITH") {
		w, err := p.parseWith()
		if err != nil {
			return nil, err
		}
		q.With = w
	}

	body, err := p.parseSetExpr()
	if err != nil {
		return nil, err
	}
	q.Body = body

	if p.matchKeyword("ORDER") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		obs, err := p.parseOrderByList()
		if err != nil {
			return nil, err
		}
		q.OrderBy = obs
	}

	// Parse LIMIT and OFFSET in either order (PostgreSQL supports both orders).
	for {
		if p.matchKeyword("LIMIT") {
			if q.Limit != nil || q.LimitParam != nil {
				return nil, fmt.Errorf("%w: duplicate LIMIT clause", ErrInvalid)
			}
			if p.matchKeyword("ALL") {
				// LIMIT ALL => leave nil so compiler applies max_rows cap
				continue
			}
			if p.cur().kind == tokParam {
				name := p.advance().val
				q.LimitParam = &name
				continue
			}
			v, err := p.parseNonNegInt("LIMIT")
			if err != nil {
				return nil, err
			}
			q.Limit = &v
			continue
		}
		if p.matchKeyword("OFFSET") {
			if q.Offset != nil || q.OffsetParam != nil {
				return nil, fmt.Errorf("%w: duplicate OFFSET clause", ErrInvalid)
			}
			if p.cur().kind == tokParam {
				name := p.advance().val
				q.OffsetParam = &name
				if p.cur().isKeyword("ROW") || p.cur().isKeyword("ROWS") {
					p.advance()
				}
				continue
			}
			v, err := p.parseNonNegInt("OFFSET")
			if err != nil {
				return nil, err
			}
			if p.cur().isKeyword("ROW") || p.cur().isKeyword("ROWS") {
				p.advance()
			}
			q.Offset = &v
			continue
		}
		break
	}

	// Reject locking clauses (FOR UPDATE / FOR SHARE / etc.) and FETCH / WINDOW.
	if p.cur().isKeyword("FOR") {
		return nil, fmt.Errorf("%w: FOR UPDATE / FOR SHARE locking clauses are not permitted", ErrInvalid)
	}
	if p.cur().isKeyword("FETCH") {
		return nil, fmt.Errorf("%w: FETCH clause is not supported; use LIMIT / OFFSET", ErrInvalid)
	}
	if p.cur().isKeyword("WINDOW") {
		return nil, fmt.Errorf("%w: named WINDOW clauses are not supported; inline OVER (...)", ErrInvalid)
	}

	return q, nil
}

func (p *parser) parseNonNegInt(clause string) (int64, error) {
	t := p.cur()
	if t.kind != tokInt {
		return 0, fmt.Errorf("%w: %s requires a non-negative integer literal", ErrInvalid, clause)
	}
	p.advance()
	v, err := strconv.ParseInt(t.val, 10, 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("%w: invalid %s value %q", ErrInvalid, clause, t.val)
	}
	return v, nil
}

func (p *parser) parseWith() (*WithClause, error) {
	if err := p.expectKeyword("WITH"); err != nil {
		return nil, err
	}
	if p.cur().isKeyword("RECURSIVE") {
		return nil, fmt.Errorf("%w: WITH RECURSIVE is not permitted", ErrInvalid)
	}
	w := &WithClause{}
	for {
		if len(w.CTEs) >= MaxCTEs {
			return nil, fmt.Errorf("%w: at most %d CTEs are permitted per query", ErrInvalid, MaxCTEs)
		}
		name, _, err := p.parseIdent("CTE name")
		if err != nil {
			return nil, err
		}
		var cols []string
		if p.cur().kind == tokLParen {
			p.advance()
			for {
				col, _, err := p.parseIdent("CTE column name")
				if err != nil {
					return nil, err
				}
				cols = append(cols, col)
				if p.cur().kind == tokComma {
					p.advance()
					continue
				}
				break
			}
			if _, err := p.expectKind(tokRParen, "')'"); err != nil {
				return nil, err
			}
		}
		if err := p.expectKeyword("AS"); err != nil {
			return nil, err
		}
		// Reject NOT MATERIALIZED / MATERIALIZED modifier or accept cleanly; reject SEARCH/CYCLE
		if p.cur().isKeyword("NOT") && p.peekAt(1).isKeyword("MATERIALIZED") {
			p.advance()
			p.advance()
		} else if p.cur().isKeyword("MATERIALIZED") {
			p.advance()
		}
		if _, err := p.expectKind(tokLParen, "'('"); err != nil {
			return nil, err
		}
		// Check for DML inside CTE (e.g. WITH x AS (DELETE FROM ...) SELECT ...)
		if p.cur().kind == tokIdent && forbiddenLeadingKeywords[p.cur().upper] {
			return nil, fmt.Errorf("%w: data-modifying CTE (%s) is forbidden", ErrInvalid, p.cur().upper)
		}
		cteQuery, err := p.parseQuery()
		if err != nil {
			return nil, err
		}
		if _, err := p.expectKind(tokRParen, "')'"); err != nil {
			return nil, err
		}
		w.CTEs = append(w.CTEs, CTE{Name: name, Columns: cols, Query: cteQuery})
		if p.cur().kind == tokComma {
			p.advance()
			continue
		}
		break
	}
	return w, nil
}

func (p *parser) parseSetExpr() (SetExpr, error) {
	left, err := p.parseIntersectExpr()
	if err != nil {
		return nil, err
	}
	for p.cur().isKeyword("UNION") || p.cur().isKeyword("EXCEPT") {
		op := p.advance().upper
		all := false
		if p.matchKeyword("ALL") {
			all = true
		} else {
			p.matchKeyword("DISTINCT")
		}
		right, err := p.parseIntersectExpr()
		if err != nil {
			return nil, err
		}
		left = &SetOpExpr{Op: op, All: all, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseIntersectExpr() (SetExpr, error) {
	left, err := p.parseSetTerm()
	if err != nil {
		return nil, err
	}
	for p.cur().isKeyword("INTERSECT") {
		p.advance()
		all := false
		if p.matchKeyword("ALL") {
			all = true
		} else {
			p.matchKeyword("DISTINCT")
		}
		right, err := p.parseSetTerm()
		if err != nil {
			return nil, err
		}
		left = &SetOpExpr{Op: "INTERSECT", All: all, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseSetTerm() (SetExpr, error) {
	if p.cur().kind == tokLParen {
		p.advance()
		q, err := p.parseQuery()
		if err != nil {
			return nil, err
		}
		if _, err := p.expectKind(tokRParen, "')'"); err != nil {
			return nil, err
		}
		return &ParenQuery{Query: q}, nil
	}
	return p.parseSelect()
}

func (p *parser) parseSelect() (*SelectStmt, error) {
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer p.leave()

	if err := p.expectKeyword("SELECT"); err != nil {
		return nil, err
	}
	stmt := &SelectStmt{}

	if p.matchKeyword("DISTINCT") {
		if p.matchKeyword("ON") {
			if _, err := p.expectKind(tokLParen, "'('"); err != nil {
				return nil, err
			}
			for {
				e, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				stmt.DistinctOn = append(stmt.DistinctOn, e)
				if p.cur().kind == tokComma {
					p.advance()
					continue
				}
				break
			}
			if _, err := p.expectKind(tokRParen, "')'"); err != nil {
				return nil, err
			}
		} else {
			stmt.Distinct = true
		}
	} else {
		p.matchKeyword("ALL")
	}

	// Projection list
	for {
		item, err := p.parseSelectItem()
		if err != nil {
			return nil, err
		}
		stmt.Projection = append(stmt.Projection, item)
		if p.cur().kind == tokComma {
			p.advance()
			continue
		}
		break
	}

	// Reject SELECT ... INTO
	if p.cur().isKeyword("INTO") {
		return nil, fmt.Errorf("%w: SELECT INTO is not permitted", ErrInvalid)
	}

	// Optional FROM clause
	if p.matchKeyword("FROM") {
		twj, err := p.parseTableWithJoins()
		if err != nil {
			return nil, err
		}
		if p.cur().kind == tokComma {
			return nil, fmt.Errorf("%w: comma-separated FROM tables are not permitted; use explicit JOIN ... ON/USING or CROSS JOIN", ErrInvalid)
		}
		stmt.From = twj
	}

	// Optional WHERE clause
	if p.matchKeyword("WHERE") {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		stmt.Where = e
	}

	// Optional GROUP BY clause
	if p.matchKeyword("GROUP") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		if p.cur().isKeyword("ALL") || p.cur().isKeyword("DISTINCT") {
			return nil, fmt.Errorf("%w: GROUP BY ALL/DISTINCT is not supported", ErrInvalid)
		}
		for {
			if p.cur().isKeyword("ROLLUP") || p.cur().isKeyword("CUBE") || p.cur().isKeyword("GROUPING") {
				return nil, fmt.Errorf("%w: GROUP BY ROLLUP/CUBE/GROUPING SETS is not supported", ErrInvalid)
			}
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			stmt.GroupBy = append(stmt.GroupBy, e)
			if p.cur().kind == tokComma {
				p.advance()
				continue
			}
			break
		}
	}

	// Optional HAVING clause
	if p.matchKeyword("HAVING") {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		stmt.Having = e
	}

	if p.cur().isKeyword("WINDOW") {
		return nil, fmt.Errorf("%w: named WINDOW clauses are not supported; inline OVER (...)", ErrInvalid)
	}

	return stmt, nil
}

var projectionStopKeywords = map[string]bool{
	"FROM": true, "WHERE": true, "GROUP": true, "HAVING": true, "ORDER": true,
	"LIMIT": true, "OFFSET": true, "UNION": true, "INTERSECT": true, "EXCEPT": true,
	"INTO": true, "FOR": true, "FETCH": true, "WINDOW": true,
	"JOIN": true, "INNER": true, "LEFT": true, "RIGHT": true, "FULL": true, "CROSS": true,
	"NATURAL": true, "ON": true, "USING": true, "WHEN": true, "THEN": true, "ELSE": true, "END": true,
}

func (p *parser) parseSelectItem() (SelectItem, error) {
	if p.cur().kind == tokStar {
		p.advance()
		return SelectItem{Wildcard: true}, nil
	}
	// Check qualified wildcard: ident.* or "ident".*
	if (p.cur().kind == tokIdent || p.cur().kind == tokQuotedIdent) &&
		p.peekAt(1).kind == tokDot && p.peekAt(2).kind == tokStar {
		qual := p.advance().val
		p.advance() // .
		p.advance() // *
		return SelectItem{Wildcard: true, Qualifier: qual}, nil
	}

	e, err := p.parseExpr()
	if err != nil {
		return SelectItem{}, err
	}
	item := SelectItem{Expr: e}
	if p.matchKeyword("AS") {
		alias, _, err := p.parseIdent("column alias")
		if err != nil {
			return SelectItem{}, err
		}
		item.Alias = alias
		item.HasExplicitAs = true
	} else if p.cur().kind == tokQuotedIdent || (p.cur().kind == tokIdent && !projectionStopKeywords[p.cur().upper]) {
		item.Alias = p.advance().val
	}
	return item, nil
}

var tableAliasStopKeywords = map[string]bool{
	"WHERE": true, "GROUP": true, "HAVING": true, "ORDER": true, "LIMIT": true, "OFFSET": true,
	"UNION": true, "INTERSECT": true, "EXCEPT": true, "FOR": true, "FETCH": true, "WINDOW": true,
	"JOIN": true, "INNER": true, "LEFT": true, "RIGHT": true, "FULL": true, "CROSS": true,
	"OUTER": true, "NATURAL": true, "ON": true, "USING": true, "LATERAL": true, "TABLESAMPLE": true,
	"INTO": true, "SET": true,
}

func (p *parser) parseTableWithJoins() (*TableWithJoins, error) {
	primary, err := p.parseTableFactor()
	if err != nil {
		return nil, err
	}
	twj := &TableWithJoins{Primary: primary}

	for {
		if p.cur().isKeyword("NATURAL") {
			return nil, fmt.Errorf("%w: NATURAL JOIN is not supported; use explicit ON or USING", ErrInvalid)
		}
		joinType := ""
		switch {
		case p.matchKeyword("JOIN"):
			joinType = "INNER"
		case p.matchKeyword("INNER"):
			if err := p.expectKeyword("JOIN"); err != nil {
				return nil, err
			}
			joinType = "INNER"
		case p.matchKeyword("LEFT"):
			p.matchKeyword("OUTER")
			if err := p.expectKeyword("JOIN"); err != nil {
				return nil, err
			}
			joinType = "LEFT"
		case p.matchKeyword("RIGHT"):
			p.matchKeyword("OUTER")
			if err := p.expectKeyword("JOIN"); err != nil {
				return nil, err
			}
			joinType = "RIGHT"
		case p.matchKeyword("FULL"):
			p.matchKeyword("OUTER")
			if err := p.expectKeyword("JOIN"); err != nil {
				return nil, err
			}
			joinType = "FULL"
		case p.matchKeyword("CROSS"):
			if err := p.expectKeyword("JOIN"); err != nil {
				return nil, err
			}
			joinType = "CROSS"
		}
		if joinType == "" {
			break
		}
		if len(twj.Joins) >= MaxJoinsPerSelect {
			return nil, fmt.Errorf("%w: at most %d JOIN clauses are permitted per SELECT", ErrInvalid, MaxJoinsPerSelect)
		}
		rhs, err := p.parseTableFactor()
		if err != nil {
			return nil, err
		}
		jc := JoinClause{Type: joinType, Right: rhs}
		if joinType == "CROSS" {
			if p.cur().isKeyword("ON") || p.cur().isKeyword("USING") {
				return nil, fmt.Errorf("%w: CROSS JOIN does not accept ON or USING", ErrInvalid)
			}
		} else {
			if p.matchKeyword("ON") {
				cond, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				jc.On = cond
			} else if p.matchKeyword("USING") {
				if _, err := p.expectKind(tokLParen, "'('"); err != nil {
					return nil, err
				}
				for {
					col, _, err := p.parseIdent("USING column")
					if err != nil {
						return nil, err
					}
					jc.Using = append(jc.Using, col)
					if p.cur().kind == tokComma {
						p.advance()
						continue
					}
					break
				}
				if _, err := p.expectKind(tokRParen, "')'"); err != nil {
					return nil, err
				}
			} else {
				return nil, fmt.Errorf("%w: %s JOIN requires an ON or USING clause", ErrInvalid, joinType)
			}
		}
		twj.Joins = append(twj.Joins, jc)
	}
	return twj, nil
}

func (p *parser) parseTableFactor() (TableFactor, error) {
	if p.cur().isKeyword("LATERAL") {
		return nil, fmt.Errorf("%w: LATERAL subqueries and table functions are not permitted", ErrInvalid)
	}

	if p.cur().kind == tokLParen {
		p.advance()
		// Derived subquery if starts with SELECT / WITH / '('
		if p.cur().isKeyword("SELECT") || p.cur().isKeyword("WITH") || p.cur().kind == tokLParen {
			sub, err := p.parseQuery()
			if err != nil {
				return nil, err
			}
			if _, err := p.expectKind(tokRParen, "')'"); err != nil {
				return nil, err
			}
			if p.cur().isKeyword("TABLESAMPLE") {
				return nil, fmt.Errorf("%w: TABLESAMPLE is not permitted", ErrInvalid)
			}
			alias, colAliases, err := p.parseOptionalTableAlias()
			if err != nil {
				return nil, err
			}
			if alias == "" {
				return nil, fmt.Errorf("%w: derived subquery in FROM must have an alias", ErrInvalid)
			}
			return &SubqueryTable{Query: sub, Alias: alias, ColAliases: colAliases}, nil
		}
		// Otherwise nested join: (a JOIN b ON ...)
		inner, err := p.parseTableWithJoins()
		if err != nil {
			return nil, err
		}
		if _, err := p.expectKind(tokRParen, "')'"); err != nil {
			return nil, err
		}
		return &NestedJoinTable{Inner: inner}, nil
	}

	first, firstQuoted, err := p.parseIdent("table name")
	if err != nil {
		return nil, err
	}
	if p.cur().kind == tokLParen {
		return nil, fmt.Errorf("%w: table-valued function %q is not permitted in FROM", ErrInvalid, first)
	}

	ref := &TableRef{Name: first, Quoted: firstQuoted}
	if p.cur().kind == tokDot {
		p.advance()
		second, secondQuoted, err := p.parseIdent("table name")
		if err != nil {
			return nil, err
		}
		if p.cur().kind == tokDot {
			return nil, fmt.Errorf("%w: three-part table names are not permitted", ErrInvalid)
		}
		if p.cur().kind == tokLParen {
			return nil, fmt.Errorf("%w: table-valued function %s.%s is not permitted in FROM", ErrInvalid, first, second)
		}
		ref.Schema = first
		ref.Name = second
		ref.Quoted = firstQuoted || secondQuoted
	}

	if p.cur().isKeyword("TABLESAMPLE") {
		return nil, fmt.Errorf("%w: TABLESAMPLE is not permitted", ErrInvalid)
	}

	alias, colAliases, err := p.parseOptionalTableAlias()
	if err != nil {
		return nil, err
	}
	ref.Alias = alias
	ref.ColAliases = colAliases
	return ref, nil
}

func (p *parser) parseOptionalTableAlias() (string, []string, error) {
	hasAs := p.matchKeyword("AS")
	var alias string
	if hasAs {
		var err error
		alias, _, err = p.parseIdent("table alias")
		if err != nil {
			return "", nil, err
		}
	} else if p.cur().kind == tokQuotedIdent || (p.cur().kind == tokIdent && !tableAliasStopKeywords[p.cur().upper]) {
		alias = p.advance().val
	} else {
		return "", nil, nil
	}

	var cols []string
	if p.cur().kind == tokLParen {
		p.advance()
		for {
			c, _, err := p.parseIdent("alias column")
			if err != nil {
				return "", nil, err
			}
			cols = append(cols, c)
			if p.cur().kind == tokComma {
				p.advance()
				continue
			}
			break
		}
		if _, err := p.expectKind(tokRParen, "')'"); err != nil {
			return "", nil, err
		}
	}
	return alias, cols, nil
}

func (p *parser) parseOrderByList() ([]OrderByItem, error) {
	var out []OrderByItem
	for {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		item := OrderByItem{Expr: e}
		if p.matchKeyword("ASC") {
			f := false
			item.Desc = &f
		} else if p.matchKeyword("DESC") {
			t := true
			item.Desc = &t
		} else if p.cur().isKeyword("USING") {
			return nil, fmt.Errorf("%w: ORDER BY USING is not supported", ErrInvalid)
		}
		if p.matchKeyword("NULLS") {
			if p.matchKeyword("FIRST") {
				t := true
				item.NullsFirst = &t
			} else if p.matchKeyword("LAST") {
				f := false
				item.NullsFirst = &f
			} else {
				return nil, fmt.Errorf("%w: expected FIRST or LAST after NULLS", ErrInvalid)
			}
		}
		out = append(out, item)
		if p.cur().kind == tokComma {
			p.advance()
			continue
		}
		break
	}
	return out, nil
}

// --- Expression Grammar (PostgreSQL precedence order) ---

func (p *parser) parseExpr() (Expr, error) {
	return p.parseOr()
}

func (p *parser) parseOr() (Expr, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	for p.matchKeyword("OR") {
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "OR", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseAnd() (Expr, error) {
	left, err := p.parseNot()
	if err != nil {
		return nil, err
	}
	for p.matchKeyword("AND") {
		right, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "AND", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseNot() (Expr, error) {
	if p.matchKeyword("NOT") {
		if err := p.enter(); err != nil {
			return nil, err
		}
		defer p.leave()
		inner, err := p.parseNot()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: "NOT", Expr: inner}, nil
	}
	return p.parseIs()
}

func (p *parser) parseIs() (Expr, error) {
	left, err := p.parseComparison()
	if err != nil {
		return nil, err
	}
	for p.matchKeyword("IS") {
		not := p.matchKeyword("NOT")
		switch {
		case p.matchKeyword("NULL"):
			left = &IsExpr{Expr: left, Not: not, Kind: "NULL"}
		case p.matchKeyword("TRUE"):
			left = &IsExpr{Expr: left, Not: not, Kind: "TRUE"}
		case p.matchKeyword("FALSE"):
			left = &IsExpr{Expr: left, Not: not, Kind: "FALSE"}
		case p.matchKeyword("DISTINCT"):
			if err := p.expectKeyword("FROM"); err != nil {
				return nil, err
			}
			rhs, err := p.parseComparison()
			if err != nil {
				return nil, err
			}
			left = &IsExpr{Expr: left, Not: not, Kind: "DISTINCT_FROM", Distinct: rhs}
		default:
			return nil, fmt.Errorf("%w: expected NULL, TRUE, FALSE, or DISTINCT FROM after IS near %q", ErrInvalid, p.cur().val)
		}
	}
	return left, nil
}

func (p *parser) parseComparison() (Expr, error) {
	left, err := p.parseConcat()
	if err != nil {
		return nil, err
	}

	for {
		// Negated predicates: NOT IN, NOT BETWEEN, NOT LIKE, NOT ILIKE
		if p.cur().isKeyword("NOT") && (p.peekAt(1).isKeyword("IN") || p.peekAt(1).isKeyword("BETWEEN") || p.peekAt(1).isKeyword("LIKE") || p.peekAt(1).isKeyword("ILIKE") || p.peekAt(1).isKeyword("SIMILAR")) {
			p.advance() // NOT
			switch {
			case p.matchKeyword("IN"):
				left, err = p.parseInTail(left, true)
			case p.matchKeyword("BETWEEN"):
				left, err = p.parseBetweenTail(left, true)
			case p.matchKeyword("LIKE"):
				left, err = p.parseLikeTail(left, true, false)
			case p.matchKeyword("ILIKE"):
				left, err = p.parseLikeTail(left, true, true)
			case p.cur().isKeyword("SIMILAR"):
				return nil, fmt.Errorf("%w: SIMILAR TO is not supported; use ILIKE or ~ / ~*", ErrInvalid)
			}
			if err != nil {
				return nil, err
			}
			continue
		}

		if p.matchKeyword("IN") {
			left, err = p.parseInTail(left, false)
			if err != nil {
				return nil, err
			}
			continue
		}
		if p.matchKeyword("BETWEEN") {
			left, err = p.parseBetweenTail(left, false)
			if err != nil {
				return nil, err
			}
			continue
		}
		if p.matchKeyword("LIKE") {
			left, err = p.parseLikeTail(left, false, false)
			if err != nil {
				return nil, err
			}
			continue
		}
		if p.matchKeyword("ILIKE") {
			left, err = p.parseLikeTail(left, false, true)
			if err != nil {
				return nil, err
			}
			continue
		}
		if p.cur().isKeyword("SIMILAR") {
			return nil, fmt.Errorf("%w: SIMILAR TO is not supported; use ILIKE or ~ / ~*", ErrInvalid)
		}

		// Comparison / regex / array operators
		if p.cur().kind == tokOp {
			op := p.cur().val
			switch op {
			case "=", "!=", "<>", "<", "<=", ">", ">=":
				p.advance()
				// Support <op> ANY(expr) and <op> ALL(expr)
				if p.cur().isKeyword("ANY") || p.cur().isKeyword("ALL") || p.cur().isKeyword("SOME") {
					quant := p.advance().upper
					if quant == "SOME" {
						quant = "ANY"
					}
					if _, err := p.expectKind(tokLParen, "'('"); err != nil {
						return nil, err
					}
					rhs, err := p.parseExpr()
					if err != nil {
						return nil, err
					}
					if _, err := p.expectKind(tokRParen, "')'"); err != nil {
						return nil, err
					}
					left = &AnyAllExpr{Left: left, Op: op, Quant: quant, Right: rhs}
					continue
				}
				rhs, err := p.parseConcat()
				if err != nil {
					return nil, err
				}
				left = &BinaryExpr{Op: op, Left: left, Right: rhs}
				continue
			case "~", "~*", "!~", "!~*", "@>", "&&":
				p.advance()
				rhs, err := p.parseConcat()
				if err != nil {
					return nil, err
				}
				left = &BinaryExpr{Op: op, Left: left, Right: rhs}
				continue
			}
		}
		break
	}
	return left, nil
}

func (p *parser) parseInTail(left Expr, negated bool) (Expr, error) {
	if _, err := p.expectKind(tokLParen, "'('"); err != nil {
		return nil, err
	}
	if p.cur().isKeyword("SELECT") || p.cur().isKeyword("WITH") {
		sub, err := p.parseQuery()
		if err != nil {
			return nil, err
		}
		if _, err := p.expectKind(tokRParen, "')'"); err != nil {
			return nil, err
		}
		return &InExpr{Expr: left, Not: negated, Subquery: sub}, nil
	}
	var items []Expr
	for {
		e, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		items = append(items, e)
		if p.cur().kind == tokComma {
			p.advance()
			continue
		}
		break
	}
	if _, err := p.expectKind(tokRParen, "')'"); err != nil {
		return nil, err
	}
	return &InExpr{Expr: left, Not: negated, List: items}, nil
}

func (p *parser) parseBetweenTail(left Expr, negated bool) (Expr, error) {
	low, err := p.parseConcat()
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("AND"); err != nil {
		return nil, err
	}
	high, err := p.parseConcat()
	if err != nil {
		return nil, err
	}
	return &BetweenExpr{Expr: left, Not: negated, Low: low, High: high}, nil
}

func (p *parser) parseLikeTail(left Expr, negated, ilike bool) (Expr, error) {
	if p.cur().isKeyword("ANY") || p.cur().isKeyword("ALL") {
		return nil, fmt.Errorf("%w: LIKE/ILIKE ANY/ALL is not supported", ErrInvalid)
	}
	pat, err := p.parseConcat()
	if err != nil {
		return nil, err
	}
	var esc Expr
	if p.matchKeyword("ESCAPE") {
		esc, err = p.parseConcat()
		if err != nil {
			return nil, err
		}
	}
	return &LikeExpr{Expr: left, Not: negated, ILike: ilike, Pattern: pat, Escape: esc}, nil
}

func (p *parser) parseConcat() (Expr, error) {
	left, err := p.parseAdditive()
	if err != nil {
		return nil, err
	}
	for p.cur().kind == tokOp && p.cur().val == "||" {
		p.advance()
		right, err := p.parseAdditive()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: "||", Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseAdditive() (Expr, error) {
	left, err := p.parseMultiplicative()
	if err != nil {
		return nil, err
	}
	for p.cur().kind == tokOp && (p.cur().val == "+" || p.cur().val == "-") {
		op := p.advance().val
		right, err := p.parseMultiplicative()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseMultiplicative() (Expr, error) {
	left, err := p.parseJSONOp()
	if err != nil {
		return nil, err
	}
	for (p.cur().kind == tokStar) || (p.cur().kind == tokOp && (p.cur().val == "/" || p.cur().val == "%")) {
		op := p.advance().val
		right, err := p.parseJSONOp()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseJSONOp() (Expr, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	for p.cur().kind == tokOp && (p.cur().val == "->" || p.cur().val == "->>") {
		op := p.advance().val
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		left = &BinaryExpr{Op: op, Left: left, Right: right}
	}
	return left, nil
}

func (p *parser) parseUnary() (Expr, error) {
	if p.cur().kind == tokOp && (p.cur().val == "-" || p.cur().val == "+") {
		if err := p.enter(); err != nil {
			return nil, err
		}
		defer p.leave()
		op := p.advance().val
		inner, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &UnaryExpr{Op: op, Expr: inner}, nil
	}
	return p.parseCastPostfix()
}

func (p *parser) parseCastPostfix() (Expr, error) {
	expr, err := p.parsePrimary()
	if err != nil {
		return nil, err
	}
	for p.cur().kind == tokDoubleColon {
		p.advance()
		tyName, isArr, err := p.parseTypeName()
		if err != nil {
			return nil, err
		}
		expr = &CastExpr{Expr: expr, TypeName: tyName, IsArray: isArr}
	}
	return expr, nil
}

func (p *parser) parsePrimary() (Expr, error) {
	if err := p.enter(); err != nil {
		return nil, err
	}
	defer p.leave()

	t := p.cur()
	switch t.kind {
	case tokParam:
		p.advance()
		return &ParamExpr{Name: t.val}, nil

	case tokString:
		p.advance()
		return &StringLit{Val: t.val}, nil

	case tokInt:
		p.advance()
		v, err := strconv.ParseInt(t.val, 10, 64)
		if err != nil {
			// Overflow i64 -> parse as float64
			fv, ferr := strconv.ParseFloat(t.val, 64)
			if ferr != nil {
				return nil, fmt.Errorf("%w: invalid numeric literal %q", ErrInvalid, t.val)
			}
			return &FloatLit{Val: fv}, nil
		}
		return &IntLit{Val: v}, nil

	case tokFloat:
		p.advance()
		fv, err := strconv.ParseFloat(t.val, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid float literal %q", ErrInvalid, t.val)
		}
		return &FloatLit{Val: fv}, nil

	case tokLParen:
		p.advance()
		if p.cur().isKeyword("SELECT") || p.cur().isKeyword("WITH") {
			sub, err := p.parseQuery()
			if err != nil {
				return nil, err
			}
			if _, err := p.expectKind(tokRParen, "')'"); err != nil {
				return nil, err
			}
			return &SubqueryExpr{Query: sub}, nil
		}
		inner, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if _, err := p.expectKind(tokRParen, "')'"); err != nil {
			return nil, err
		}
		return &ParenExpr{Inner: inner}, nil

	case tokQuotedIdent:
		return p.parseIdentOrCall()

	case tokIdent:
		switch t.upper {
		case "TRUE":
			p.advance()
			return &BoolLit{Val: true}, nil
		case "FALSE":
			p.advance()
			return &BoolLit{Val: false}, nil
		case "NULL":
			p.advance()
			return &NullLit{}, nil
		case "CASE":
			return p.parseCase()
		case "CAST":
			if p.peekAt(1).kind == tokLParen {
				return p.parseCastFunc()
			}
		case "INTERVAL":
			return p.parseInterval()
		case "EXTRACT":
			if p.peekAt(1).kind == tokLParen {
				return p.parseExtract()
			}
		case "SUBSTRING":
			if p.peekAt(1).kind == tokLParen {
				return p.parseSubstring()
			}
		case "TRIM":
			if p.peekAt(1).kind == tokLParen {
				return p.parseTrim()
			}
		case "POSITION":
			if p.peekAt(1).kind == tokLParen {
				return p.parsePosition()
			}
		case "EXISTS":
			if p.peekAt(1).kind == tokLParen {
				p.advance()
				p.advance()
				sub, err := p.parseQuery()
				if err != nil {
					return nil, err
				}
				if _, err := p.expectKind(tokRParen, "')'"); err != nil {
					return nil, err
				}
				return &ExistsExpr{Subquery: sub}, nil
			}
		case "ARRAY":
			if p.peekAt(1).kind == tokLBrack {
				return p.parseArrayLit()
			}
		case "CURRENT_TIMESTAMP", "CURRENT_DATE":
			name := p.advance().upper
			if p.cur().kind == tokLParen && p.peekAt(1).kind == tokRParen {
				p.advance()
				p.advance()
			}
			return &FuncCallExpr{Name: name}, nil
		}
		return p.parseIdentOrCall()
	}

	return nil, fmt.Errorf("%w: unexpected token %q in expression", ErrInvalid, t.val)
}

func (p *parser) parseIdentOrCall() (Expr, error) {
	first, firstQuoted, err := p.parseIdent("identifier")
	if err != nil {
		return nil, err
	}
	// Function call: name(...)
	if !firstQuoted && p.cur().kind == tokLParen {
		return p.parseFuncCall("", first)
	}
	// Compound identifier or schema.func(...)
	if p.cur().kind == tokDot {
		parts := []string{first}
		for p.cur().kind == tokDot {
			p.advance()
			part, partQuoted, err := p.parseIdent("identifier")
			if err != nil {
				return nil, err
			}
			if !partQuoted && len(parts) == 1 && p.cur().kind == tokLParen {
				return p.parseFuncCall(parts[0], part)
			}
			parts = append(parts, part)
		}
		return &CompoundIdentExpr{Parts: parts}, nil
	}
	return &IdentExpr{Name: first, Quoted: firstQuoted}, nil
}

func (p *parser) parseFuncCall(schema, name string) (Expr, error) {
	if _, err := p.expectKind(tokLParen, "'('"); err != nil {
		return nil, err
	}
	fc := &FuncCallExpr{Schema: schema, Name: name}
	if p.cur().kind != tokRParen {
		if p.matchKeyword("DISTINCT") {
			fc.Distinct = true
		} else {
			p.matchKeyword("ALL")
		}
		if p.cur().kind == tokStar {
			p.advance()
			fc.Star = true
		} else {
			for {
				arg, err := p.parseExpr()
				if err != nil {
					return nil, err
				}
				fc.Args = append(fc.Args, arg)
				if p.cur().kind == tokComma {
					p.advance()
					continue
				}
				break
			}
		}
		if p.matchKeyword("ORDER") {
			if err := p.expectKeyword("BY"); err != nil {
				return nil, err
			}
			obs, err := p.parseOrderByList()
			if err != nil {
				return nil, err
			}
			fc.OrderBy = obs
		}
	}
	if _, err := p.expectKind(tokRParen, "')'"); err != nil {
		return nil, err
	}

	// Optional FILTER (WHERE cond)
	if p.matchKeyword("FILTER") {
		if _, err := p.expectKind(tokLParen, "'('"); err != nil {
			return nil, err
		}
		if err := p.expectKeyword("WHERE"); err != nil {
			return nil, err
		}
		cond, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if _, err := p.expectKind(tokRParen, "')'"); err != nil {
			return nil, err
		}
		fc.Filter = cond
	}

	// Optional OVER (...)
	if p.matchKeyword("OVER") {
		if p.cur().kind != tokLParen {
			return nil, fmt.Errorf("%w: named windows in OVER are not supported; inline OVER (...)", ErrInvalid)
		}
		ws, err := p.parseWindowSpec()
		if err != nil {
			return nil, err
		}
		fc.Over = ws
	}
	return fc, nil
}

func (p *parser) parseWindowSpec() (*WindowSpec, error) {
	if _, err := p.expectKind(tokLParen, "'('"); err != nil {
		return nil, err
	}
	ws := &WindowSpec{}
	if p.matchKeyword("PARTITION") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		for {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			ws.PartitionBy = append(ws.PartitionBy, e)
			if p.cur().kind == tokComma {
				p.advance()
				continue
			}
			break
		}
	}
	if p.matchKeyword("ORDER") {
		if err := p.expectKeyword("BY"); err != nil {
			return nil, err
		}
		obs, err := p.parseOrderByList()
		if err != nil {
			return nil, err
		}
		ws.OrderBy = obs
	}
	if p.cur().isKeyword("ROWS") || p.cur().isKeyword("RANGE") || p.cur().isKeyword("GROUPS") {
		units := p.advance().upper
		frame := &WindowFrame{Units: units}
		if p.matchKeyword("BETWEEN") {
			start, err := p.parseWindowBound()
			if err != nil {
				return nil, err
			}
			if err := p.expectKeyword("AND"); err != nil {
				return nil, err
			}
			end, err := p.parseWindowBound()
			if err != nil {
				return nil, err
			}
			frame.Start = start
			frame.End = &end
		} else {
			start, err := p.parseWindowBound()
			if err != nil {
				return nil, err
			}
			frame.Start = start
		}
		ws.Frame = frame
	}
	if _, err := p.expectKind(tokRParen, "')'"); err != nil {
		return nil, err
	}
	return ws, nil
}

func (p *parser) parseWindowBound() (WindowBound, error) {
	if p.matchKeyword("UNBOUNDED") {
		if p.matchKeyword("PRECEDING") {
			return WindowBound{Kind: "UNBOUNDED_PRECEDING"}, nil
		}
		if p.matchKeyword("FOLLOWING") {
			return WindowBound{Kind: "UNBOUNDED_FOLLOWING"}, nil
		}
		return WindowBound{}, fmt.Errorf("%w: expected PRECEDING or FOLLOWING after UNBOUNDED", ErrInvalid)
	}
	if p.matchKeyword("CURRENT") {
		if err := p.expectKeyword("ROW"); err != nil {
			return WindowBound{}, err
		}
		return WindowBound{Kind: "CURRENT_ROW"}, nil
	}
	e, err := p.parseAdditive()
	if err != nil {
		return WindowBound{}, err
	}
	if p.matchKeyword("PRECEDING") {
		return WindowBound{Kind: "PRECEDING", Expr: e}, nil
	}
	if p.matchKeyword("FOLLOWING") {
		return WindowBound{Kind: "FOLLOWING", Expr: e}, nil
	}
	return WindowBound{}, fmt.Errorf("%w: expected PRECEDING or FOLLOWING in window frame bound", ErrInvalid)
}

func (p *parser) parseCase() (Expr, error) {
	p.advance() // CASE
	c := &CaseExpr{}
	if !p.cur().isKeyword("WHEN") {
		op, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		c.Operand = op
	}
	for p.matchKeyword("WHEN") {
		cond, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if err := p.expectKeyword("THEN"); err != nil {
			return nil, err
		}
		res, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		c.Whens = append(c.Whens, CaseWhen{Cond: cond, Then: res})
	}
	if len(c.Whens) == 0 {
		return nil, fmt.Errorf("%w: CASE requires at least one WHEN branch", ErrInvalid)
	}
	if p.matchKeyword("ELSE") {
		el, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		c.Else = el
	}
	if err := p.expectKeyword("END"); err != nil {
		return nil, err
	}
	return c, nil
}

func (p *parser) parseCastFunc() (Expr, error) {
	p.advance() // CAST
	p.advance() // (
	inner, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("AS"); err != nil {
		return nil, err
	}
	tyName, isArr, err := p.parseTypeName()
	if err != nil {
		return nil, err
	}
	if _, err := p.expectKind(tokRParen, "')'"); err != nil {
		return nil, err
	}
	return &CastExpr{Expr: inner, TypeName: tyName, IsArray: isArr}, nil
}

func (p *parser) parseTypeName() (string, bool, error) {
	if p.cur().kind != tokIdent {
		return "", false, fmt.Errorf("%w: expected type name near %q", ErrInvalid, p.cur().val)
	}
	base := strings.ToLower(p.advance().val)
	// Handle multi-word PostgreSQL type names
	switch base {
	case "double":
		if err := p.expectKeyword("PRECISION"); err != nil {
			return "", false, err
		}
		base = "double precision"
	case "timestamp":
		if p.matchKeyword("WITH") {
			if err := p.expectKeyword("TIME"); err != nil {
				return "", false, err
			}
			if err := p.expectKeyword("ZONE"); err != nil {
				return "", false, err
			}
			base = "timestamptz"
		} else if p.matchKeyword("WITHOUT") {
			if err := p.expectKeyword("TIME"); err != nil {
				return "", false, err
			}
			if err := p.expectKeyword("ZONE"); err != nil {
				return "", false, err
			}
			base = "timestamp"
		}
	case "character":
		if p.matchKeyword("VARYING") {
			base = "text"
		}
	}
	// Reject parameterized precision like numeric(1000,0) unless needed? Simple numeric is clean & safe.
	isArr := false
	if p.cur().kind == tokLBrack && p.peekAt(1).kind == tokRBrack {
		p.advance()
		p.advance()
		isArr = true
	}
	return base, isArr, nil
}

func (p *parser) parseInterval() (Expr, error) {
	p.advance() // INTERVAL
	if p.cur().kind != tokString {
		return nil, fmt.Errorf("%w: INTERVAL requires a string literal (e.g. INTERVAL '7 days')", ErrInvalid)
	}
	val := p.advance().val
	unit := ""
	if p.cur().kind == tokIdent && allowedIntervalUnits[p.cur().upper] {
		unit = p.advance().upper
	}
	return &IntervalLit{Value: val, Unit: unit}, nil
}

var allowedIntervalUnits = map[string]bool{
	"YEAR": true, "MONTH": true, "DAY": true, "HOUR": true, "MINUTE": true, "SECOND": true,
	"YEARS": true, "MONTHS": true, "DAYS": true, "HOURS": true, "MINUTES": true, "SECONDS": true,
}

func (p *parser) parseExtract() (Expr, error) {
	p.advance() // EXTRACT
	p.advance() // (
	field, _, err := p.parseIdent("EXTRACT field")
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("FROM"); err != nil {
		return nil, err
	}
	from, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if _, err := p.expectKind(tokRParen, "')'"); err != nil {
		return nil, err
	}
	return &ExtractExpr{Field: strings.ToLower(field), From: from}, nil
}

func (p *parser) parseSubstring() (Expr, error) {
	p.advance() // SUBSTRING
	p.advance() // (
	target, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	// Standard SQL syntax: SUBSTRING(x FROM a [FOR b])
	if p.matchKeyword("FROM") {
		from, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		var forExpr Expr
		if p.matchKeyword("FOR") {
			forExpr, err = p.parseExpr()
			if err != nil {
				return nil, err
			}
		}
		if _, err := p.expectKind(tokRParen, "')'"); err != nil {
			return nil, err
		}
		return &SubstringExpr{Expr: target, From: from, For: forExpr}, nil
	}
	// Function-style: SUBSTRING(x, a [, b])
	args := []Expr{target}
	for p.cur().kind == tokComma {
		p.advance()
		a, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		args = append(args, a)
	}
	if _, err := p.expectKind(tokRParen, "')'"); err != nil {
		return nil, err
	}
	return &FuncCallExpr{Name: "substring", Args: args}, nil
}

func (p *parser) parseTrim() (Expr, error) {
	p.advance() // TRIM
	p.advance() // (
	mode := ""
	if p.cur().isKeyword("BOTH") || p.cur().isKeyword("LEADING") || p.cur().isKeyword("TRAILING") {
		mode = p.advance().upper
	}
	if mode != "" {
		var what Expr
		if !p.cur().isKeyword("FROM") {
			var err error
			what, err = p.parseExpr()
			if err != nil {
				return nil, err
			}
		}
		if err := p.expectKeyword("FROM"); err != nil {
			return nil, err
		}
		from, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if _, err := p.expectKind(tokRParen, "')'"); err != nil {
			return nil, err
		}
		return &TrimExpr{Mode: mode, What: what, From: from}, nil
	}

	first, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if p.matchKeyword("FROM") {
		from, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		if _, err := p.expectKind(tokRParen, "')'"); err != nil {
			return nil, err
		}
		return &TrimExpr{What: first, From: from}, nil
	}
	// Function-style TRIM(x) or TRIM(x, chars)
	args := []Expr{first}
	if p.cur().kind == tokComma {
		p.advance()
		chars, err := p.parseExpr()
		if err != nil {
			return nil, err
		}
		args = append(args, chars)
	}
	if _, err := p.expectKind(tokRParen, "')'"); err != nil {
		return nil, err
	}
	return &FuncCallExpr{Name: "btrim", Args: args}, nil
}

func (p *parser) parsePosition() (Expr, error) {
	p.advance() // POSITION
	p.advance() // (
	sub, err := p.parseConcat()
	if err != nil {
		return nil, err
	}
	if err := p.expectKeyword("IN"); err != nil {
		return nil, err
	}
	inExpr, err := p.parseExpr()
	if err != nil {
		return nil, err
	}
	if _, err := p.expectKind(tokRParen, "')'"); err != nil {
		return nil, err
	}
	return &PositionExpr{Sub: sub, In: inExpr}, nil
}

func (p *parser) parseArrayLit() (Expr, error) {
	p.advance() // ARRAY
	p.advance() // [
	var elems []Expr
	if p.cur().kind != tokRBrack {
		for {
			e, err := p.parseExpr()
			if err != nil {
				return nil, err
			}
			elems = append(elems, e)
			if p.cur().kind == tokComma {
				p.advance()
				continue
			}
			break
		}
	}
	if _, err := p.expectKind(tokRBrack, "']'"); err != nil {
		return nil, err
	}
	if len(elems) == 0 {
		return nil, fmt.Errorf("%w: empty ARRAY[] requires an explicit cast like '{}'::text[]", ErrInvalid)
	}
	return &ArrayLit{Elements: elems}, nil
}

func (p *parser) parseIdent(label string) (string, bool, error) {
	t := p.cur()
	switch t.kind {
	case tokIdent:
		p.advance()
		return t.val, false, nil
	case tokQuotedIdent:
		p.advance()
		return t.val, true, nil
	default:
		return "", false, fmt.Errorf("%w: expected %s near %q", ErrInvalid, label, t.val)
	}
}
