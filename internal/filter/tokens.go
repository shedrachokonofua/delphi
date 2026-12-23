package filter

import (
	"crypto/sha256"
	"encoding/base32"
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/shedrachokonofua/delphi/internal/db"
)

// Filter tokens put a record's exact-match metadata inside the passage BM25 index and beside each vector, so a
// filtered search intersects posting lists instead of ranking the whole collection and discarding other
// tenants' rows.
//
// A token is a short hash of one (field, value) pair or one tag. Every field is tokenized, declared or not:
// tokens then never depend on the field schema, and a schema change needs no rebuild.
//
// Tokens only narrow the scan. The exact SQL predicate still runs on every row the index returns, so a hash
// collision costs one rejected row, and authorization never rests on a token.

// MaxPushdownTokens bounds the filter's share of the 64 exact operands pg_textsearch evaluates inside the
// index. The rest belong to the query's own terms.
const MaxPushdownTokens = 32

var tokenEncoding = base32.NewEncoding("abcdefghijklmnopqrstuvwxyz234567").WithPadding(base32.NoPadding)

// hashToken hashes parts into one lexeme. The "x0" prefix makes every text search parser classify it as a
// number-bearing word, which no dictionary stems or drops.
func hashToken(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return "x0" + tokenEncoding.EncodeToString(sum[:])[:10]
}

// TokenIDs converts the tokens stored beside a passage into the integers stored beside its vector. An integer is a
// token's first 32 bits: rows stay small, and a collision still only costs one rejected row.
func TokenIDs(tokens string) []int32 {
	ids := []int32{}
	for t := range strings.FieldsSeq(tokens) {
		ids = append(ids, tokenID(t))
	}
	return ids
}

func tokenID(token string) int32 {
	raw, err := tokenEncoding.DecodeString(token[2:10])
	if err != nil {
		panic("filter: malformed token " + strconv.Quote(token)) // only hashToken makes tokens
	}
	return int32(binary.BigEndian.Uint32(raw))
}

func fieldToken(field, value string) string { return hashToken("f", field, value) }
func tagToken(tag string) string            { return hashToken("t", tag) }

// RecordTokens returns the space-separated tokens stored beside each of a record's passages.
func RecordTokens(fields map[string]string, tags []string) string {
	set := make(map[string]struct{}, len(fields)+len(tags))
	for name, raw := range fields {
		set[fieldToken(name, raw)] = struct{}{}
		// A bool or int64 filter compares the parsed value, so "TRUE" and "007" must also be found as
		// "true" and "7".
		if b, ok := parseSQLBool(raw); ok {
			set[fieldToken(name, strconv.FormatBool(b))] = struct{}{}
		}
		if n, ok := parseSQLInt(raw); ok {
			set[fieldToken(name, strconv.FormatInt(n, 10))] = struct{}{}
		}
	}
	for _, t := range tags {
		set[tagToken(t)] = struct{}{}
	}
	out := make([]string, 0, len(set))
	for t := range set {
		out = append(out, t)
	}
	slices.Sort(out)
	return strings.Join(out, " ")
}

// parseSQLBool accepts exactly what PostgreSQL's text-to-boolean cast accepts, unique prefixes included.
func parseSQLBool(raw string) (value, ok bool) {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch {
	case v == "":
		return false, false
	case strings.HasPrefix("true", v), strings.HasPrefix("yes", v), v == "on", v == "1":
		return true, true
	case strings.HasPrefix("false", v), strings.HasPrefix("no", v), v == "off", v == "of", v == "0":
		return false, true
	}
	return false, false
}

func parseSQLInt(raw string) (int64, bool) {
	v := strings.TrimSpace(raw)
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		return n, true
	}
	n, err := strconv.ParseInt(v, 0, 64) // 0x1F and 1_000 are valid bigint input since PostgreSQL 16
	return n, err == nil
}

// Pushdown is a condition over filter tokens that every row matching the filter satisfies.
type Pushdown struct {
	TSQuery string // empty when no part of the filter can be evaluated in the index
	Tokens  int
	Exact   bool // apart from hash collisions, only rows matching the filter satisfy it

	op    string // " & " or " | " between parts, empty for a single token
	parts []Pushdown
}

// SQL returns the same condition over a column of TokenIDs, with its arguments numbered from startArg.
func (p Pushdown) SQL(column string, startArg int) (string, []any) {
	if p.TSQuery == "" {
		return "TRUE", nil
	}
	if p.op == "" {
		return fmt.Sprintf("%s @> $%d::int4[]", column, startArg), []any{[]int32{tokenID(p.TSQuery)}}
	}
	operator, join := "@>", " AND "
	if p.op == " | " {
		operator, join = "&&", " OR "
	}
	var ids []int32
	var conds []string
	var args []any
	for _, part := range p.parts {
		if part.op == "" {
			ids = append(ids, tokenID(part.TSQuery))
			continue
		}
		sql, a := part.SQL(column, startArg+len(args))
		conds, args = append(conds, sql), append(args, a...)
	}
	if len(ids) > 0 {
		conds = append(conds, fmt.Sprintf("%s %s $%d::int4[]", column, operator, startArg+len(args)))
		args = append(args, ids)
	}
	return "(" + strings.Join(conds, join) + ")", args
}

// PushdownFor derives the index-side condition implied by the conjunction of the given filters and facet
// refinements. Parts it cannot express (ranges, negations, prefix and fuzzy matches) are left to the SQL
// predicate, which must still be applied in full.
func PushdownFor(col *db.Collection, refinements map[string][]string, filters ...*Node) Pushdown {
	conj := make([]Node, 0, len(filters)+len(refinements))
	for _, f := range filters {
		if f != nil {
			conj = append(conj, *f)
		}
	}
	for field, vals := range refinements {
		if len(vals) == 0 {
			continue
		}
		n := Node{Field: field, Op: "in", Strings: vals}
		if col.FieldSchema[field].Type == "keyword[]" {
			n.Op = "contains_any"
		}
		conj = append(conj, n)
	}
	return impliedAll(col, conj, MaxPushdownTokens)
}

func implied(col *db.Collection, n *Node, budget int) Pushdown {
	switch {
	case len(n.And) > 0:
		return impliedAll(col, n.And, budget)
	case len(n.Or) > 0:
		return impliedAny(col, n.Or, budget)
	case n.Not != nil:
		return Pushdown{}
	}
	return impliedLeaf(col, n, budget)
}

// impliedAll keeps whichever conjuncts fit: dropping one only widens the condition.
func impliedAll(col *db.Collection, nodes []Node, budget int) Pushdown {
	var parts []Pushdown
	used, exact := 0, true
	for i := range nodes {
		p := implied(col, &nodes[i], budget-used)
		exact = exact && p.Exact
		if p.TSQuery != "" {
			parts = append(parts, p)
			used += p.Tokens
		}
	}
	return combine(parts, " & ", exact)
}

// impliedAny needs every alternative: a missing one would drop rows that match only it.
func impliedAny(col *db.Collection, nodes []Node, budget int) Pushdown {
	parts := make([]Pushdown, 0, len(nodes))
	used, exact := 0, true
	for i := range nodes {
		p := implied(col, &nodes[i], budget-used)
		if p.TSQuery == "" {
			return Pushdown{}
		}
		exact = exact && p.Exact
		parts = append(parts, p)
		used += p.Tokens
	}
	return combine(parts, " | ", exact)
}

func impliedLeaf(col *db.Collection, n *Node, budget int) Pushdown {
	def, declared := col.FieldSchema[n.Field]
	if n.Field == "tags" || (declared && def.Slot == "tags") {
		vals := n.Strings
		if len(vals) == 0 && n.StringValue != nil {
			vals = []string{*n.StringValue}
		}
		switch n.Op {
		case "contains_any":
			return tokenSet(vals, " | ", budget, tagToken)
		case "contains_all":
			return tokenSet(vals, " & ", budget, tagToken)
		}
		return Pushdown{}
	}
	if !declared || (n.Op != "eq" && n.Op != "in") {
		return Pushdown{}
	}
	var vals []string
	switch def.Type {
	case "bool":
		if n.Op == "eq" && n.BoolValue != nil {
			vals = []string{strconv.FormatBool(*n.BoolValue)}
		}
	case "int64":
		if n.Op == "eq" && n.IntValue != nil {
			vals = []string{strconv.FormatInt(*n.IntValue, 10)}
		} else if n.Op == "in" {
			for _, v := range n.Ints {
				vals = append(vals, strconv.FormatInt(v, 10))
			}
		}
	case "keyword", "trgm_text":
		if n.Op == "eq" && n.StringValue != nil {
			vals = []string{*n.StringValue}
		} else if n.Op == "in" {
			vals = n.Strings
		}
	}
	return tokenSet(vals, " | ", budget, func(v string) string { return fieldToken(n.Field, v) })
}

func tokenSet(vals []string, op string, budget int, tok func(string) string) Pushdown {
	if len(vals) == 0 || len(vals) > budget {
		return Pushdown{}
	}
	parts := make([]Pushdown, len(vals))
	for i, v := range vals {
		parts[i] = Pushdown{TSQuery: tok(v), Tokens: 1, Exact: true}
	}
	return combine(parts, op, true)
}

// combine joins conditions with op. Without any part it returns the empty condition, which is exact only when there
// was no filter to begin with.
func combine(parts []Pushdown, op string, exact bool) Pushdown {
	switch len(parts) {
	case 0:
		return Pushdown{Exact: exact}
	case 1:
		p := parts[0]
		p.Exact = exact
		return p
	}
	sql := make([]string, len(parts))
	tokens := 0
	for i, p := range parts {
		sql[i] = p.TSQuery
		tokens += p.Tokens
	}
	return Pushdown{TSQuery: "(" + strings.Join(sql, op) + ")", Tokens: tokens, Exact: exact, op: op, parts: parts}
}
