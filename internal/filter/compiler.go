package filter

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/shedrachokonofua/delphi/internal/db"
)

const (
	MaxDepth  = 5
	MaxLeaves = 32
	MaxInList = 256
)

var ErrInvalidFilter = errors.New("invalid filter")

// Node is the canonical validated filter AST compiled from either `filter` string or `where` object.
type Node struct {
	And         []Node
	Or          []Node
	Not         *Node
	Field       string
	Op          string
	StringValue *string
	BoolValue   *bool
	IntValue    *int64
	TimeValue   *time.Time
	Threshold   *float64
	Strings     []string
	Ints        []int64
}

// CompiledSQL holds a parameterized SQL predicate safe for PostgreSQL execution.
type CompiledSQL struct {
	SQL              string
	Args             []any
	NeedsRecordsJoin bool
}

// Co-located filter columns available directly on passage_bits without joining records.
var bitsSlots = map[string]bool{
	"group_key":   true,
	"occurred_at": true,
	"slot_k1":     true,
	"slot_k2":     true,
	"slot_b1":     true,
	"tags":        true,
}

// Intersect returns the logical AND of two optional filter ASTs.
func Intersect(a, b *Node) *Node {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return &Node{And: []Node{*a, *b}}
}

type nodeJSON struct {
	And         []nodeJSON `json:"and,omitempty"`
	Or          []nodeJSON `json:"or,omitempty"`
	Not         *nodeJSON  `json:"not,omitempty"`
	Field       string     `json:"field,omitempty"`
	Op          string     `json:"op,omitempty"`
	StringValue *string    `json:"string_value,omitempty"`
	BoolValue   *bool      `json:"bool_value,omitempty"`
	IntValue    any        `json:"int_value,omitempty"`
	TimeValue   *time.Time `json:"time_value,omitempty"`
	Threshold   *float64   `json:"threshold,omitempty"`
	Strings     []string   `json:"strings,omitempty"`
	Ints        []any      `json:"ints,omitempty"`
}

func parseFlexibleInt64(v any) (int64, error) {
	switch x := v.(type) {
	case string:
		return strconv.ParseInt(strings.TrimSpace(x), 10, 64)
	case float64:
		if x != float64(int64(x)) {
			return 0, fmt.Errorf("%w: non-integer int_value %v", ErrInvalidFilter, x)
		}
		return int64(x), nil
	case json.Number:
		return x.Int64()
	case int64:
		return x, nil
	default:
		return 0, fmt.Errorf("%w: unsupported int_value type %T", ErrInvalidFilter, v)
	}
}

func (nj *nodeJSON) toNode() (*Node, error) {
	if nj == nil {
		return nil, nil
	}
	n := &Node{
		Field:       nj.Field,
		Op:          nj.Op,
		StringValue: nj.StringValue,
		BoolValue:   nj.BoolValue,
		TimeValue:   nj.TimeValue,
		Threshold:   nj.Threshold,
	}
	if len(nj.Strings) > 0 {
		n.Strings = append([]string(nil), nj.Strings...)
	}
	if nj.IntValue != nil {
		v, err := parseFlexibleInt64(nj.IntValue)
		if err != nil {
			return nil, err
		}
		n.IntValue = &v
	}
	if len(nj.Ints) > 0 {
		n.Ints = make([]int64, 0, len(nj.Ints))
		for _, iv := range nj.Ints {
			v, err := parseFlexibleInt64(iv)
			if err != nil {
				return nil, err
			}
			n.Ints = append(n.Ints, v)
		}
	}
	if len(nj.And) > 0 {
		n.And = make([]Node, 0, len(nj.And))
		for i := range nj.And {
			ch, err := nj.And[i].toNode()
			if err != nil {
				return nil, err
			}
			n.And = append(n.And, *ch)
		}
	}
	if len(nj.Or) > 0 {
		n.Or = make([]Node, 0, len(nj.Or))
		for i := range nj.Or {
			ch, err := nj.Or[i].toNode()
			if err != nil {
				return nil, err
			}
			n.Or = append(n.Or, *ch)
		}
	}
	if nj.Not != nil {
		ch, err := nj.Not.toNode()
		if err != nil {
			return nil, err
		}
		n.Not = ch
	}
	return n, nil
}

type canonicalNodeJSON struct {
	And         []canonicalNodeJSON `json:"and,omitempty"`
	Or          []canonicalNodeJSON `json:"or,omitempty"`
	Not         *canonicalNodeJSON  `json:"not,omitempty"`
	Field       string              `json:"field,omitempty"`
	Op          string              `json:"op,omitempty"`
	StringValue *string             `json:"string_value,omitempty"`
	BoolValue   *bool               `json:"bool_value,omitempty"`
	IntValue    *string             `json:"int_value,omitempty"`
	TimeValue   *string             `json:"time_value,omitempty"`
	Threshold   *float64            `json:"threshold,omitempty"`
	Strings     []string            `json:"strings,omitempty"`
	Ints        []string            `json:"ints,omitempty"`
}

func toCanonicalJSON(n *Node) *canonicalNodeJSON {
	if n == nil {
		return nil
	}
	c := &canonicalNodeJSON{
		Field:       n.Field,
		Op:          n.Op,
		StringValue: n.StringValue,
		BoolValue:   n.BoolValue,
		Threshold:   n.Threshold,
	}
	if n.IntValue != nil {
		s := strconv.FormatInt(*n.IntValue, 10)
		c.IntValue = &s
	}
	if n.TimeValue != nil {
		s := n.TimeValue.UTC().Format(time.RFC3339Nano)
		c.TimeValue = &s
	}
	if len(n.Strings) > 0 {
		c.Strings = append([]string(nil), n.Strings...)
	}
	if len(n.Ints) > 0 {
		c.Ints = make([]string, len(n.Ints))
		for i, v := range n.Ints {
			c.Ints[i] = strconv.FormatInt(v, 10)
		}
	}
	if len(n.And) > 0 {
		c.And = make([]canonicalNodeJSON, len(n.And))
		for i := range n.And {
			c.And[i] = *toCanonicalJSON(&n.And[i])
		}
	}
	if len(n.Or) > 0 {
		c.Or = make([]canonicalNodeJSON, len(n.Or))
		for i := range n.Or {
			c.Or[i] = *toCanonicalJSON(&n.Or[i])
		}
	}
	if n.Not != nil {
		c.Not = toCanonicalJSON(n.Not)
	}
	return c
}

// UnmarshalNodeJSON decodes a canonical JSON filter AST (matching api.FilterNode).
func UnmarshalNodeJSON(raw []byte) (*Node, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil, nil
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	var nj nodeJSON
	if err := dec.Decode(&nj); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidFilter, err)
	}
	return nj.toNode()
}

// MarshalNodeJSON encodes a filter.Node into deterministic canonical JSON matching api.FilterNode.
func MarshalNodeJSON(n *Node) ([]byte, error) {
	if n == nil {
		return nil, nil
	}
	return json.Marshal(toCanonicalJSON(n))
}

// ValidateStructure checks AST shape, operator allowlist, depth, leaf count, and list caps
// without requiring a specific collection FieldSchema.
func ValidateStructure(root *Node) error {
	if root == nil {
		return nil
	}
	c := &compiler{}
	if err := c.validate(root, 1); err != nil {
		return err
	}
	return validateOps(root)
}

var validOps = map[string]bool{
	"eq": true, "neq": true, "in": true, "not_in": true,
	"gt": true, "gte": true, "lt": true, "lte": true,
	"contains_any": true, "contains_all": true,
	"prefix": true, "fuzzy": true, "exists": true,
}

func validateOps(n *Node) error {
	for i := range n.And {
		if err := validateOps(&n.And[i]); err != nil {
			return err
		}
	}
	for i := range n.Or {
		if err := validateOps(&n.Or[i]); err != nil {
			return err
		}
	}
	if n.Not != nil {
		return validateOps(n.Not)
	}
	if n.Field != "" && !validOps[n.Op] {
		return fmt.Errorf("%w: unsupported operator %q", ErrInvalidFilter, n.Op)
	}
	return nil
}

// CompilePredicateOnly compiles a single filter AST without applying valid_time_default or refinements.
// Ideal for authz scope_filter enforcement in record lookup, context assembly, graph PPR, and SQL base CTEs.
func CompilePredicateOnly(
	col *db.Collection,
	root *Node,
	alias string,
	recAlias string,
	startArg int,
) (CompiledSQL, error) {
	if root == nil {
		return CompiledSQL{SQL: "TRUE"}, nil
	}
	c := &compiler{
		col:      col,
		alias:    alias,
		recAlias: recAlias,
		nextArg:  startArg,
	}
	if err := c.validate(root, 1); err != nil {
		return CompiledSQL{}, err
	}
	sql, err := c.emit(root)
	if err != nil {
		return CompiledSQL{}, err
	}
	if sql == "" {
		return CompiledSQL{SQL: "TRUE", Args: c.args, NeedsRecordsJoin: c.needsRecJoin}, nil
	}
	return CompiledSQL{
		SQL:              "(" + sql + ")",
		Args:             c.args,
		NeedsRecordsJoin: c.needsRecJoin,
	}, nil
}

// Compile compiles an optional filter AST + refinements + valid-time as_of into parameterized SQL.
// `alias` is the table alias ('r' for records, 'b' for passage_bits); `recAlias` is 'r' when a join is needed.
func Compile(
	col *db.Collection,
	root *Node,
	refinements map[string][]string,
	skipRefinementField string,
	asOf *time.Time,
	alias string,
	recAlias string,
	startArg int,
) (CompiledSQL, error) {
	return CompileScoped(col, nil, root, refinements, skipRefinementField, asOf, alias, recAlias, startArg)
}

// CompileScoped unconditionally intersects an optional mandatory authz scope filter with
// the caller's optional filter AST, refinements, and valid-time as_of predicate.
// Both mandatory and user filters are validated independently so user filters can never
// widen, bypass, or overflow the mandatory scope predicate.
func CompileScoped(
	col *db.Collection,
	mandatory *Node,
	root *Node,
	refinements map[string][]string,
	skipRefinementField string,
	asOf *time.Time,
	alias string,
	recAlias string,
	startArg int,
) (CompiledSQL, error) {
	c := &compiler{
		col:      col,
		alias:    alias,
		recAlias: recAlias,
		nextArg:  startArg,
	}

	var parts []string
	if mandatory != nil {
		if err := c.validate(mandatory, 1); err != nil {
			return CompiledSQL{}, err
		}
		sql, err := c.emit(mandatory)
		if err != nil {
			return CompiledSQL{}, err
		}
		if sql != "" {
			parts = append(parts, "("+sql+")")
		}
	}
	if root != nil {
		c.leaves = 0
		if err := c.validate(root, 1); err != nil {
			return CompiledSQL{}, err
		}
		sql, err := c.emit(root)
		if err != nil {
			return CompiledSQL{}, err
		}
		if sql != "" {
			parts = append(parts, "("+sql+")")
		}
	}

	// Dedicated facet refinements (disjunctive faceting strips only skipRefinementField)
	for field, vals := range refinements {
		if field == skipRefinementField || len(vals) == 0 {
			continue
		}
		if len(vals) > MaxInList {
			return CompiledSQL{}, fmt.Errorf("%w: refinement %q exceeds max %d values", ErrInvalidFilter, field, MaxInList)
		}
		def, ok := col.FieldSchema[field]
		if !ok {
			return CompiledSQL{}, fmt.Errorf("%w: unknown refinement field %q", ErrInvalidFilter, field)
		}
		node := &Node{Field: field}
		if def.Type == "keyword[]" {
			node.Op = "contains_any"
			node.Strings = vals
		} else {
			node.Op = "in"
			node.Strings = vals
		}
		sql, err := c.emit(node)
		if err != nil {
			return CompiledSQL{}, err
		}
		parts = append(parts, "("+sql+")")
	}

	// Valid-time filtering (as_of)
	effectiveAsOf := asOf
	if effectiveAsOf == nil && col.ValidTimeDefault == "current" {
		now := time.Now().UTC()
		effectiveAsOf = &now
	}
	if effectiveAsOf != nil {
		p := c.addArg(effectiveAsOf.UTC())
		parts = append(parts, fmt.Sprintf("((%s.valid_from IS NULL OR %s.valid_from <= %s) AND (%s.valid_until IS NULL OR %s.valid_until > %s))",
			alias, alias, p, alias, alias, p))
	}

	if len(parts) == 0 {
		return CompiledSQL{SQL: "TRUE", Args: c.args, NeedsRecordsJoin: c.needsRecJoin}, nil
	}
	return CompiledSQL{
		SQL:              strings.Join(parts, " AND "),
		Args:             c.args,
		NeedsRecordsJoin: c.needsRecJoin,
	}, nil
}

type compiler struct {
	col          *db.Collection
	alias        string
	recAlias     string
	nextArg      int
	args         []any
	leaves       int
	needsRecJoin bool
}

func (c *compiler) addArg(v any) string {
	c.args = append(c.args, v)
	p := fmt.Sprintf("$%d", c.nextArg)
	c.nextArg++
	return p
}

func (c *compiler) validate(n *Node, depth int) error {
	if depth > MaxDepth {
		return fmt.Errorf("%w: max filter depth %d exceeded", ErrInvalidFilter, MaxDepth)
	}
	kinds := 0
	if len(n.And) > 0 {
		kinds++
	}
	if len(n.Or) > 0 {
		kinds++
	}
	if n.Not != nil {
		kinds++
	}
	if n.Field != "" || n.Op != "" {
		kinds++
	}
	if kinds != 1 {
		return fmt.Errorf("%w: filter node must set exactly one of and, or, not, or leaf (field+op)", ErrInvalidFilter)
	}
	if len(n.And) > 0 {
		for i := range n.And {
			if err := c.validate(&n.And[i], depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	if len(n.Or) > 0 {
		for i := range n.Or {
			if err := c.validate(&n.Or[i], depth+1); err != nil {
				return err
			}
		}
		return nil
	}
	if n.Not != nil {
		return c.validate(n.Not, depth+1)
	}
	c.leaves++
	if c.leaves > MaxLeaves {
		return fmt.Errorf("%w: max %d filter leaves exceeded", ErrInvalidFilter, MaxLeaves)
	}
	if n.Field == "" || n.Op == "" {
		return fmt.Errorf("%w: leaf requires both field and op", ErrInvalidFilter)
	}
	if len(n.Strings) > MaxInList || len(n.Ints) > MaxInList {
		return fmt.Errorf("%w: list operand exceeds max %d items", ErrInvalidFilter, MaxInList)
	}
	return nil
}

func (c *compiler) columnExpr(field string) (string, db.FieldDef, error) {
	// Built-in tags field is always available on both records and passage_bits.
	if field == "tags" {
		return c.alias + ".tags", db.FieldDef{Type: "keyword[]", Slot: "tags", Filterable: true, Facetable: true}, nil
	}
	// Built-in media_modalities array on records (Pillar 1)
	if field == "media_modalities" {
		if c.alias != "r" {
			c.needsRecJoin = true
		}
		return c.recAlias + ".media_modalities", db.FieldDef{Type: "keyword[]", Filterable: true, Facetable: true}, nil
	}
	// Pillar 3: Filterable derived.* predicates (auto-tagger labels, probs, or flat derived keys)
	if strings.HasPrefix(field, "derived.") {
		rest := strings.TrimPrefix(field, "derived.")
		parts := strings.Split(rest, ".")
		if len(parts) < 1 || len(parts) > 2 || parts[0] == "" || (len(parts) == 2 && parts[1] == "") {
			return "", db.FieldDef{}, fmt.Errorf("%w: invalid derived field path %q", ErrInvalidFilter, field)
		}
		if c.alias != "r" {
			c.needsRecJoin = true
		}
		kArg := c.addArg(parts[0])
		if len(parts) == 1 {
			// Supports both {"label": "urgent", "prob": 0.9} objects and plain scalar derived values.
			expr := fmt.Sprintf("COALESCE((%s.derived -> %s ->> 'label'), (%s.derived ->> %s))", c.recAlias, kArg, c.recAlias, kArg)
			return expr, db.FieldDef{Type: "keyword", Filterable: true}, nil
		}
		subArg := c.addArg(parts[1])
		raw := fmt.Sprintf("(%s.derived -> %s ->> %s)", c.recAlias, kArg, subArg)
		switch strings.ToLower(parts[1]) {
		case "prob", "score", "confidence":
			return fmt.Sprintf("NULLIF(%s, '')::double precision", raw), db.FieldDef{Type: "float64", Filterable: true}, nil
		default:
			return raw, db.FieldDef{Type: "keyword", Filterable: true}, nil
		}
	}
	def, ok := c.col.FieldSchema[field]
	if !ok {
		return "", db.FieldDef{}, fmt.Errorf("%w: undeclared filter field %q", ErrInvalidFilter, field)
	}
	if def.Slot != "" {
		if c.alias == "r" || bitsSlots[def.Slot] {
			return c.alias + "." + def.Slot, def, nil
		}
		c.needsRecJoin = true
		return c.recAlias + "." + def.Slot, def, nil
	}
	// Fallback to typed JSONB expression on records
	if c.alias != "r" {
		c.needsRecJoin = true
	}
	keyArg := c.addArg(field)
	raw := fmt.Sprintf("(%s.fields ->> %s)", c.recAlias, keyArg)
	switch def.Type {
	case "bool":
		return fmt.Sprintf("(%s)::boolean", raw), def, nil
	case "int64":
		return fmt.Sprintf("(%s)::bigint", raw), def, nil
	case "timestamptz":
		return fmt.Sprintf("(%s)::timestamptz", raw), def, nil
	default:
		return raw, def, nil
	}
}

func (c *compiler) emit(n *Node) (string, error) {
	if len(n.And) > 0 {
		sub := make([]string, 0, len(n.And))
		for i := range n.And {
			s, err := c.emit(&n.And[i])
			if err != nil {
				return "", err
			}
			sub = append(sub, "("+s+")")
		}
		return strings.Join(sub, " AND "), nil
	}
	if len(n.Or) > 0 {
		sub := make([]string, 0, len(n.Or))
		for i := range n.Or {
			s, err := c.emit(&n.Or[i])
			if err != nil {
				return "", err
			}
			sub = append(sub, "("+s+")")
		}
		return strings.Join(sub, " OR "), nil
	}
	if n.Not != nil {
		s, err := c.emit(n.Not)
		if err != nil {
			return "", err
		}
		return "NOT (" + s + ")", nil
	}

	colExpr, def, err := c.columnExpr(n.Field)
	if err != nil {
		return "", err
	}

	switch n.Op {
	case "exists":
		if n.BoolValue != nil && !*n.BoolValue {
			return colExpr + " IS NULL", nil
		}
		return colExpr + " IS NOT NULL", nil

	case "eq", "neq", "gt", "gte", "lt", "lte":
		opSQL := map[string]string{"eq": "=", "neq": "!=", "gt": ">", "gte": ">=", "lt": "<", "lte": "<="}[n.Op]
		val, err := c.scalarOperand(n, def.Type)
		if err != nil {
			return "", err
		}
		p := c.addArg(val)
		return fmt.Sprintf("%s %s %s", colExpr, opSQL, p), nil

	case "in", "not_in":
		if def.Type == "int64" {
			if len(n.Ints) == 0 {
				return "", fmt.Errorf("%w: %s on %q requires ints", ErrInvalidFilter, n.Op, n.Field)
			}
			p := c.addArg(n.Ints)
			if n.Op == "in" {
				return fmt.Sprintf("%s = ANY(%s::bigint[])", colExpr, p), nil
			}
			return fmt.Sprintf("%s != ALL(%s::bigint[])", colExpr, p), nil
		}
		if len(n.Strings) == 0 {
			return "", fmt.Errorf("%w: %s on %q requires strings", ErrInvalidFilter, n.Op, n.Field)
		}
		p := c.addArg(n.Strings)
		if n.Op == "in" {
			return fmt.Sprintf("%s = ANY(%s::text[])", colExpr, p), nil
		}
		return fmt.Sprintf("%s != ALL(%s::text[])", colExpr, p), nil

	case "contains_any", "contains_all":
		if def.Type != "keyword[]" {
			return "", fmt.Errorf("%w: %s only supported on keyword[] fields", ErrInvalidFilter, n.Op)
		}
		vals := n.Strings
		if len(vals) == 0 && n.StringValue != nil {
			vals = []string{*n.StringValue}
		}
		if len(vals) == 0 {
			return "", fmt.Errorf("%w: %s requires values", ErrInvalidFilter, n.Op)
		}
		p := c.addArg(vals)
		if n.Op == "contains_any" {
			return fmt.Sprintf("%s && %s::text[]", colExpr, p), nil
		}
		return fmt.Sprintf("%s @> %s::text[]", colExpr, p), nil

	case "prefix":
		if n.StringValue == nil {
			return "", fmt.Errorf("%w: prefix requires string_value", ErrInvalidFilter)
		}
		escaped := escapeLike(*n.StringValue) + "%"
		p := c.addArg(escaped)
		return fmt.Sprintf("%s LIKE %s ESCAPE '\\'", colExpr, p), nil

	case "fuzzy":
		if !def.IsFuzzyEnabled() {
			return "", fmt.Errorf("%w: fuzzy only supported on fuzzy-enabled or trgm_text fields (got %q)", ErrInvalidFilter, n.Field)
		}
		if n.StringValue == nil || strings.TrimSpace(*n.StringValue) == "" {
			return "", fmt.Errorf("%w: fuzzy requires non-empty string_value", ErrInvalidFilter)
		}
		thresh := 0.35
		if def.Fuzzy != nil && def.Fuzzy.DefaultThreshold > 0 {
			thresh = def.Fuzzy.DefaultThreshold
		}
		if n.Threshold != nil && *n.Threshold > 0 && *n.Threshold <= 1.0 {
			thresh = *n.Threshold
		}
		qLower := strings.ToLower(strings.TrimSpace(*n.StringValue))
		if def.Type == "trgm_text[]" || (def.Fuzzy != nil && def.Fuzzy.Enabled) {
			if c.alias != "r" {
				c.needsRecJoin = true
			}
			pField := c.addArg(n.Field)
			pQ := c.addArg(qLower)
			pLike := c.addArg("%" + escapeLike(qLower) + "%")
			pThresh := c.addArg(thresh)
			return fmt.Sprintf(
				`EXISTS (SELECT 1 FROM %s ft WHERE ft.record_id = %s.id AND ft.field_name = %s AND (ft.norm_value = %s OR ft.norm_value LIKE %s ESCAPE '\' OR similarity(ft.norm_value, %s) >= %s OR word_similarity(%s, ft.norm_value) >= %s))`,
				c.col.FieldTermsTable(), c.recAlias, pField, pQ, pLike, pQ, pThresh, pQ, pThresh,
			), nil
		}
		p := c.addArg(*n.StringValue)
		pThresh := c.addArg(thresh)
		return fmt.Sprintf("(similarity(%s, %s) >= %s OR word_similarity(%s, %s) >= %s)", colExpr, p, pThresh, p, colExpr, pThresh), nil

	default:
		return "", fmt.Errorf("%w: unsupported operator %q", ErrInvalidFilter, n.Op)
	}
}

func (c *compiler) scalarOperand(n *Node, typ string) (any, error) {
	switch typ {
	case "bool":
		if n.BoolValue == nil {
			return nil, fmt.Errorf("%w: field %q requires bool_value", ErrInvalidFilter, n.Field)
		}
		return *n.BoolValue, nil
	case "int64":
		if n.IntValue == nil {
			return nil, fmt.Errorf("%w: field %q requires int_value", ErrInvalidFilter, n.Field)
		}
		return *n.IntValue, nil
	case "float64":
		if n.StringValue != nil {
			f, err := strconv.ParseFloat(strings.TrimSpace(*n.StringValue), 64)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid float %q for %q", ErrInvalidFilter, *n.StringValue, n.Field)
			}
			return f, nil
		}
		if n.IntValue != nil {
			return float64(*n.IntValue), nil
		}
		return nil, fmt.Errorf("%w: field %q requires numeric value", ErrInvalidFilter, n.Field)
	case "timestamptz":
		if n.TimeValue != nil {
			return n.TimeValue.UTC(), nil
		}
		if n.StringValue != nil {
			t, err := parseFlexibleTime(*n.StringValue)
			if err != nil {
				return nil, fmt.Errorf("%w: invalid timestamp %q", ErrInvalidFilter, *n.StringValue)
			}
			return t.UTC(), nil
		}
		return nil, fmt.Errorf("%w: field %q requires time_value", ErrInvalidFilter, n.Field)
	default:
		if n.StringValue == nil {
			return nil, fmt.Errorf("%w: field %q requires string_value", ErrInvalidFilter, n.Field)
		}
		return *n.StringValue, nil
	}
}

func escapeLike(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	s = strings.ReplaceAll(s, `_`, `\_`)
	return s
}

func parseFlexibleTime(s string) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339, s); err == nil {
		return t, nil
	}
	return time.Parse("2006-01-02", s)
}

// --- Expression String Parser (Algolia / Meilisearch style -> exact same typed Node AST) ---

type token struct {
	kind string // IDENT, STRING, LPAREN, RPAREN, LBRACK, RBRACK, COMMA, OP
	val  string
}

func ParseExpression(expr string, schema map[string]db.FieldDef) (*Node, error) {
	toks, err := tokenize(expr)
	if err != nil {
		return nil, err
	}
	if len(toks) == 0 {
		return nil, nil
	}
	p := &exprParser{toks: toks, schema: schema}
	node, err := p.parseOr()
	if err != nil {
		return nil, err
	}
	if p.pos < len(p.toks) {
		return nil, fmt.Errorf("%w: unexpected token %q", ErrInvalidFilter, p.toks[p.pos].val)
	}
	return node, nil
}

func tokenize(s string) ([]token, error) {
	var out []token
	for i := 0; i < len(s); {
		ch := s[i]
		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' {
			i++
			continue
		}
		switch ch {
		case '(':
			out = append(out, token{"LPAREN", "("})
			i++
		case ')':
			out = append(out, token{"RPAREN", ")"})
			i++
		case '[':
			out = append(out, token{"LBRACK", "["})
			i++
		case ']':
			out = append(out, token{"RBRACK", "]"})
			i++
		case ',':
			out = append(out, token{"COMMA", ","})
			i++
		case '"', '\'':
			quote := ch
			i++
			var sb strings.Builder
			closed := false
			for i < len(s) {
				if s[i] == '\\' && i+1 < len(s) {
					sb.WriteByte(s[i+1])
					i += 2
					continue
				}
				if s[i] == quote {
					i++
					closed = true
					break
				}
				sb.WriteByte(s[i])
				i++
			}
			if !closed {
				return nil, fmt.Errorf("%w: unterminated string literal", ErrInvalidFilter)
			}
			out = append(out, token{"STRING", sb.String()})
		case '=', '!', '>', '<':
			if i+1 < len(s) && s[i+1] == '=' {
				out = append(out, token{"OP", s[i : i+2]})
				i += 2
			} else if ch == '=' || ch == '>' || ch == '<' {
				out = append(out, token{"OP", string(ch)})
				i++
			} else {
				return nil, fmt.Errorf("%w: unexpected '!'", ErrInvalidFilter)
			}
		default:
			start := i
			for i < len(s) && !strings.ContainsRune(" \t\n\r()[],=!<>\"'", rune(s[i])) {
				i++
			}
			out = append(out, token{"IDENT", s[start:i]})
		}
	}
	return out, nil
}

type exprParser struct {
	toks   []token
	pos    int
	schema map[string]db.FieldDef
}

func (p *exprParser) peek() (token, bool) {
	if p.pos >= len(p.toks) {
		return token{}, false
	}
	return p.toks[p.pos], true
}

func (p *exprParser) parseOr() (*Node, error) {
	left, err := p.parseAnd()
	if err != nil {
		return nil, err
	}
	nodes := []Node{*left}
	for {
		t, ok := p.peek()
		if !ok || t.kind != "IDENT" || !strings.EqualFold(t.val, "OR") {
			break
		}
		p.pos++
		right, err := p.parseAnd()
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, *right)
	}
	if len(nodes) == 1 {
		return &nodes[0], nil
	}
	return &Node{Or: nodes}, nil
}

func (p *exprParser) parseAnd() (*Node, error) {
	left, err := p.parseUnary()
	if err != nil {
		return nil, err
	}
	nodes := []Node{*left}
	for {
		t, ok := p.peek()
		if !ok || t.kind != "IDENT" || !strings.EqualFold(t.val, "AND") {
			break
		}
		p.pos++
		right, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, *right)
	}
	if len(nodes) == 1 {
		return &nodes[0], nil
	}
	return &Node{And: nodes}, nil
}

func (p *exprParser) parseUnary() (*Node, error) {
	t, ok := p.peek()
	if !ok {
		return nil, fmt.Errorf("%w: unexpected end of filter", ErrInvalidFilter)
	}
	if t.kind == "IDENT" && strings.EqualFold(t.val, "NOT") {
		p.pos++
		child, err := p.parseUnary()
		if err != nil {
			return nil, err
		}
		return &Node{Not: child}, nil
	}
	if t.kind == "LPAREN" {
		p.pos++
		inner, err := p.parseOr()
		if err != nil {
			return nil, err
		}
		r, ok := p.peek()
		if !ok || r.kind != "RPAREN" {
			return nil, fmt.Errorf("%w: expected ')'", ErrInvalidFilter)
		}
		p.pos++
		return inner, nil
	}
	return p.parseLeaf()
}

func (p *exprParser) parseLeaf() (*Node, error) {
	ft, ok := p.peek()
	if !ok || ft.kind != "IDENT" {
		return nil, fmt.Errorf("%w: expected field name", ErrInvalidFilter)
	}
	p.pos++
	field := ft.val

	ot, ok := p.peek()
	if !ok {
		return nil, fmt.Errorf("%w: expected operator after %q", ErrInvalidFilter, field)
	}
	p.pos++

	op := ""
	switch {
	case ot.kind == "OP":
		op = map[string]string{"=": "eq", "!=": "neq", ">": "gt", ">=": "gte", "<": "lt", "<=": "lte"}[ot.val]
	case ot.kind == "IDENT" && strings.EqualFold(ot.val, "IN"):
		op = "in"
	case ot.kind == "IDENT" && strings.EqualFold(ot.val, "NOT"):
		nt, ok := p.peek()
		if !ok || !strings.EqualFold(nt.val, "IN") {
			return nil, fmt.Errorf("%w: expected IN after NOT", ErrInvalidFilter)
		}
		p.pos++
		op = "not_in"
	case ot.kind == "IDENT" && strings.EqualFold(ot.val, "CONTAINS"):
		op = "contains_any"
	case ot.kind == "IDENT" && strings.EqualFold(ot.val, "PREFIX"):
		op = "prefix"
	case ot.kind == "IDENT" && strings.EqualFold(ot.val, "FUZZY"):
		op = "fuzzy"
	case ot.kind == "IDENT" && strings.EqualFold(ot.val, "EXISTS"):
		bTrue := true
		return &Node{Field: field, Op: "exists", BoolValue: &bTrue}, nil
	default:
		return nil, fmt.Errorf("%w: unknown operator %q", ErrInvalidFilter, ot.val)
	}

	def := p.schema[field]
	if field == "tags" || field == "media_modalities" {
		def = db.FieldDef{Type: "keyword[]"}
	}

	if op == "in" || op == "not_in" {
		lb, ok := p.peek()
		if !ok || lb.kind != "LBRACK" {
			return nil, fmt.Errorf("%w: expected '[' after %s", ErrInvalidFilter, op)
		}
		p.pos++
		var strs []string
		var ints []int64
		for {
			vt, ok := p.peek()
			if !ok {
				return nil, fmt.Errorf("%w: unterminated '[' list", ErrInvalidFilter)
			}
			if vt.kind == "RBRACK" {
				p.pos++
				break
			}
			if vt.kind == "COMMA" {
				p.pos++
				continue
			}
			p.pos++
			if def.Type == "int64" {
				n, err := strconv.ParseInt(vt.val, 10, 64)
				if err != nil {
					return nil, fmt.Errorf("%w: invalid int %q", ErrInvalidFilter, vt.val)
				}
				ints = append(ints, n)
			} else {
				strs = append(strs, vt.val)
			}
		}
		return &Node{Field: field, Op: op, Strings: strs, Ints: ints}, nil
	}

	vt, ok := p.peek()
	if !ok || (vt.kind != "IDENT" && vt.kind != "STRING") {
		return nil, fmt.Errorf("%w: expected value after %s", ErrInvalidFilter, op)
	}
	p.pos++

	n := &Node{Field: field, Op: op}
	switch def.Type {
	case "bool":
		b, err := strconv.ParseBool(strings.ToLower(vt.val))
		if err != nil {
			return nil, fmt.Errorf("%w: invalid bool %q for %q", ErrInvalidFilter, vt.val, field)
		}
		n.BoolValue = &b
	case "int64":
		iv, err := strconv.ParseInt(vt.val, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid int64 %q for %q", ErrInvalidFilter, vt.val, field)
		}
		n.IntValue = &iv
	case "timestamptz":
		tv, err := parseFlexibleTime(vt.val)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid timestamp %q for %q", ErrInvalidFilter, vt.val, field)
		}
		n.TimeValue = &tv
	default:
		v := vt.val
		n.StringValue = &v
	}
	return n, nil
}
