package filter

import (
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/db"
)

var tokenTestCollection = &db.Collection{FieldSchema: map[string]db.FieldDef{
	"source": {Type: "keyword"},
	"kind":   {Type: "keyword", Slot: "slot_k1"},
	"code":   {Type: "bool"},
	"line":   {Type: "int64"},
	"at":     {Type: "timestamptz"},
	"labels": {Type: "keyword[]", Slot: "tags"},
}}

func str(s string) *string { return &s }

func TestPushdownKeepsEveryRowTheFilterMatches(t *testing.T) {
	yes, seven := true, int64(7)
	record := RecordTokens(map[string]string{"source": "a", "kind": "guide", "code": "TRUE", "line": "007"}, []string{"x", "y"})
	eq := func(field, v string) Node { return Node{Field: field, Op: "eq", StringValue: str(v)} }
	many := make([]string, MaxPushdownTokens+1)
	for i := range many {
		many[i] = strings.Repeat("v", i+1)
	}

	cases := []struct {
		name   string
		filter Node
		match  bool // whether the record satisfies the pushed condition
		pushed bool
	}{
		{"equal", eq("source", "a"), true, true},
		{"other value", eq("source", "b"), false, true},
		{"value of another field", eq("kind", "a"), false, true},
		{"bool compares the parsed value", Node{Field: "code", Op: "eq", BoolValue: &yes}, true, true},
		{"int compares the parsed value", Node{Field: "line", Op: "eq", IntValue: &seven}, true, true},
		{"int list", Node{Field: "line", Op: "in", Ints: []int64{1, 7}}, true, true},
		{"in", Node{Field: "source", Op: "in", Strings: []string{"b", "a"}}, true, true},
		{"tag any", Node{Field: "tags", Op: "contains_any", Strings: []string{"z", "x"}}, true, true},
		{"tag all", Node{Field: "tags", Op: "contains_all", Strings: []string{"x", "z"}}, false, true},
		{"field stored as tags", Node{Field: "labels", Op: "contains_all", Strings: []string{"x", "y"}}, true, true},
		{"and", Node{And: []Node{eq("source", "a"), eq("kind", "guide")}}, true, true},
		{"and drops what it cannot express", Node{And: []Node{eq("source", "a"), {Field: "source", Op: "prefix", StringValue: str("z")}}}, true, true},
		{"or", Node{Or: []Node{eq("source", "b"), eq("kind", "guide")}}, true, true},
		{"or with an inexpressible side", Node{Or: []Node{eq("source", "b"), {Field: "line", Op: "gt", IntValue: &seven}}}, true, false},
		{"negation", Node{Not: &Node{Field: "source", Op: "eq", StringValue: str("b")}}, true, false},
		{"neq", Node{Field: "source", Op: "neq", StringValue: str("b")}, true, false},
		{"exists", Node{Field: "source", Op: "exists"}, true, false},
		{"derived value", eq("derived.urgency", "high"), true, false},
		{"list over budget", Node{Field: "source", Op: "in", Strings: many}, true, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			pd := PushdownFor(tokenTestCollection, nil, &c.filter)
			if got := pd.TSQuery != ""; got != c.pushed {
				t.Fatalf("pushed = %v, want %v (%q)", got, c.pushed, pd.TSQuery)
			}
			if got := matchesTokens(t, pd.TSQuery, record); got != c.match {
				t.Fatalf("condition %q matched = %v, want %v", pd.TSQuery, got, c.match)
			}
		})
	}
}

func TestPushdownCombinesScopeFilterAndRefinements(t *testing.T) {
	scope := &Node{Field: "source", Op: "eq", StringValue: str("a")}
	user := &Node{Field: "source", Op: "eq", StringValue: str("b")}
	pd := PushdownFor(tokenTestCollection, map[string][]string{"kind": {"guide"}, "labels": {"x"}}, scope, user, nil)
	if pd.Tokens != 4 {
		t.Fatalf("tokens = %d, want 4 in %q", pd.Tokens, pd.TSQuery)
	}
	if matchesTokens(t, pd.TSQuery, RecordTokens(map[string]string{"source": "b", "kind": "guide"}, []string{"x"})) {
		t.Fatal("a user filter must not widen the scope filter")
	}
}

// Whatever the shape, the condition stays within budget: pg_textsearch rejects a query with too many operands.
func TestPushdownStaysWithinTheOperandBudget(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	var gen func(depth int) Node
	gen = func(depth int) Node {
		if depth == 0 || rng.IntN(3) == 0 {
			vals := make([]string, 1+rng.IntN(20))
			for i := range vals {
				vals[i] = string(rune('a' + rng.IntN(26)))
			}
			return Node{Field: "source", Op: "in", Strings: vals}
		}
		kids := make([]Node, 1+rng.IntN(5))
		for i := range kids {
			kids[i] = gen(depth - 1)
		}
		if rng.IntN(2) == 0 {
			return Node{And: kids}
		}
		return Node{Or: kids}
	}
	for range 2000 {
		n := gen(4)
		pd := PushdownFor(tokenTestCollection, nil, &n)
		if got := strings.Count(pd.TSQuery, "x0"); got != pd.Tokens || got > MaxPushdownTokens {
			t.Fatalf("%d operands reported as %d in %q", got, pd.Tokens, pd.TSQuery)
		}
	}
}

// An exact condition lets a search stop at the first matching rows, so it must never be claimed for a filter with a
// part that tokens cannot decide.
func TestPushdownIsExactOnlyWhenTokensDecideTheWholeFilter(t *testing.T) {
	seven := int64(7)
	eq := Node{Field: "source", Op: "eq", StringValue: str("a")}
	kind := Node{Field: "kind", Op: "in", Strings: []string{"guide", "api"}}
	above := Node{Field: "line", Op: "gt", IntValue: &seven}
	long := Node{Field: "source", Op: "in", Strings: make([]string, MaxPushdownTokens+1)}
	for _, c := range []struct {
		name    string
		filters []*Node
		exact   bool
	}{
		{"no filter", nil, true},
		{"equal", []*Node{&eq}, true},
		{"nested", []*Node{{Or: []Node{{And: []Node{eq, kind}}, kind}}}, true},
		{"range", []*Node{&above}, false},
		{"scope and range", []*Node{&eq, &above}, false},
		{"and with a range", []*Node{{And: []Node{eq, above}}}, false},
		{"range inside an alternative", []*Node{{Or: []Node{{And: []Node{eq, above}}, kind}}}, false},
		{"or with a range", []*Node{{Or: []Node{eq, above}}}, false},
		{"negation", []*Node{&eq, {Not: &kind}}, false},
		{"list over budget", []*Node{&kind, &long}, false},
		{"unknown field", []*Node{{Field: "nope", Op: "eq", StringValue: str("a")}}, false},
	} {
		if got := PushdownFor(tokenTestCollection, nil, c.filters...).Exact; got != c.exact {
			t.Errorf("%s: exact = %v, want %v", c.name, got, c.exact)
		}
	}
}

func TestPushdownSQL(t *testing.T) {
	id := func(field, value string) int32 { return TokenIDs(fieldToken(field, value))[0] }
	eq := Node{Field: "source", Op: "eq", StringValue: str("a")}
	kind := Node{Field: "kind", Op: "in", Strings: []string{"guide", "api"}}
	sql, args := PushdownFor(tokenTestCollection, nil, &eq, &kind).SQL("b.t", 3)
	if want := "((b.t && $3::int4[]) AND b.t @> $4::int4[])"; sql != want {
		t.Errorf("got %s, want %s", sql, want)
	}
	if want := []any{[]int32{id("kind", "guide"), id("kind", "api")}, []int32{id("source", "a")}}; !reflect.DeepEqual(args, want) {
		t.Errorf("arguments %v, want %v", args, want)
	}
	if sql, args := (Pushdown{}).SQL("b.t", 3); sql != "TRUE" || args != nil {
		t.Errorf("no condition gives %s with %v", sql, args)
	}
	if ids := TokenIDs(""); ids == nil || len(ids) != 0 {
		t.Errorf("a record without metadata must have an empty list, not NULL: %#v", ids)
	}
}

func TestParseSQLBool(t *testing.T) {
	for in, want := range map[string][2]bool{
		"t": {true, true}, " Yes ": {true, true}, "on": {true, true}, "1": {true, true},
		"F": {false, true}, "no": {false, true}, "off": {false, true}, "0": {false, true},
		"": {false, false}, "o": {false, false}, "truest": {false, false}, "2": {false, false},
	} {
		if v, ok := parseSQLBool(in); v != want[0] || ok != want[1] {
			t.Errorf("parseSQLBool(%q) = %v, %v; want %v", in, v, ok, want)
		}
	}
}

// matchesTokens evaluates the &, | and () subset of tsquery that Pushdown emits.
func matchesTokens(t *testing.T, query, tokens string) bool {
	t.Helper()
	if query == "" {
		return true
	}
	have := map[string]bool{}
	for _, tok := range strings.Fields(tokens) {
		have[tok] = true
	}
	in := strings.Fields(strings.NewReplacer("(", " ( ", ")", " ) ").Replace(query))
	var expr func() bool
	operand := func() bool {
		head := in[0]
		in = in[1:]
		if head != "(" {
			return have[head]
		}
		v := expr()
		in = in[1:] // ")"
		return v
	}
	expr = func() bool {
		v := operand()
		for len(in) > 0 && in[0] != ")" {
			op := in[0]
			in = in[1:]
			rhs := operand()
			if op == "&" {
				v = v && rhs
			} else {
				v = v || rhs
			}
		}
		return v
	}
	return expr()
}
