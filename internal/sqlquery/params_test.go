package sqlquery

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/shedrachokonofua/delphi/internal/db"
)

func strPtr(s string) *string   { return &s }
func fltPtr(f float64) *float64 { return &f }
func boolPtr(b bool) *bool      { return &b }

func testColNotes() *db.Collection {
	return &db.Collection{
		ID:   1,
		Name: "orion.notes",
		FieldSchema: map[string]db.FieldDef{
			"price": {Type: "keyword", Filterable: true},
		},
	}
}

func TestParameterizedSQLNativeBindsAndCasts(t *testing.T) {
	cat := BuildSingleCollectionCatalog(AuthorizedCollection{Collection: testColNotes()}, nil)
	since := time.Date(2026, 1, 15, 0, 0, 0, 0, time.UTC)

	sql := `SELECT external_id, title, delphi_score(:q) AS score
		FROM records
		WHERE occurred_at >= :since::timestamptz
		  AND occurred_at <= :since::timestamptz + INTERVAL '30 days'
		  AND tags && :tags::text[]
		  AND price::numeric <= :max_price::numeric
		  AND delphi_score(:q) > :min_score
		ORDER BY score DESC
		LIMIT :lim`

	params := map[string]Param{
		"q":         {Kind: "string", StringValue: strPtr("winter boots; DROP TABLE records; --")},
		"since":     {Kind: "timestamp", TimeValue: &since},
		"tags":      {Kind: "strings", Strings: []string{"footwear", "winter"}},
		"max_price": {Kind: "float", FloatValue: fltPtr(350.50)},
		"min_score": {Kind: "float", FloatValue: fltPtr(0.25)},
		"lim":       {Kind: "int", IntValue: strPtr("20")},
	}
	plan, err := CompileWithParams(cat, sql, params)
	if err != nil {
		t.Fatalf("unexpected compile error: %v", err)
	}
	if len(plan.Macros) != 1 {
		t.Fatalf("expected deduplicated 1 delphi_score macro, got %d", len(plan.Macros))
	}
	if plan.Macros[0].Query != "winter boots; DROP TABLE records; --" {
		t.Fatalf("macro query mismatch: %q", plan.Macros[0].Query)
	}
	// Ensure no raw SQL injection payload was interpolated into compiled SQL.
	if strings.Contains(plan.compiledBody, "DROP TABLE") {
		t.Fatalf("SQL injection payload leaked into compiled SQL: %s", plan.compiledBody)
	}
	// Ensure :: casts survived intact alongside native $N binds.
	if !strings.Contains(plan.compiledBody, "timestamptz") || !strings.Contains(plan.compiledBody, "numeric") || !strings.Contains(plan.compiledBody, "text[]") {
		t.Fatalf("expected :: casts preserved in %s", plan.compiledBody)
	}
	// Repeated :since should reuse a single bind slot!
	if plan.rootLimit == nil || *plan.rootLimit != 20 {
		t.Fatalf("expected rootLimit=20, got %v", plan.rootLimit)
	}
	// userArgs: since (deduplicated once!), '30 days' interval literal, tags, max_price, min_score (5 total; :q is macro-only, :lim is rootLimit)
	if len(plan.userArgs) != 5 {
		t.Fatalf("expected 5 native bind args (with :since deduplicated), got %d (%v)", len(plan.userArgs), plan.userArgs)
	}
}

func TestParameterizedSQLRejections(t *testing.T) {
	cat := BuildSingleCollectionCatalog(AuthorizedCollection{Collection: testColNotes()}, nil)

	cases := []struct {
		name   string
		sql    string
		params map[string]Param
	}{
		{
			name:   "missing param",
			sql:    `SELECT external_id FROM records WHERE title = :missing`,
			params: nil,
		},
		{
			name:   "unused param",
			sql:    `SELECT external_id FROM records`,
			params: map[string]Param{"extra": {Kind: "string", StringValue: strPtr("x")}},
		},
		{
			name:   "wrong type for delphi_score query",
			sql:    `SELECT delphi_score(:q) FROM records`,
			params: map[string]Param{"q": {Kind: "int", IntValue: strPtr("42")}},
		},
		{
			name:   "wrong type for LIMIT",
			sql:    `SELECT external_id FROM records LIMIT :lim`,
			params: map[string]Param{"lim": {Kind: "string", StringValue: strPtr("10")}},
		},
		{
			name:   "negative LIMIT param",
			sql:    `SELECT external_id FROM records LIMIT :lim`,
			params: map[string]Param{"lim": {Kind: "int", IntValue: strPtr("-5")}},
		},
		{
			name:   "wrong type for delphi_cluster k",
			sql:    `SELECT delphi_cluster(:k) FROM records`,
			params: map[string]Param{"k": {Kind: "bool", BoolValue: boolPtr(true)}},
		},
		{
			name:   "param in table identifier position",
			sql:    `SELECT * FROM :tbl`,
			params: map[string]Param{"tbl": {Kind: "string", StringValue: strPtr("records")}},
		},
		{
			name:   "param in alias position",
			sql:    `SELECT external_id AS :alias FROM records`,
			params: map[string]Param{"alias": {Kind: "string", StringValue: strPtr("id")}},
		},
		{
			name:   "param in cast type position",
			sql:    `SELECT CAST(external_id AS :ty) FROM records`,
			params: map[string]Param{"ty": {Kind: "string", StringValue: strPtr("text")}},
		},
		{
			name: "conflicting typed fields",
			sql:  `SELECT external_id FROM records WHERE title = :p`,
			params: map[string]Param{"p": {
				Kind:        "string",
				StringValue: strPtr("ok"),
				FloatValue:  fltPtr(1.5),
			}},
		},
		{
			name:   "legacy dollar placeholder rejected",
			sql:    `SELECT external_id FROM records WHERE title = $1`,
			params: nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := CompileWithParams(cat, tc.sql, tc.params); !errors.Is(err, ErrInvalid) {
				t.Fatalf("expected ErrInvalid for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestParameterizedSQLNullEmitsTypedSafeNull(t *testing.T) {
	col := testColNotes()
	ac := AuthorizedCollection{Collection: col}
	cat := BuildSingleCollectionCatalog(ac, []AuthorizedCollection{ac})
	plan, err := CompileWithParams(cat, `SELECT external_id FROM records WHERE :opt IS NULL`, map[string]Param{
		"opt": {Kind: "null"},
	})
	if err != nil {
		t.Fatalf("expected kind=null param to compile cleanly, got %v", err)
	}
	if !strings.Contains(plan.compiledBody, "NULL IS NULL") {
		t.Fatalf("expected literal NULL in IS NULL predicate (no bare untyped $N), got SQL: %s", plan.compiledBody)
	}
}
