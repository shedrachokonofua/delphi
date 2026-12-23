package search

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/filter"
)

func TestIndexConditionsQuoteLexemes(t *testing.T) {
	got := indexConditions(filter.Pushdown{TSQuery: "x0a", Tokens: 1}, []string{"plain", `o'brien`, `c:\dir`, "a & b"})
	want := []string{`x0a & ('plain' | 'o''brien' | 'c:\\dir' | 'a & b')`}
	if !slices.Equal(got, want) {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
}

func TestIndexConditionsCoverEveryLexemeWithinTheOperandLimit(t *testing.T) {
	lexemes := make([]string, 500)
	for i := range lexemes {
		lexemes[i] = fmt.Sprintf("w%d", i)
	}
	pd := filter.Pushdown{TSQuery: "(" + strings.Repeat("x0a | ", filter.MaxPushdownTokens-1) + "x0a)", Tokens: filter.MaxPushdownTokens}
	conditions := indexConditions(pd, lexemes)
	for _, c := range conditions {
		if n := strings.Count(c, "x0a") + strings.Count(c, "'")/2; n > maxIndexOperands {
			t.Fatalf("%d operands exceed %d", n, maxIndexOperands)
		}
	}
	all := strings.Join(conditions, " ")
	for _, l := range lexemes {
		if !strings.Contains(all, "'"+l+"'") {
			t.Fatalf("lexeme %q is in no condition", l)
		}
	}
}

func TestBestRowsMergesOverlappingLists(t *testing.T) {
	row := func(id int64, score float64) lexicalRow { return lexicalRow{passageID: id, negBM25: -score} }
	got := bestRows([]lexicalRow{row(1, 9), row(2, 5), row(3, 9), row(1, 9), row(4, 7), row(2, 5)}, 3)
	var ids []int64
	for _, r := range got {
		ids = append(ids, r.passageID)
	}
	if want := []int64{1, 3, 4}; !slices.Equal(ids, want) {
		t.Fatalf("got %v, want %v", ids, want)
	}
}
