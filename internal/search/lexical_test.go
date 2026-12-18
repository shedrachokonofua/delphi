package search

import (
	"strings"
	"testing"
)

func TestIdentifierTokenizationAndExpansion(t *testing.T) {
	toks := TokenizeIdentifiers("pg_stat_statements PostgreSQLConnectionPool k8s-pod")
	want := []string{"pg_stat_statements", "pg", "stat", "statements", "postgresqlconnectionpool", "postgre", "sql", "connection", "pool", "k8s-pod", "k8s", "pod"}
	gotSet := map[string]bool{}
	for _, tk := range toks {
		gotSet[tk] = true
	}
	for _, w := range want {
		if !gotSet[w] {
			t.Fatalf("missing expected token %q in %v", w, toks)
		}
	}
	exp := ExpandIdentifierQuery("pg_stat_statements")
	if !strings.Contains(exp, "statements") || !strings.Contains(exp, "pg_stat_statements") {
		t.Fatalf("unexpected identifier expansion: %q", exp)
	}
}

func TestPhraseAndProximityOperators(t *testing.T) {
	ops := ParseLexicalOperators(`"write amplification" memory NEAR/3 pressure`)
	if len(ops.Phrases) != 1 || ops.Phrases[0] != "write amplification" {
		t.Fatalf("unexpected phrases: %+v", ops.Phrases)
	}
	if len(ops.Near) != 1 || ops.Near[0].Left != "memory" || ops.Near[0].Right != "pressure" || ops.Near[0].MaxDist != 3 {
		t.Fatalf("unexpected near clauses: %+v", ops.Near)
	}
	if !MatchesLexicalOps("Tuning PG", "Avoiding write amplification under high memory allocation pressure in Postgres.", ops) {
		t.Fatalf("expected phrase + NEAR/3 to match")
	}
	if MatchesLexicalOps("Tuning PG", "Avoiding write amplification with memory far far far far far away from pressure.", ops) {
		t.Fatalf("expected NEAR/3 to reject distance > 3")
	}
	if MatchesLexicalOps("Tuning PG", "Memory pressure without the exact phrase.", ops) {
		t.Fatalf("expected exact phrase requirement to reject")
	}
}

func TestSynonymExpansion(t *testing.T) {
	syns := map[string][]string{
		"k8s": {"kubernetes"},
		"rrf": {"reciprocal rank fusion"},
	}
	variants := ExpandSynonyms("k8s rrf search", syns)
	if len(variants) != 2 {
		t.Fatalf("expected 2 synonym variants, got %v", variants)
	}
	if variants[0] != "kubernetes rrf search" || variants[1] != "k8s reciprocal rank fusion search" {
		t.Fatalf("unexpected synonym variants: %v", variants)
	}
}
