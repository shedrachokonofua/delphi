package fuzzy

import (
	"reflect"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/db"
)

func TestExtractRecordTerms(t *testing.T) {
	col := &db.Collection{
		Name: "osprey.docs",
		FieldSchema: map[string]db.FieldDef{
			"sender_aliases": {
				Type: "keyword[]",
				Fuzzy: &db.FuzzyFieldConfig{
					Enabled:        true,
					CanonicalField: "sender_id",
				},
			},
			"file_path": {
				Type: "keyword",
				Fuzzy: &db.FuzzyFieldConfig{
					Enabled: true,
				},
			},
			"doc_kind": {Type: "keyword"},
		},
	}

	fields := map[string]string{
		"sender_aliases": `["José García", "jose garcia", "J. Garcia"]`,
		"sender_id":      "person:42",
		"file_path":      "docs/GUIDE.md",
		"doc_kind":       "guide",
	}
	explicit := []TermInput{
		{Field: "custom_alias", Value: "Ripgrep", CanonicalID: "pkg:rg"},
	}

	// All fields (ingest path)
	all := ExtractRecordTerms(col, fields, explicit, nil)
	if len(all) != 4 {
		t.Fatalf("expected 4 deduplicated terms (1 explicit + 2 sender_aliases + 1 file_path), got %d: %+v", len(all), all)
	}
	// Verify accent stripping + dedup + canonical_field resolution
	foundJose := false
	foundPath := false
	for _, tr := range all {
		if tr.Field == "sender_aliases" && tr.NormValue == "jose garcia" {
			foundJose = true
			if tr.CanonicalID == nil || *tr.CanonicalID != "person:42" {
				t.Fatalf("expected canonical_id person:42, got %v", tr.CanonicalID)
			}
		}
		if tr.Field == "file_path" && tr.NormValue == "docs/guide.md" {
			foundPath = true
		}
	}
	if !foundJose || !foundPath {
		t.Fatalf("missing expected normalized terms: jose=%v path=%v (%+v)", foundJose, foundPath, all)
	}

	// Scoped reindex only for file_path (must exclude sender_aliases and explicit custom_alias)
	only := ExtractRecordTerms(col, fields, explicit, map[string]bool{"file_path": true})
	if len(only) != 1 || only[0].Field != "file_path" {
		t.Fatalf("expected only file_path term, got %+v", only)
	}
}

func TestResolveReindexFields(t *testing.T) {
	col := &db.Collection{
		Name: "c",
		FieldSchema: map[string]db.FieldDef{
			"b_field": {Type: "keyword", Fuzzy: &db.FuzzyFieldConfig{Enabled: true}},
			"a_field": {Type: "keyword", Fuzzy: &db.FuzzyFieldConfig{Enabled: true}},
			"plain":   {Type: "keyword"},
		},
	}

	got, err := resolveReindexFields(col, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"a_field", "b_field"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	if _, err := resolveReindexFields(col, []string{"unknown_field"}); err == nil {
		t.Fatalf("expected error for undeclared field")
	}

	emptyCol := &db.Collection{Name: "empty", FieldSchema: map[string]db.FieldDef{"plain": {Type: "keyword"}}}
	if _, err := resolveReindexFields(emptyCol, nil); err == nil {
		t.Fatalf("expected error when no fuzzy-enabled fields exist")
	}
}
