package db

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestResolveTextConfig(t *testing.T) {
	cases := []struct {
		in   string
		want string
		err  bool
	}{
		{"", "english", false},
		{"english", "english", false},
		{"SIMPLE", "simple", false},
		{"code", "delphi_code", false},
		{"delphi_code", "delphi_code", false},
		{"german", "german", false},
		{"english'); DROP TABLE collections; --", "", true},
		{"unknown_cfg", "", true},
	}
	for _, tc := range cases {
		got, err := ResolveTextConfig(tc.in)
		if tc.err {
			if !errors.Is(err, ErrBadRequest) {
				t.Errorf("ResolveTextConfig(%q) err=%v, want ErrBadRequest", tc.in, err)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Errorf("ResolveTextConfig(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
	}
}

func TestResolveStorageClassAndCapabilities(t *testing.T) {
	cases := []struct {
		in           string
		want         string
		wantPassages bool
		wantVectors  bool
		err          bool
	}{
		{"", StorageClassFull, true, true, false},
		{"full", StorageClassFull, true, true, false},
		{"LEXICAL_ONLY", StorageClassLexicalOnly, true, false, false},
		{"metadata", StorageClassMetadata, false, false, false},
		{"archive", "", false, false, true},
	}
	for _, tc := range cases {
		got, err := ResolveStorageClass(tc.in)
		if tc.err {
			if !errors.Is(err, ErrBadRequest) {
				t.Errorf("ResolveStorageClass(%q) err=%v, want ErrBadRequest", tc.in, err)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Fatalf("ResolveStorageClass(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
		col := &Collection{StorageClass: got}
		if col.HasPassages() != tc.wantPassages || col.HasVectors() != tc.wantVectors {
			t.Errorf("class %q: HasPassages=%v (want %v), HasVectors=%v (want %v)",
				got, col.HasPassages(), tc.wantPassages, col.HasVectors(), tc.wantVectors)
		}
	}
}

func TestEnsureDefaultSearchPath(t *testing.T) {
	cfg, err := pgxpool.ParseConfig("postgres://delphi:delphi@127.0.0.1:5432/delphi?sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	ensureDefaultSearchPath(cfg)
	if got := cfg.ConnConfig.RuntimeParams["search_path"]; got != "public" {
		t.Fatalf("expected default search_path=public, got %q", got)
	}

	custom, err := pgxpool.ParseConfig("postgres://delphi:delphi@127.0.0.1:5432/delphi?sslmode=disable&search_path=custom")
	if err != nil {
		t.Fatal(err)
	}
	ensureDefaultSearchPath(custom)
	if got := custom.ConnConfig.RuntimeParams["search_path"]; got != "custom" {
		t.Fatalf("expected explicit search_path=custom preserved, got %q", got)
	}
}
