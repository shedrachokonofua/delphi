package ingest

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestValidateControlCreateHints(t *testing.T) {
	code := "code"
	meta := "metadata"
	ft := true
	tc, sc, err := ValidateControlCreateHints(ControlCollectionUpsert{
		TextConfig:           &code,
		StorageClass:         &meta,
		FieldTermsFastupdate: &ft,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if tc != "delphi_code" || sc != "metadata" {
		t.Fatalf("got (text_config=%q, storage_class=%q), want (delphi_code, metadata)", tc, sc)
	}

	badTC := "english'; DROP TABLE x; --"
	if _, _, err := ValidateControlCreateHints(ControlCollectionUpsert{TextConfig: &badTC}); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for bad text_config, got %v", err)
	}

	badSC := "bogus"
	if _, _, err := ValidateControlCreateHints(ControlCollectionUpsert{StorageClass: &badSC}); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for bad storage_class, got %v", err)
	}
}

func TestControlCollectionUpsertIgnoresPrivilegedFields(t *testing.T) {
	raw := `{"text_config":"simple","storage_class":"lexical_only","field_terms_fastupdate":true,"egress_allowed":true,"source_epoch":"evil"}`
	var m ControlCollectionUpsert
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatal(err)
	}
	if m.TextConfig == nil || *m.TextConfig != "simple" {
		t.Fatalf("expected text_config=simple, got %v", m.TextConfig)
	}
	if m.StorageClass == nil || *m.StorageClass != "lexical_only" {
		t.Fatalf("expected storage_class=lexical_only, got %v", m.StorageClass)
	}
	if m.FieldTermsFastupdate == nil || !*m.FieldTermsFastupdate {
		t.Fatalf("expected field_terms_fastupdate=true, got %v", m.FieldTermsFastupdate)
	}
}
