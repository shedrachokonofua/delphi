package tagger

import (
	"testing"

	"github.com/shedrachokonofua/delphi/internal/db"
)

func TestIsEntryStale(t *testing.T) {
	tg := db.AutoTaggerConfig{Name: "silhouette", RubricRev: "v2"}

	// Manual override is never stale even on rubric, epoch, or source version bump.
	if stale, reason := IsEntryStale(map[string]any{"source": "manual", "rubric_rev": "v1", "source_epoch": float64(1), "source_version": float64(1)}, tg, 2, 9, "m2"); stale || reason != "manual_preserved" {
		t.Fatalf("manual judgment must never be stale, got stale=%v reason=%q", stale, reason)
	}
	if stale, reason := IsEntryStale(nil, tg, 1, 1, ""); !stale || reason != "missing" {
		t.Fatalf("expected missing stale, got %v %q", stale, reason)
	}
	if stale, reason := IsEntryStale(map[string]any{"rubric_rev": "v1", "source_epoch": float64(1), "source_version": float64(2)}, tg, 1, 2, ""); !stale || reason != "rubric_rev_mismatch" {
		t.Fatalf("expected rubric_rev_mismatch, got %v %q", stale, reason)
	}
	if stale, reason := IsEntryStale(map[string]any{"rubric_rev": "v2", "source_epoch": float64(1), "source_version": float64(100)}, tg, 2, 1, ""); !stale || reason != "source_epoch_stale" {
		t.Fatalf("expected source_epoch_stale after epoch rotation, got %v %q", stale, reason)
	}
	// Legacy entries written before source_epoch tracking must NOT trigger mass reclassification.
	if stale, reason := IsEntryStale(map[string]any{"rubric_rev": "v2", "source_version": float64(2), "model_rev": "m2"}, tg, 2, 2, "m2"); stale || reason != "fresh" {
		t.Fatalf("expected legacy missing source_epoch treated as fresh, got stale=%v reason=%q", stale, reason)
	}
	if stale, reason := IsEntryStale(map[string]any{"rubric_rev": "v2", "source_epoch": float64(1), "source_version": float64(1)}, tg, 1, 2, ""); !stale || reason != "source_version_stale" {
		t.Fatalf("expected source_version_stale, got %v %q", stale, reason)
	}
	if stale, reason := IsEntryStale(map[string]any{"rubric_rev": "v2", "source_epoch": float64(1), "source_version": float64(2), "model_rev": "m1"}, tg, 1, 2, "m2"); !stale || reason != "model_rev_mismatch" {
		t.Fatalf("expected model_rev_mismatch, got %v %q", stale, reason)
	}
	if stale, reason := IsEntryStale(map[string]any{"rubric_rev": "v2", "source_epoch": float64(1), "source_version": float64(2), "model_rev": "m2"}, tg, 1, 2, "m2"); stale || reason != "fresh" {
		t.Fatalf("expected fresh, got %v %q", stale, reason)
	}
	// Bigint precision preserved via decodeDerived (UseNumber).
	raw := []byte(`{"silhouette":{"rubric_rev":"v2","source_epoch":1,"source_version":9007199254740993,"model_rev":"m2"}}`)
	decoded := decodeDerived(raw)
	if stale, reason := IsEntryStale(decoded["silhouette"], tg, 1, 9007199254740993, "m2"); stale || reason != "fresh" {
		t.Fatalf("expected bigint source_version fresh with UseNumber decoding, got stale=%v reason=%q", stale, reason)
	}
}
