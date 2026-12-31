package tagger

import (
	"testing"

	"github.com/shedrachokonofua/delphi/internal/db"
)

func TestIsEntryStale(t *testing.T) {
	tg := db.AutoTaggerConfig{Name: "silhouette", RubricRev: "v2"}

	// Manual override is never stale even on rubric or source version bump.
	if stale, reason := IsEntryStale(map[string]any{"source": "manual", "rubric_rev": "v1", "source_version": float64(1)}, tg, 9, "m2"); stale || reason != "manual_preserved" {
		t.Fatalf("manual judgment must never be stale, got stale=%v reason=%q", stale, reason)
	}
	if stale, reason := IsEntryStale(nil, tg, 1, ""); !stale || reason != "missing" {
		t.Fatalf("expected missing stale, got %v %q", stale, reason)
	}
	if stale, reason := IsEntryStale(map[string]any{"rubric_rev": "v1", "source_version": float64(2)}, tg, 2, ""); !stale || reason != "rubric_rev_mismatch" {
		t.Fatalf("expected rubric_rev_mismatch, got %v %q", stale, reason)
	}
	if stale, reason := IsEntryStale(map[string]any{"rubric_rev": "v2", "source_version": float64(1)}, tg, 2, ""); !stale || reason != "source_version_stale" {
		t.Fatalf("expected source_version_stale, got %v %q", stale, reason)
	}
	if stale, reason := IsEntryStale(map[string]any{"rubric_rev": "v2", "source_version": float64(2), "model_rev": "m1"}, tg, 2, "m2"); !stale || reason != "model_rev_mismatch" {
		t.Fatalf("expected model_rev_mismatch, got %v %q", stale, reason)
	}
	if stale, reason := IsEntryStale(map[string]any{"rubric_rev": "v2", "source_version": float64(2), "model_rev": "m2"}, tg, 2, "m2"); stale || reason != "fresh" {
		t.Fatalf("expected fresh, got %v %q", stale, reason)
	}
}
