package analytics

import (
	"strings"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/metrics"
)

func TestNormalizeQuery(t *testing.T) {
	if got := NormalizeQuery("  Hello   WORLD\t\nRipgrep  "); got != "hello world ripgrep" {
		t.Fatalf("unexpected normalized query: %q", got)
	}
	long := strings.Repeat("a", maxQueryTextLen+50)
	if got := NormalizeQuery(long); len(got) != maxQueryTextLen {
		t.Fatalf("expected truncated length %d, got %d", maxQueryTextLen, len(got))
	}
}

func TestRecorderNilSafety(t *testing.T) {
	var r *Recorder
	r.Record(QueryEvent{QueryText: "safe"})
	if err := r.Flush(t.Context()); err != nil {
		t.Fatalf("nil Flush err: %v", err)
	}
	r.Close()
}

func TestRecorderDropCounterWhenFull(t *testing.T) {
	reg := metrics.NewRegistry(nil)
	r := &Recorder{
		metrics:    reg,
		ch:         make(chan QueryEvent, 2),
		batchSize:  10,
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}
	r.Record(QueryEvent{CollectionID: 1, QueryText: "one"})
	r.Record(QueryEvent{CollectionID: 1, QueryText: "two"})
	r.Record(QueryEvent{CollectionID: 1, QueryText: "three"}) // drops
	rendered := string(reg.Render(t.Context()))
	if !strings.Contains(rendered, "delphi_analytics_dropped_total 1") {
		t.Fatalf("expected delphi_analytics_dropped_total 1, got:\n%s", rendered)
	}
}

func BenchmarkRecorderRecord(b *testing.B) {
	r := NewRecorder(nil, nil, 65536)
	defer r.Close()
	ev := QueryEvent{
		SearchID:     "bench-search",
		CollectionID: 1,
		ProfileName:  "default",
		QueryText:    "ripgrep guide regex",
		Mode:         "hybrid",
		Outcome:      "ok",
		HitCount:     8,
		LatencyMs:    12,
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Record(ev)
	}
}
