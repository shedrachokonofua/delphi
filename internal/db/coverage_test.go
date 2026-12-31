package db

import "testing"

func TestSemanticCoverageFinalize(t *testing.T) {
	full := SemanticCoverage{Eligible: 100, Processed: 100}
	full.Finalize()
	if !full.Exhaustive {
		t.Fatal("expected exhaustive when eligible==processed and no cap/unembedded/degraded")
	}

	capped := SemanticCoverage{Eligible: 30767, Processed: 5000, Excluded: 25767, Capped: true, Limit: 5000}
	capped.Finalize()
	if capped.Exhaustive {
		t.Fatal("capped clustering must never report exhaustive=true")
	}

	unemb := SemanticCoverage{Eligible: 100, Processed: 95, Unembedded: 5}
	unemb.Finalize()
	if unemb.Exhaustive {
		t.Fatal("unembedded records must never report exhaustive=true")
	}

	deg := SemanticCoverage{Eligible: 10, Processed: 10}
	deg.AddDegradedLeg("vector_embed_unavailable")
	deg.AddDegradedLeg("vector_embed_unavailable")
	if len(deg.DegradedLegs) != 1 {
		t.Fatalf("expected deduplicated degraded legs, got %v", deg.DegradedLegs)
	}
	deg.Finalize()
	if deg.Exhaustive {
		t.Fatal("degraded leg must never report exhaustive=true")
	}
}
