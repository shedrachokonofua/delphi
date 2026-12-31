package eval

import "testing"

func TestNormalizeFeedbackSeparatesDimensions(t *testing.T) {
	// Retrieval activity defaults strictly to relevance, never taste.
	for _, act := range []string{"context_open", "cite", "click", "read", "impression", "skip"} {
		in := FeedbackInput{Action: act}
		if err := NormalizeFeedback(&in); err != nil {
			t.Fatalf("%s: %v", act, err)
		}
		if in.Dimension != DimensionRelevance {
			t.Fatalf("action %s defaulted to dimension %q, want %q", act, in.Dimension, DimensionRelevance)
		}
	}
	// Personal preference defaults to taste.
	for _, act := range []string{"like", "dislike", "save", "dismiss", "thumbs_up", "thumbs_down"} {
		in := FeedbackInput{Action: act}
		if err := NormalizeFeedback(&in); err != nil {
			t.Fatalf("%s: %v", act, err)
		}
		if in.Dimension != DimensionTaste {
			t.Fatalf("action %s defaulted to dimension %q, want %q", act, in.Dimension, DimensionTaste)
		}
	}
	// Intent & outcome map cleanly.
	intentIn := FeedbackInput{Action: "consider"}
	if err := NormalizeFeedback(&intentIn); err != nil || intentIn.Dimension != DimensionIntent {
		t.Fatalf("consider => dim=%q err=%v", intentIn.Dimension, err)
	}
	outIn := FeedbackInput{Action: "return"}
	if err := NormalizeFeedback(&outIn); err != nil || outIn.Dimension != DimensionOutcome || *outIn.Polarity != -1 {
		t.Fatalf("return => dim=%q pol=%v err=%v", outIn.Dimension, outIn.Polarity, err)
	}
	// Invalid dimension fails closed.
	bad := FeedbackInput{Action: "like", Dimension: "bogus"}
	if err := NormalizeFeedback(&bad); err == nil {
		t.Fatal("expected error for invalid dimension")
	}
}
