package ltr

import (
	"testing"
	"time"
)

func TestTrainPairwiseLearnsSignalAndImprovesOrdering(t *testing.T) {
	now := time.Now()
	recent := now.Add(-2 * 24 * time.Hour)
	old := now.Add(-400 * 24 * time.Hour)

	var pairs []PairwiseSample
	for i := 0; i < 40; i++ {
		// Synthetic preference: strong title match + recency beats weak body-only old hit
		pos := ExtractFeatures(FeatureInput{
			LexicalBM25:   3.2,
			LexicalRank:   2,
			TitleCoverage: 1.0,
			BodyCoverage:  0.8,
			ExactPhrase:   true,
			FP16Cosine:    0.72,
			RRFScore:      0.015,
			OccurredAt:    &recent,
			Now:           now,
			ClickPrior:    2.0,
		})
		neg := ExtractFeatures(FeatureInput{
			LexicalBM25:   4.0,
			LexicalRank:   1,
			TitleCoverage: 0.0,
			BodyCoverage:  0.4,
			ExactPhrase:   false,
			FP16Cosine:    0.78,
			RRFScore:      0.017,
			OccurredAt:    &old,
			Now:           now,
			ClickPrior:    -1.0,
		})
		pairs = append(pairs, PairwiseSample{
			QueryID: "q",
			Pos:     pos,
			Neg:     neg,
			Weight:  1.0,
			Source:  "agent_utility",
		})
	}

	w, _ := TrainPairwise(pairs, 0.1, 200)
	acc := EvaluatePairwiseNDCG10(w, pairs)
	if acc < 0.95 {
		t.Fatalf("expected trained LTR pairwise accuracy >= 0.95, got %.4f", acc)
	}
	if w[1] <= DefaultWeights[1] {
		t.Fatalf("expected title coverage weight w[1] (%.4f) to increase above prior (%.4f)", w[1], DefaultWeights[1])
	}
}
