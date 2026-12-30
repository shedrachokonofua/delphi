package db

import (
	"math"
	"testing"
)

func TestRecordVectorContract(t *testing.T) {
	managed := (*RecordVectorConfig)(nil)
	if managed.ValidateValues(nil) != nil || managed.ValidateValues([]float32{}) == nil || managed.ValidateValues([]float32{1}) == nil {
		t.Fatal("managed collection accepted supplied data or rejected an ordinary write")
	}
	for _, config := range []RecordVectorConfig{
		{"managed", 1, "cosine"}, {"provided", 0, "cosine"}, {"provided", 16001, "inner_product"}, {"provided", 3, "unknown"},
	} {
		if config.validate() == nil {
			t.Errorf("accepted invalid config %+v", config)
		}
	}
	for _, n := range []int{1, 17, 256, 4096, 16000} {
		v := RecordVectorConfig{Source: "provided", Dimensions: n, Metric: "inner_product"}
		x := make([]float32, n)
		if v.validate() != nil || v.ValidateValues(x) != nil {
			t.Fatalf("zero inner product row at width %d", n)
		}
		v.Metric = "cosine"
		for _, invalid := range []float32{0, math.SmallestNonzeroFloat32, float32(math.Inf(1)), float32(math.Inf(-1)), float32(math.NaN()), math.MaxFloat32} {
			x[n-1] = invalid
			if v.ValidateValues(x) == nil {
				t.Fatalf("accepted invalid cosine operand at width %d", n)
			}
		}
		x[n-1] = -128
		if v.ValidateValues(x) != nil || v.ValidateValues(x[:n-1]) == nil {
			t.Fatalf("wrong dimension validation at %d", n)
		}
	}
}
