package db

import (
	"fmt"
	"math"
)

// RecordVectorConfig describes an immutable vector space. An absent config
// leaves the existing passage and embedding generation policy unchanged.
type RecordVectorConfig struct {
	Source     string `json:"source" enum:"provided"`
	Dimensions int    `json:"dimensions" minimum:"1" maximum:"16000"`
	Metric     string `json:"metric" enum:"cosine,inner_product"`
}

func (v *RecordVectorConfig) validate() error {
	switch {
	case v == nil:
		return nil
	case v.Source != "provided":
		return fmt.Errorf("%w: vector.source must be provided", ErrBadRequest)
	case v.Dimensions < 1 || v.Dimensions > 16000:
		return fmt.Errorf("%w: vector.dimensions must be between 1 and 16000", ErrBadRequest)
	case v.Metric != "cosine" && v.Metric != "inner_product":
		return fmt.Errorf("%w: vector.metric must be cosine or inner_product", ErrBadRequest)
	}
	return nil
}

// ValidateValues is shared by writes and queries. Bound the L2 norm so
// float32 accumulation in the database cannot overflow on legal operands.
func (v *RecordVectorConfig) ValidateValues(values []float32) error {
	if v == nil {
		if values != nil {
			return fmt.Errorf("this collection does not accept supplied vectors")
		}
		return nil
	}
	if len(values) != v.Dimensions {
		return fmt.Errorf("expected %d vector coordinates, got %d", v.Dimensions, len(values))
	}
	var sq float64
	for _, x := range values {
		sq += float64(x) * float64(x)
	}
	if math.IsNaN(sq) || sq > math.MaxFloat32/2 {
		return fmt.Errorf("vector coordinates must be finite with representable squared norm")
	}
	if v.Metric == "cosine" && sq < 0x1p-126 {
		return fmt.Errorf("cosine requires a nonzero vector with representable squared norm")
	}
	return nil
}

func (c *Collection) RecordVectorsTable() string {
	return fmt.Sprintf("public.record_vectors_c%d", c.ID)
}

// Keep the large column out of the records heap. The composite foreign key
// ties the vector to this collection's leaf and the record's lifetime.
func (v *RecordVectorConfig) ddl(colID int) string {
	return fmt.Sprintf(`CREATE TABLE public.record_vectors_c%[1]d (
        collection_id int NOT NULL DEFAULT %[1]d CHECK (collection_id=%[1]d),
        record_id bigint PRIMARY KEY,
        embedding public.vector(%[2]d) NOT NULL,
        FOREIGN KEY (collection_id,record_id) REFERENCES public.records_c%[1]d(collection_id,id) ON DELETE CASCADE
    )`, colID, v.Dimensions)
}
