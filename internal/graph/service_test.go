package graph

import (
	"context"
	"errors"
	"testing"
)

func TestGraphValidation(t *testing.T) {
	svc := NewService(nil)
	if _, err := svc.Neighbors(context.Background(), map[int]AuthorizedCollection{}, NeighborsRequest{
		Collection: "a",
		ExternalID: "1",
		Direction:  "sideways",
	}); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for invalid direction, got %v", err)
	}
	if _, err := svc.Subgraph(context.Background(), map[int]AuthorizedCollection{}, SubgraphRequest{}); !errors.Is(err, ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for empty seeds, got %v", err)
	}
}
