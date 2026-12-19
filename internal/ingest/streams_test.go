package ingest

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/nats-io/nats.go/jetstream"
)

type fakeCreator struct {
	errs  []error // returned in order, then nil
	calls []int   // Replicas of each call
}

func (f *fakeCreator) CreateOrUpdateStream(_ context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	f.calls = append(f.calls, cfg.Replicas)
	if len(f.errs) == 0 {
		return nil, nil
	}
	err := f.errs[0]
	f.errs = f.errs[1:]
	return nil, err
}

func apiErr(code jetstream.ErrorCode) error {
	return fmt.Errorf("wrapped: %w", &jetstream.APIError{Code: 500, ErrorCode: code, Description: "x"})
}

func TestEnsureStreamReplicaDecision(t *testing.T) {
	for _, tc := range []struct {
		name    string
		errs    []error
		calls   []int
		wantErr bool
	}{
		{"clustered", nil, []int{3}, false},
		{"not clustered falls back to one replica", []error{apiErr(jsErrReplicasNotSupported)}, []int{3, 1}, false},
		{"quota error surfaces, no downgrade", []error{apiErr(jsErrInsufficientStorage)}, []int{3}, true},
		{"other API error surfaces, no downgrade", []error{apiErr(10003)}, []int{3}, true},
		{"transport error surfaces, no downgrade", []error{errors.New("timeout")}, []int{3}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeCreator{errs: tc.errs}
			_, err := ensureStream(context.Background(), f, ingestStreamConfig(), nil)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if fmt.Sprint(f.calls) != fmt.Sprint(tc.calls) {
				t.Fatalf("replica attempts = %v, want %v", f.calls, tc.calls)
			}
		})
	}
}

func TestStreamPolicy(t *testing.T) {
	for _, cfg := range []jetstream.StreamConfig{ingestStreamConfig(), controlStreamConfig()} {
		if cfg.Retention != jetstream.InterestPolicy || cfg.Discard != jetstream.DiscardNew {
			t.Errorf("%s: want interest retention + DiscardNew (backpressure, never silent loss), got %v/%v", cfg.Name, cfg.Retention, cfg.Discard)
		}
		if cfg.Duplicates == 0 {
			t.Errorf("%s: needs a duplicate window for publisher replays", cfg.Name)
		}
	}
	if d := dlqStreamConfig(); d.Discard != jetstream.DiscardOld {
		t.Errorf("%s: a full DLQ must not block ingest", d.Name)
	}
}

func TestStreamPolicyFitsAccountQuota(t *testing.T) {
	var sum int64
	for _, cfg := range []jetstream.StreamConfig{ingestStreamConfig(), controlStreamConfig(), dlqStreamConfig()} {
		if cfg.MaxBytes <= 0 {
			t.Fatalf("%s: unbounded MaxBytes cannot be reserved against the account quota", cfg.Name)
		}
		sum += cfg.MaxBytes
	}
	if need := sum * StreamReplicas; need > DelphiAccountStorageQuota {
		t.Fatalf("streams reserve %d MiB at %d replicas; DELPHI account quota is %d MiB (raise max_file in aether events_nats.tf)",
			need/mib, StreamReplicas, DelphiAccountStorageQuota/mib)
	}
}
