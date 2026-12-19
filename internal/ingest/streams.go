package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// Stream policy for Delphi's JetStream streams.
//
// DELPHI_INGEST and DELPHI_CONTROL are work queues in front of one durable consumer each, so they
// use interest retention: a message is removed once Delphi acks it, and MaxBytes bounds the
// unprocessed backlog rather than seven days of history. With DiscardNew a full stream refuses
// publishes (503, err_code 10077) instead of silently deleting the oldest unprocessed messages.
// pg_jetstream then gets no PubAck, keeps its slot where it is, and retries; Postgres WAL holds
// the backlog until Delphi catches up. Nothing is lost.
//
// DELPHI_INGEST_DLQ keeps limits retention and DiscardOld: it is an inspection log read with
// GetMsg, and a full DLQ must never block ingest (a refused DLQ publish naks the original).
//
// All three are replicated to StreamReplicas servers. JetStream reserves MaxBytes once per
// replica against the account quota, so the DELPHI account in Aether needs at least
// StreamReplicas * (sum of MaxBytes) of max_file; TestStreamPolicyFitsAccountQuota keeps that honest.
const (
	StreamReplicas = 3
	// DelphiAccountStorageQuota mirrors the DELPHI account's JetStream max_file in
	// aether/tofu/k8s-platform/events_nats.tf.
	DelphiAccountStorageQuota int64 = 1536 * mib

	mib = 1024 * 1024

	// JetStream API error codes (nats-server) that stream setup tells apart.
	jsErrReplicasNotSupported = 10074 // "replicas > 1 not supported in non-clustered mode"
	jsErrInsufficientStorage  = 10047 // "insufficient storage resources available"
)

func ingestStreamConfig() jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:        NATSIngestStream,
		Description: "Event-driven Delphi record ingest (upsert/delete)",
		// Superset of the original `delphi.ingest.*[.*].{upsert,delete}` filters so collection names with
		// any number of dot tokens (e.g. pop.<app>.<collection>) are captured; parseIngestSubject still
		// rejects unknown ops into the DLQ.
		Subjects:   []string{NATSIngestSubjectPrefix + ">"},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.InterestPolicy,
		Discard:    jetstream.DiscardNew,
		MaxAge:     7 * 24 * time.Hour,
		MaxBytes:   256 * mib,
		Duplicates: 10 * time.Minute,
	}
}

func controlStreamConfig() jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:        NATSControlStream,
		Description: "Delphi collection control plane + fenced reconcile (pg_delphi)",
		Subjects:    []string{NATSControlSubjectPrefix + ">"},
		Storage:     jetstream.FileStorage,
		Retention:   jetstream.InterestPolicy,
		Discard:     jetstream.DiscardNew,
		MaxAge:      7 * 24 * time.Hour,
		MaxBytes:    64 * mib,
		Duplicates:  10 * time.Minute,
	}
}

func dlqStreamConfig() jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:        NATSIngestDLQStream,
		Description: "Dead-letter queue for failed Delphi ingest messages",
		Subjects:    []string{NATSIngestDLQPrefix + ">", NATSControlDLQPrefix + ">"},
		Storage:     jetstream.FileStorage,
		Retention:   jetstream.LimitsPolicy,
		Discard:     jetstream.DiscardOld,
		MaxAge:      30 * 24 * time.Hour,
		MaxBytes:    64 * mib,
	}
}

// streamCreator is the one JetStream call stream setup needs; jetstream.JetStream satisfies it.
type streamCreator interface {
	CreateOrUpdateStream(ctx context.Context, cfg jetstream.StreamConfig) (jetstream.Stream, error)
}

// ensureStream creates or updates cfg with StreamReplicas replicas. It drops to one replica only
// when the server says it is not clustered (dev, e2e). Every other failure is returned: in
// particular a quota error must not quietly create an unreplicated stream, and a transient error
// must never "update" a live replicated stream down to one replica.
func ensureStream(ctx context.Context, js streamCreator, cfg jetstream.StreamConfig, logger *slog.Logger) (jetstream.Stream, error) {
	cfg.Replicas = StreamReplicas
	stream, err := js.CreateOrUpdateStream(ctx, cfg)
	if err == nil {
		return stream, nil
	}
	var apiErr *jetstream.APIError
	if !errors.As(err, &apiErr) {
		return nil, err
	}
	switch apiErr.ErrorCode {
	case jsErrReplicasNotSupported:
		if logger != nil {
			logger.Warn("nats server is not clustered; creating stream with one replica", "stream", cfg.Name)
		}
		cfg.Replicas = 1
		return js.CreateOrUpdateStream(ctx, cfg)
	case jsErrInsufficientStorage:
		return nil, fmt.Errorf("%w (stream %s needs %d replicas x %d MiB of the account's JetStream max_file)",
			err, cfg.Name, StreamReplicas, cfg.MaxBytes/mib)
	default:
		return nil, err
	}
}
