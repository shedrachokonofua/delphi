package events

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/nats-io/nats.go"
)

// RecordIndexedEvent is emitted on `delphi.record.indexed` so downstream apps, Kestra flows,
// and agents own percolator/alerting workflows in the application layer.
type RecordIndexedEvent struct {
	Collection    string    `json:"collection"`
	ExternalID    string    `json:"external_id"`
	EventKind     string    `json:"event_kind,omitempty"`
	Version       int64     `json:"version"`
	WriteSeq      int64     `json:"write_seq"`
	Deleted       bool      `json:"deleted"`
	SemanticReady bool      `json:"semantic_ready"`
	DerivedKey    string    `json:"derived_key,omitempty"`
	RubricRev     string    `json:"rubric_rev,omitempty"`
	OccurredAt    time.Time `json:"occurred_at"`
}

// Publisher abstracts NATS event emission (no-op when NATS is unconfigured).
type Publisher interface {
	PublishRecordIndexed(evt RecordIndexedEvent)
	Close()
}

type noopPublisher struct{}

func (noopPublisher) PublishRecordIndexed(RecordIndexedEvent) {}
func (noopPublisher) Close()                                  {}

func Noop() Publisher { return noopPublisher{} }

// NATSPublisher connects to Aether's shared `aether-nats` JetStream cluster using optional step-ca mTLS certs.
type NATSPublisher struct {
	nc     *nats.Conn
	logger *slog.Logger
}

func ConnectNATS(url, certFile, keyFile, caFile string, logger *slog.Logger) (Publisher, error) {
	if url == "" {
		return Noop(), nil
	}
	if logger == nil {
		logger = slog.Default()
	}
	opts := []nats.Option{
		nats.Name("delphi"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2 * time.Second),
	}
	if certFile != "" && keyFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("load nats mTLS cert: %w", err)
		}
		tlsCfg := &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS13,
		}
		if caFile != "" {
			caBytes, err := os.ReadFile(caFile)
			if err != nil {
				return nil, fmt.Errorf("read nats CA: %w", err)
			}
			pool := x509.NewCertPool()
			pool.AppendCertsFromPEM(caBytes)
			tlsCfg.RootCAs = pool
		}
		opts = append(opts, nats.Secure(tlsCfg))
	}
	nc, err := nats.Connect(url, opts...)
	if err != nil {
		return nil, fmt.Errorf("connect nats %s: %w", url, err)
	}
	return &NATSPublisher{nc: nc, logger: logger}, nil
}

func (p *NATSPublisher) PublishRecordIndexed(evt RecordIndexedEvent) {
	if p == nil || p.nc == nil {
		return
	}
	if evt.OccurredAt.IsZero() {
		evt.OccurredAt = time.Now().UTC()
	}
	b, err := json.Marshal(evt)
	if err != nil {
		return
	}
	subject := "delphi.record.indexed." + evt.Collection
	if err := p.nc.Publish(subject, b); err != nil {
		p.logger.Warn("nats publish failed", "subject", subject, "err", err)
	}
}

// Conn returns the underlying NATS connection (nil when using the no-op publisher).
func (p *NATSPublisher) Conn() *nats.Conn {
	if p == nil {
		return nil
	}
	return p.nc
}

func (p *NATSPublisher) Close() {
	if p != nil && p.nc != nil {
		p.nc.Drain()
	}
}
