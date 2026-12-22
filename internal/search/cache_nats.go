package search

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	// DelphiAccountMemoryQuota mirrors accounts.DELPHI.jetstream.max_mem in
	// aether/tofu/k8s-platform/events_nats.tf.
	DelphiAccountMemoryQuota int64 = 32 * 1024 * 1024

	EmbedCacheKVBucket   = "delphi_embed_cache"
	EmbedCacheKVTTL      = 15 * time.Minute
	EmbedCacheKVMaxBytes = 16 * 1024 * 1024

	RouteCacheKVBucket   = "delphi_route_cache"
	RouteCacheKVTTL      = 10 * time.Minute
	RouteCacheKVMaxBytes = 4 * 1024 * 1024

	defaultL2GetTimeout = 150 * time.Millisecond
	defaultL2PutTimeout = 500 * time.Millisecond
	defaultL2QueueSize  = 256
)

type kvPutItem struct {
	key string
	val []byte
}

// NATSJetStreamL2 implements L2Cache over an in-memory NATS JetStream KeyValue bucket
// with native TTL expiration, bounded MaxBytes, and non-blocking async writes.
type NATSJetStreamL2 struct {
	kv     jetstream.KeyValue
	logger *slog.Logger
	ch     chan kvPutItem

	closeOnce sync.Once
	stopCh    chan struct{}
	doneCh    chan struct{}
}

// NewNATSJetStreamL2 opens or creates a MemoryStorage JetStream KV bucket on nc.
func NewNATSJetStreamL2(
	ctx context.Context,
	nc *nats.Conn,
	bucket string,
	ttl time.Duration,
	maxBytes int64,
	replicas int,
	logger *slog.Logger,
) (*NATSJetStreamL2, error) {
	if nc == nil {
		return nil, fmt.Errorf("nats connection is nil")
	}
	if logger == nil {
		logger = slog.Default()
	}
	if replicas < 1 {
		replicas = 1
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("init jetstream: %w", err)
	}
	kv, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:   bucket,
		Storage:  jetstream.MemoryStorage,
		TTL:      ttl,
		MaxBytes: maxBytes,
		History:  1,
		Replicas: replicas,
	})
	if err != nil {
		// Fall back to opening an existing bucket (e.g. replicas mismatch or read-only config update).
		var openErr error
		kv, openErr = js.KeyValue(ctx, bucket)
		if openErr != nil {
			return nil, fmt.Errorf("create/open jetstream kv bucket %q: %w", bucket, err)
		}
	}
	return newNATSJetStreamL2FromKV(kv, logger), nil
}

func newNATSJetStreamL2FromKV(kv jetstream.KeyValue, logger *slog.Logger) *NATSJetStreamL2 {
	if logger == nil {
		logger = slog.Default()
	}
	c := &NATSJetStreamL2{
		kv:     kv,
		logger: logger,
		ch:     make(chan kvPutItem, defaultL2QueueSize),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	go c.run()
	return c
}

// Get performs a bounded-timeout lookup in JetStream KV. Fails open (miss) on any error.
func (c *NATSJetStreamL2) Get(ctx context.Context, hashedKey string) ([]byte, bool) {
	if c == nil || c.kv == nil || hashedKey == "" {
		return nil, false
	}
	gctx, cancel := context.WithTimeout(ctx, defaultL2GetTimeout)
	defer cancel()
	entry, err := c.kv.Get(gctx, hashedKey)
	if err != nil {
		if !errors.Is(err, jetstream.ErrKeyNotFound) {
			c.logger.Debug("l2 cache get failed; failing open", "err", err)
		}
		return nil, false
	}
	val := entry.Value()
	if len(val) == 0 {
		return nil, false
	}
	return val, true
}

// Set enqueues a non-blocking async Put into JetStream KV (drops if buffer is saturated).
func (c *NATSJetStreamL2) Set(hashedKey string, val []byte) {
	if c == nil || c.kv == nil || hashedKey == "" || len(val) == 0 {
		return
	}
	cp := make([]byte, len(val))
	copy(cp, val)
	select {
	case c.ch <- kvPutItem{key: hashedKey, val: cp}:
	default:
	}
}

func (c *NATSJetStreamL2) run() {
	defer close(c.doneCh)
	put := func(it kvPutItem) {
		ctx, cancel := context.WithTimeout(context.Background(), defaultL2PutTimeout)
		if _, err := c.kv.Put(ctx, it.key, it.val); err != nil {
			c.logger.Debug("l2 cache put failed", "err", err)
		}
		cancel()
	}
	for {
		select {
		case it := <-c.ch:
			put(it)
		case <-c.stopCh:
			for {
				select {
				case it := <-c.ch:
					put(it)
				default:
					return
				}
			}
		}
	}
}

// Close stops the async writer and drains pending writes cleanly.
func (c *NATSJetStreamL2) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		close(c.stopCh)
	})
	<-c.doneCh
}
