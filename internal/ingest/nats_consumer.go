package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/shedrachokonofua/delphi/internal/db"
)

const (
	NATSIngestStream        = "DELPHI_INGEST"
	NATSIngestDLQStream     = "DELPHI_INGEST_DLQ"
	NATSIngestSubjectPrefix = "delphi.ingest."
	NATSIngestDLQPrefix     = "delphi.ingest.dlq."
	NATSIngestDurable       = "delphi-ingest-worker"
	NATSIngestMaxDeliver    = 5
	NATSIngestAckWait       = 30 * time.Second
	NATSIngestMaxAckPending = 64
)

// NATSIngestMessage is the JetStream wire payload published on
// `delphi.ingest.<collection>.upsert` or `delphi.ingest.<collection>.delete`.
type NATSIngestMessage struct {
	Collection       string               `json:"collection,omitempty"`
	Op               string               `json:"op,omitempty"`
	ExternalID       string               `json:"external_id"`
	ParentExternalID *string              `json:"parent_external_id,omitempty"`
	SourceEpoch      string               `json:"source_epoch,omitempty"`
	Version          int64                `json:"version"`
	ContentHash      string               `json:"content_hash,omitempty"`
	MetaHash         string               `json:"meta_hash,omitempty"`
	ValidFrom        *time.Time           `json:"valid_from,omitempty"`
	ValidUntil       *time.Time           `json:"valid_until,omitempty"`
	Title            *string              `json:"title,omitempty"`
	Text             *string              `json:"text,omitempty"`
	Fields           map[string]string    `json:"fields,omitempty"`
	Tags             []string             `json:"tags,omitempty"`
	Chunks           []ExplicitChunkInput `json:"chunks,omitempty"`
	Links            []LinkInput          `json:"links,omitempty"`
	Media            []MediaInput         `json:"media,omitempty"`
	Chunking         string               `json:"chunking,omitempty"`
	SkipEmbedding    bool                 `json:"skip_embedding,omitempty"`
}

// DLQEnvelope wraps an unprocessable or retry-exhausted ingest message on
// `delphi.ingest.dlq.<collection>` so operators can inspect and redrive it.
type DLQEnvelope struct {
	OriginalSubject string          `json:"original_subject"`
	Collection      string          `json:"collection"`
	Op              string          `json:"op"`
	ExternalID      string          `json:"external_id,omitempty"`
	Error           string          `json:"error"`
	Attempts        uint64          `json:"attempts"`
	FailedAt        time.Time       `json:"failed_at"`
	Payload         json.RawMessage `json:"payload"`
}

// DLQRedriveResult summarizes one `POST /v1/admin/ingest/dlq/redrive` call.
type DLQRedriveResult struct {
	Redriven  int `json:"redriven"`
	Skipped   int `json:"skipped"`
	Remaining int `json:"remaining"`
}

// ingestBackend abstracts Store + Service for unit testing without Postgres.
type ingestBackend interface {
	GetCollectionByName(ctx context.Context, name string) (*db.Collection, error)
	UpsertRecord(ctx context.Context, col *db.Collection, in UpsertInput) (*UpsertOutput, error)
	DeleteRecord(ctx context.Context, col *db.Collection, externalID string, sourceEpoch *string, version *int64) (*UpsertOutput, error)
}

type storeIngestBackend struct {
	store *db.Store
	svc   *Service
}

func (b storeIngestBackend) GetCollectionByName(ctx context.Context, name string) (*db.Collection, error) {
	return b.store.GetCollection(ctx, name)
}

func (b storeIngestBackend) UpsertRecord(ctx context.Context, col *db.Collection, in UpsertInput) (*UpsertOutput, error) {
	return b.svc.UpsertRecord(ctx, col, in)
}

func (b storeIngestBackend) DeleteRecord(ctx context.Context, col *db.Collection, externalID string, sourceEpoch *string, version *int64) (*UpsertOutput, error) {
	return b.svc.DeleteRecord(ctx, col, externalID, sourceEpoch, version)
}

// NATSConsumer runs a durable JetStream pull consumer for `DELPHI_INGEST`,
// forwarding permanent/exhausted failures to `DELPHI_INGEST_DLQ`.
type NATSConsumer struct {
	nc          *nats.Conn
	backend     ingestBackend
	concurrency int
	logger      *slog.Logger
}

func NewNATSConsumer(nc *nats.Conn, store *db.Store, svc *Service, concurrency int, logger *slog.Logger) *NATSConsumer {
	if concurrency <= 0 {
		concurrency = 8
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &NATSConsumer{
		nc:          nc,
		backend:     storeIngestBackend{store: store, svc: svc},
		concurrency: concurrency,
		logger:      logger,
	}
}

// parseIngestSubject parses `delphi.ingest.<collection>.<op>` (excluding `delphi.ingest.dlq.>`).
func parseIngestSubject(subject string) (collection, op string, ok bool) {
	if !strings.HasPrefix(subject, NATSIngestSubjectPrefix) || strings.HasPrefix(subject, NATSIngestDLQPrefix) {
		return "", "", false
	}
	rest := strings.TrimPrefix(subject, NATSIngestSubjectPrefix)
	lastDot := strings.LastIndexByte(rest, '.')
	if lastDot <= 0 || lastDot == len(rest)-1 {
		return "", "", false
	}
	collection = rest[:lastDot]
	op = rest[lastDot+1:]
	if op != "upsert" && op != "delete" {
		return "", "", false
	}
	return collection, op, true
}

// isPermanentIngestError returns true when retrying the exact same payload will never succeed.
func isPermanentIngestError(err error) bool {
	return errors.Is(err, ErrBadRequest) ||
		errors.Is(err, ErrConflict) ||
		errors.Is(err, db.ErrNotFound) ||
		errors.Is(err, db.ErrBadRequest)
}

func retryDelay(attempt uint64) time.Duration {
	if attempt <= 1 {
		return 1 * time.Second
	}
	shift := attempt - 1
	if shift > 3 {
		shift = 3
	}
	delay := time.Second << (2 * shift) // 1s, 4s, 16s, 64s -> capped at 60s
	if delay > 60*time.Second {
		return 60 * time.Second
	}
	return delay
}

func ensureStreamWithFallback(ctx context.Context, js jetstream.JetStream, cfg jetstream.StreamConfig) (jetstream.Stream, error) {
	cfg.Replicas = 3
	stream, err := js.CreateOrUpdateStream(ctx, cfg)
	if err == nil {
		return stream, nil
	}
	// Single-node / dev clusters cannot satisfy Replicas=3.
	cfg.Replicas = 1
	return js.CreateOrUpdateStream(ctx, cfg)
}

// EnsureStreams idempotently creates/updates `DELPHI_INGEST` and `DELPHI_INGEST_DLQ`.
func (c *NATSConsumer) EnsureStreams(ctx context.Context) (jetstream.JetStream, jetstream.Stream, error) {
	js, err := jetstream.New(c.nc)
	if err != nil {
		return nil, nil, fmt.Errorf("init jetstream: %w", err)
	}
	ingestStream, err := ensureStreamWithFallback(ctx, js, jetstream.StreamConfig{
		Name:        NATSIngestStream,
		Description: "Event-driven Delphi record ingest (upsert/delete)",
		Subjects: []string{
			"delphi.ingest.*.upsert",
			"delphi.ingest.*.delete",
			"delphi.ingest.*.*.upsert",
			"delphi.ingest.*.*.delete",
		},
		Storage:    jetstream.FileStorage,
		Retention:  jetstream.LimitsPolicy,
		MaxAge:     7 * 24 * time.Hour,
		MaxBytes:   256 * 1024 * 1024,
		Duplicates: 10 * time.Minute,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("ensure stream %s: %w", NATSIngestStream, err)
	}
	if _, err := ensureStreamWithFallback(ctx, js, jetstream.StreamConfig{
		Name:        NATSIngestDLQStream,
		Description: "Dead-letter queue for failed Delphi ingest messages",
		Subjects:    []string{NATSIngestDLQPrefix + ">"},
		Storage:     jetstream.FileStorage,
		Retention:   jetstream.LimitsPolicy,
		MaxAge:      30 * 24 * time.Hour,
		MaxBytes:    128 * 1024 * 1024,
	}); err != nil {
		return nil, nil, fmt.Errorf("ensure stream %s: %w", NATSIngestDLQStream, err)
	}
	return js, ingestStream, nil
}

// Run blocks until ctx is canceled, consuming `DELPHI_INGEST` with bounded concurrency.
func (c *NATSConsumer) Run(ctx context.Context) {
	if c == nil || c.nc == nil {
		return
	}
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		if err := c.runOnce(ctx); err != nil && ctx.Err() == nil {
			c.logger.Warn("delphi nats ingest consumer restarting", "err", err, "backoff", backoff)
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			if backoff < 30*time.Second {
				backoff *= 2
				if backoff > 30*time.Second {
					backoff = 30 * time.Second
				}
			}
			continue
		}
		return
	}
}

func (c *NATSConsumer) runOnce(ctx context.Context) error {
	js, stream, err := c.EnsureStreams(ctx)
	if err != nil {
		return err
	}
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       NATSIngestDurable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		AckWait:       NATSIngestAckWait,
		MaxDeliver:    NATSIngestMaxDeliver,
		MaxAckPending: NATSIngestMaxAckPending,
	})
	if err != nil {
		return fmt.Errorf("ensure consumer %s: %w", NATSIngestDurable, err)
	}

	c.logger.Info("delphi jetstream ingest consumer started",
		"stream", NATSIngestStream,
		"durable", NATSIngestDurable,
		"concurrency", c.concurrency,
	)

	sem := make(chan struct{}, c.concurrency)
	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		if ctx.Err() != nil {
			return nil
		}
		batch, err := cons.Fetch(c.concurrency, jetstream.FetchMaxWait(5*time.Second))
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				if ctx.Err() != nil {
					return nil
				}
				continue
			}
			return fmt.Errorf("fetch batch: %w", err)
		}
		for msg := range batch.Messages() {
			sem <- struct{}{}
			wg.Add(1)
			go func(m jetstream.Msg) {
				defer func() {
					<-sem
					wg.Done()
				}()
				c.handleJetStreamMsg(ctx, js, m)
			}(msg)
		}
		if err := batch.Error(); err != nil && !errors.Is(err, nats.ErrTimeout) && !errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("batch error: %w", err)
		}
	}
}

type ingestOutcome int

const (
	outcomeAck ingestOutcome = iota
	outcomeRetry
	outcomeDLQ
)

type ingestDecision struct {
	outcome    ingestOutcome
	collection string
	op         string
	externalID string
	err        error
	delay      time.Duration
}

func (c *NATSConsumer) processPayload(ctx context.Context, subject string, data []byte, delivered uint64) ingestDecision {
	collection, op, ok := parseIngestSubject(subject)
	if !ok {
		return ingestDecision{
			outcome:    outcomeDLQ,
			collection: "unknown",
			op:         "unknown",
			err:        fmt.Errorf("%w: unexpected subject %q", ErrBadRequest, subject),
		}
	}

	var payload NATSIngestMessage
	if err := json.Unmarshal(data, &payload); err != nil {
		return ingestDecision{
			outcome:    outcomeDLQ,
			collection: collection,
			op:         op,
			err:        fmt.Errorf("%w: invalid json: %v", ErrBadRequest, err),
		}
	}
	if payload.Collection != "" && payload.Collection != collection {
		return ingestDecision{
			outcome:    outcomeDLQ,
			collection: collection,
			op:         op,
			externalID: payload.ExternalID,
			err:        fmt.Errorf("%w: payload collection %q does not match subject %q", ErrBadRequest, payload.Collection, collection),
		}
	}
	if payload.Op != "" && payload.Op != op {
		return ingestDecision{
			outcome:    outcomeDLQ,
			collection: collection,
			op:         op,
			externalID: payload.ExternalID,
			err:        fmt.Errorf("%w: payload op %q does not match subject %q", ErrBadRequest, payload.Op, op),
		}
	}
	if payload.ExternalID == "" {
		return ingestDecision{
			outcome:    outcomeDLQ,
			collection: collection,
			op:         op,
			err:        fmt.Errorf("%w: external_id required", ErrBadRequest),
		}
	}

	col, err := c.backend.GetCollectionByName(ctx, collection)
	if err != nil {
		return c.classifyError(collection, op, payload.ExternalID, err, delivered)
	}

	switch op {
	case "upsert":
		epoch := payload.SourceEpoch
		if epoch == "" || epoch == "*" {
			epoch = col.SourceEpoch
		}
		_, err = c.backend.UpsertRecord(ctx, col, UpsertInput{
			ExternalID:       payload.ExternalID,
			ParentExternalID: payload.ParentExternalID,
			SourceEpoch:      epoch,
			Version:          payload.Version,
			ContentHash:      payload.ContentHash,
			MetaHash:         payload.MetaHash,
			ValidFrom:        payload.ValidFrom,
			ValidUntil:       payload.ValidUntil,
			Title:            payload.Title,
			Text:             payload.Text,
			Fields:           payload.Fields,
			Tags:             payload.Tags,
			Chunks:           payload.Chunks,
			Links:            payload.Links,
			Media:            payload.Media,
			Chunking:         payload.Chunking,
			SkipEmbedding:    payload.SkipEmbedding,
		})
		if err != nil {
			return c.classifyError(collection, op, payload.ExternalID, err, delivered)
		}
		return ingestDecision{outcome: outcomeAck, collection: collection, op: op, externalID: payload.ExternalID}

	case "delete":
		var epochPtr *string
		if payload.SourceEpoch != "" && payload.SourceEpoch != "*" {
			e := payload.SourceEpoch
			epochPtr = &e
		}
		var verPtr *int64
		if payload.Version > 0 {
			v := payload.Version
			verPtr = &v
		}
		_, err = c.backend.DeleteRecord(ctx, col, payload.ExternalID, epochPtr, verPtr)
		// Deleting an already-absent record is idempotent.
		if err != nil && !errors.Is(err, ErrNotFound) {
			return c.classifyError(collection, op, payload.ExternalID, err, delivered)
		}
		return ingestDecision{outcome: outcomeAck, collection: collection, op: op, externalID: payload.ExternalID}

	default:
		return ingestDecision{
			outcome:    outcomeDLQ,
			collection: collection,
			op:         op,
			externalID: payload.ExternalID,
			err:        fmt.Errorf("%w: unsupported op %q", ErrBadRequest, op),
		}
	}
}

func (c *NATSConsumer) classifyError(collection, op, externalID string, err error, delivered uint64) ingestDecision {
	if isPermanentIngestError(err) || delivered >= NATSIngestMaxDeliver {
		return ingestDecision{
			outcome:    outcomeDLQ,
			collection: collection,
			op:         op,
			externalID: externalID,
			err:        err,
		}
	}
	return ingestDecision{
		outcome:    outcomeRetry,
		collection: collection,
		op:         op,
		externalID: externalID,
		err:        err,
		delay:      retryDelay(delivered),
	}
}

func (c *NATSConsumer) handleJetStreamMsg(ctx context.Context, js jetstream.JetStream, msg jetstream.Msg) {
	meta, _ := msg.Metadata()
	var delivered uint64 = 1
	if meta != nil && meta.NumDelivered > 0 {
		delivered = meta.NumDelivered
	}

	opCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()

	dec := c.processPayload(opCtx, msg.Subject(), msg.Data(), delivered)
	switch dec.outcome {
	case outcomeAck:
		if err := msg.Ack(); err != nil {
			c.logger.Warn("delphi ingest ack failed", "subject", msg.Subject(), "err", err)
		}
	case outcomeRetry:
		c.logger.Warn("delphi ingest transient error; scheduling retry",
			"subject", msg.Subject(),
			"external_id", dec.externalID,
			"attempt", delivered,
			"delay", dec.delay,
			"err", dec.err,
		)
		if err := msg.NakWithDelay(dec.delay); err != nil {
			c.logger.Warn("delphi ingest nak failed", "subject", msg.Subject(), "err", err)
		}
	case outcomeDLQ:
		c.logger.Error("delphi ingest message routed to DLQ",
			"subject", msg.Subject(),
			"collection", dec.collection,
			"external_id", dec.externalID,
			"attempt", delivered,
			"err", dec.err,
		)
		if err := c.publishDLQ(opCtx, js, msg, dec, delivered); err != nil {
			// Never drop on DLQ publish failure: nak so JetStream retries forwarding to DLQ.
			c.logger.Error("delphi ingest DLQ publish failed; nakking", "subject", msg.Subject(), "err", err)
			_ = msg.NakWithDelay(5 * time.Second)
			return
		}
		if err := msg.Term(); err != nil {
			c.logger.Warn("delphi ingest term failed", "subject", msg.Subject(), "err", err)
		}
	}
}

func (c *NATSConsumer) publishDLQ(ctx context.Context, js jetstream.JetStream, msg jetstream.Msg, dec ingestDecision, attempts uint64) error {
	rawPayload := json.RawMessage(msg.Data())
	if !json.Valid(rawPayload) {
		quoted, _ := json.Marshal(string(msg.Data()))
		rawPayload = quoted
	}
	env := DLQEnvelope{
		OriginalSubject: msg.Subject(),
		Collection:      dec.collection,
		Op:              dec.op,
		ExternalID:      dec.externalID,
		Error:           dec.err.Error(),
		Attempts:        attempts,
		FailedAt:        time.Now().UTC(),
		Payload:         rawPayload,
	}
	body, err := json.Marshal(env)
	if err != nil {
		return err
	}
	col := dec.collection
	if col == "" {
		col = "unknown"
	}
	_, err = js.Publish(ctx, NATSIngestDLQPrefix+col, body)
	return err
}

// RedriveDLQ republishes up to `limit` messages from `DELPHI_INGEST_DLQ` back to
// `DELPHI_INGEST` and removes each message from the DLQ only after `PubAck`.
func (c *NATSConsumer) RedriveDLQ(ctx context.Context, collection string, limit int) (*DLQRedriveResult, error) {
	if c == nil || c.nc == nil {
		return nil, fmt.Errorf("%w: NATS JetStream is not configured", ErrBadRequest)
	}
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	js, err := jetstream.New(c.nc)
	if err != nil {
		return nil, err
	}
	dlqStream, err := js.Stream(ctx, NATSIngestDLQStream)
	if err != nil {
		return nil, fmt.Errorf("open DLQ stream: %w", err)
	}
	info, err := dlqStream.Info(ctx)
	if err != nil {
		return nil, err
	}
	res := &DLQRedriveResult{}
	if info.State.Msgs == 0 {
		return res, nil
	}

	filterSubject := NATSIngestDLQPrefix + ">"
	if collection != "" {
		filterSubject = NATSIngestDLQPrefix + collection
	}

	seq := info.State.FirstSeq
	lastSeq := info.State.LastSeq
	for seq <= lastSeq && res.Redriven < limit {
		raw, err := dlqStream.GetMsg(ctx, seq, jetstream.WithGetMsgSubject(filterSubject))
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				break
			}
			return res, err
		}
		seq = raw.Sequence + 1

		var env DLQEnvelope
		if err := json.Unmarshal(raw.Data, &env); err != nil || env.OriginalSubject == "" {
			res.Skipped++
			continue
		}
		if _, _, ok := parseIngestSubject(env.OriginalSubject); !ok {
			res.Skipped++
			continue
		}
		if _, err := js.Publish(
			ctx,
			env.OriginalSubject,
			env.Payload,
			jetstream.WithMsgID("redrive-"+uuid.NewString()),
		); err != nil {
			return res, fmt.Errorf("republish seq %d to %s: %w", raw.Sequence, env.OriginalSubject, err)
		}
		if err := dlqStream.DeleteMsg(ctx, raw.Sequence); err != nil {
			return res, fmt.Errorf("delete redriven DLQ seq %d: %w", raw.Sequence, err)
		}
		res.Redriven++
	}

	if updated, err := dlqStream.Info(ctx); err == nil {
		res.Remaining = int(updated.State.Msgs)
	}
	return res, nil
}
