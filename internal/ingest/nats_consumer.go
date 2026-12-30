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
	"github.com/shedrachokonofua/delphi/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	NATSIngestStream        = "DELPHI_INGEST"
	NATSIngestDLQStream     = "DELPHI_INGEST_DLQ"
	NATSIngestSubjectPrefix = "delphi.ingest."
	NATSIngestDLQPrefix     = "delphi.dlq.ingest."
	NATSIngestDurable       = "delphi-ingest-worker"
	NATSIngestMaxDeliver    = 5
	NATSIngestAckWait       = 30 * time.Second
	NATSIngestMaxAckPending = 64

	// Producer headers (all optional, additive to the v1 contract).
	HeaderSource      = "Delphi-Source"      // <cluster>/<db>/<schema.table> (pg_delphi) or any producer id
	HeaderProducedAt  = "Delphi-Produced-At" // RFC3339Nano time the producer built the record (lag metric)
	HeaderTraceParent = "traceparent"        // W3C trace context; continued by the consumer span
)

// IngestMetrics is the optional metrics sink for JetStream consumers (implemented by *metrics.Registry).
type IngestMetrics interface {
	ObserveNATSIngest(stream, collection, source, op, outcome string, lag time.Duration)
	AddReconcileItems(collection, kind string, n int)
}

// NATSIngestMessage is the JetStream wire payload published on
// `delphi.ingest.<collection>.upsert` or `delphi.ingest.<collection>.delete`.
type NATSIngestMessage struct {
	Vector           []float32            `json:"vector,omitempty"`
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
// `delphi.dlq.ingest.<collection>` so operators can inspect and redrive it.
type DLQEnvelope struct {
	OriginalSubject string          `json:"original_subject"`
	Collection      string          `json:"collection"`
	Op              string          `json:"op"`
	ExternalID      string          `json:"external_id,omitempty"`
	Error           string          `json:"error"`
	Attempts        uint64          `json:"attempts"`
	FailedAt        time.Time       `json:"failed_at"`
	Payload         json.RawMessage `json:"payload"`
	// Source and TraceParent echo the producer's Delphi-Source / traceparent headers for triage.
	Source      string `json:"source,omitempty"`
	TraceParent string `json:"traceparent,omitempty"`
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

// ingestStatusRecorder is optionally implemented by ingestBackend to persist errors/DLQ counts.
type ingestStatusRecorder interface {
	RecordIngestError(ctx context.Context, collectionName, stream, op, source, errMsg string, isDLQ bool) error
	DecrementCollectionDLQ(ctx context.Context, collectionName string, n int64) error
}

type storeIngestBackend struct {
	store *db.Store
	svc   *Service
}

func (b storeIngestBackend) RecordIngestError(ctx context.Context, collectionName, stream, op, source, errMsg string, isDLQ bool) error {
	if b.store == nil {
		return nil
	}
	return b.store.RecordIngestError(ctx, collectionName, stream, op, source, errMsg, isDLQ)
}

func (b storeIngestBackend) DecrementCollectionDLQ(ctx context.Context, collectionName string, n int64) error {
	if b.store == nil {
		return nil
	}
	return b.store.DecrementCollectionDLQ(ctx, collectionName, n)
}

func (b storeIngestBackend) GetCollectionByName(ctx context.Context, name string) (*db.Collection, error) {
	return b.store.GetCollection(ctx, name)
}

func (b storeIngestBackend) UpsertRecord(ctx context.Context, col *db.Collection, in UpsertInput) (*UpsertOutput, error) {
	return b.svc.UpsertRecord(ctx, col, in)
}

// DeleteRecord on the JetStream path tombstones unseen records when the producer supplies a version,
// so a delete that overtakes its upsert (concurrent/redelivered consumption) still wins the fence.
func (b storeIngestBackend) DeleteRecord(ctx context.Context, col *db.Collection, externalID string, sourceEpoch *string, version *int64) (*UpsertOutput, error) {
	if version != nil {
		return b.svc.DeleteRecordTombstoning(ctx, col, externalID, sourceEpoch, *version)
	}
	return b.svc.DeleteRecord(ctx, col, externalID, sourceEpoch, version)
}

// NATSConsumer runs a durable JetStream pull consumer for `DELPHI_INGEST`,
// forwarding permanent/exhausted failures to `DELPHI_INGEST_DLQ`.
type NATSConsumer struct {
	nc          *nats.Conn
	backend     ingestBackend
	concurrency int
	logger      *slog.Logger
	// Metrics is optional; nil disables consumer metrics.
	Metrics IngestMetrics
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
	if !db.ValidCollectionName(collection) || (op != "upsert" && op != "delete") {
		return "", "", false
	}
	return collection, op, true
}

// errCollectionNotFound marks a missing target collection. It is retried with back-off (then DLQ'd after
// MaxDeliver) because collections may be created by delphi.control.* messages on a different stream,
// which carries no ordering guarantee relative to delphi.ingest.*.
var errCollectionNotFound = errors.New("collection not found")

// isPermanentIngestError returns true when retrying the exact same payload will never succeed.
func isPermanentIngestError(err error) bool {
	if errors.Is(err, errCollectionNotFound) {
		return false
	}
	return errors.Is(err, ErrBadRequest) ||
		errors.Is(err, ErrConflict) ||
		errors.Is(err, ErrMassDeleteStop) ||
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

// EnsureStreams idempotently creates/updates `DELPHI_INGEST` and `DELPHI_INGEST_DLQ`.
func (c *NATSConsumer) EnsureStreams(ctx context.Context) (jetstream.JetStream, jetstream.Stream, error) {
	js, err := jetstream.New(c.nc)
	if err != nil {
		return nil, nil, fmt.Errorf("init jetstream: %w", err)
	}
	ingestStream, err := ensureStream(ctx, js, ingestStreamConfig(), c.logger)
	if err != nil {
		return nil, nil, fmt.Errorf("ensure stream %s: %w", NATSIngestStream, err)
	}
	if _, err := ensureStream(ctx, js, dlqStreamConfig(), c.logger); err != nil {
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
		if errors.Is(err, db.ErrNotFound) {
			err = fmt.Errorf("%w: %q", errCollectionNotFound, collection)
		}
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
			Vector:           payload.Vector,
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
			// Producers on this path are at-least-once and may be reordered: honour the fenced reconcile floor.
			EnforceReconcileFloor: true,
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
	hdr := msg.Headers()
	source := hdr.Get(HeaderSource)

	collection, op, _ := parseIngestSubject(msg.Subject())
	ctx, span := startConsumerSpan(ctx, hdr, NATSIngestStream, msg.Subject(), collection, op, source, delivered)
	defer span.End()

	opCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()

	dec := c.processPayload(opCtx, msg.Subject(), msg.Data(), delivered)
	if dec.externalID != "" {
		span.SetAttributes(attribute.String("delphi.external_id", dec.externalID))
	}
	switch dec.outcome {
	case outcomeAck:
		if err := msg.Ack(); err != nil {
			c.logger.WarnContext(ctx, "delphi ingest ack failed", "subject", msg.Subject(), "err", err)
		}
		c.observe(NATSIngestStream, dec.collection, source, dec.op, "ack", producerLag(hdr, meta))
	case outcomeRetry:
		span.RecordError(dec.err)
		c.logger.WarnContext(ctx, "delphi ingest transient error; scheduling retry",
			"subject", msg.Subject(),
			"source", source,
			"external_id", dec.externalID,
			"attempt", delivered,
			"delay", dec.delay,
			"err", dec.err,
		)
		if rec, ok := c.backend.(ingestStatusRecorder); ok && dec.collection != "" && dec.collection != "unknown" && dec.err != nil {
			_ = rec.RecordIngestError(opCtx, dec.collection, NATSIngestStream, dec.op, source, dec.err.Error(), false)
		}
		if err := msg.NakWithDelay(dec.delay); err != nil {
			c.logger.WarnContext(ctx, "delphi ingest nak failed", "subject", msg.Subject(), "err", err)
		}
		c.observe(NATSIngestStream, dec.collection, source, dec.op, "retry", 0)
	case outcomeDLQ:
		span.RecordError(dec.err)
		span.SetStatus(codes.Error, "routed to DLQ")
		c.logger.ErrorContext(ctx, "delphi ingest message routed to DLQ",
			"subject", msg.Subject(),
			"source", source,
			"collection", dec.collection,
			"external_id", dec.externalID,
			"attempt", delivered,
			"err", dec.err,
		)
		if err := c.publishDLQ(opCtx, js, msg, dec, delivered, NATSIngestDLQPrefix); err != nil {
			// Never drop on DLQ publish failure: nak so JetStream retries forwarding to DLQ.
			c.logger.ErrorContext(ctx, "delphi ingest DLQ publish failed; nakking", "subject", msg.Subject(), "err", err)
			_ = msg.NakWithDelay(5 * time.Second)
			c.observe(NATSIngestStream, dec.collection, source, dec.op, "dlq_error", 0)
			return
		}
		if rec, ok := c.backend.(ingestStatusRecorder); ok && dec.collection != "" && dec.collection != "unknown" && dec.err != nil {
			_ = rec.RecordIngestError(opCtx, dec.collection, NATSIngestStream, dec.op, source, dec.err.Error(), true)
		}
		if err := msg.Term(); err != nil {
			c.logger.WarnContext(ctx, "delphi ingest term failed", "subject", msg.Subject(), "err", err)
		}
		c.observe(NATSIngestStream, dec.collection, source, dec.op, "dlq", 0)
	}
}

func (c *NATSConsumer) observe(stream, collection, source, op, outcome string, lag time.Duration) {
	if c.Metrics == nil {
		return
	}
	if collection == "" {
		collection = "unknown"
	}
	c.Metrics.ObserveNATSIngest(stream, collection, source, op, outcome, lag)
}

// startConsumerSpan continues the producer's W3C trace (traceparent header) with a CONSUMER span
// following OTel messaging semantic conventions.
func startConsumerSpan(ctx context.Context, hdr nats.Header, stream, subject, collection, op, source string, delivered uint64) (context.Context, trace.Span) {
	ctx = telemetry.ExtractNATSHeaders(ctx, hdr)
	name := "process " + stream
	if collection != "" {
		name = "process delphi.ingest." + collection + "." + op
	}
	attrs := []attribute.KeyValue{
		attribute.String("messaging.system", "nats"),
		attribute.String("messaging.operation.type", "process"),
		attribute.String("messaging.destination.name", subject),
		attribute.String("messaging.consumer.group.name", stream),
		attribute.Int64("messaging.nats.delivered", int64(delivered)),
		attribute.String("delphi.collection", collection),
		attribute.String("delphi.op", op),
	}
	if source != "" {
		attrs = append(attrs, attribute.String("delphi.source", source))
	}
	return telemetry.Tracer("delphi.ingest").Start(ctx, name,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attrs...),
	)
}

// producerLag measures producer-built-at (Delphi-Produced-At) to now, falling back to the JetStream
// stored timestamp. Returns 0 when unknown.
func producerLag(hdr nats.Header, meta *jetstream.MsgMetadata) time.Duration {
	if v := hdr.Get(HeaderProducedAt); v != "" {
		if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
			if d := time.Since(t); d > 0 {
				return d
			}
		}
	}
	if meta != nil && !meta.Timestamp.IsZero() {
		if d := time.Since(meta.Timestamp); d > 0 {
			return d
		}
	}
	return 0
}

func (c *NATSConsumer) publishDLQ(ctx context.Context, js jetstream.JetStream, msg jetstream.Msg, dec ingestDecision, attempts uint64, dlqPrefix string) error {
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
		Source:          msg.Headers().Get(HeaderSource),
		TraceParent:     msg.Headers().Get(HeaderTraceParent),
	}
	body, err := json.Marshal(env)
	if err != nil {
		return err
	}
	col := dec.collection
	if col == "" {
		col = "unknown"
	}
	out := nats.NewMsg(dlqPrefix + col)
	out.Data = body
	telemetry.InjectNATSHeaders(ctx, out.Header)
	if src := msg.Headers().Get(HeaderSource); src != "" {
		out.Header.Set(HeaderSource, src)
	}
	_, err = js.PublishMsg(ctx, out)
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

	filterSubject := "delphi.dlq.>"
	if collection != "" {
		filterSubject = "delphi.dlq.*." + collection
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
		_, _, ingestOK := parseIngestSubject(env.OriginalSubject)
		_, _, controlOK := parseControlSubject(env.OriginalSubject)
		if !ingestOK && !controlOK {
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
	if collection != "" && res.Redriven > 0 {
		if rec, ok := c.backend.(ingestStatusRecorder); ok {
			_ = rec.DecrementCollectionDLQ(ctx, collection, int64(res.Redriven))
		}
	}
	return res, nil
}
