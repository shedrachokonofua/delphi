package ingest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/shedrachokonofua/delphi/internal/db"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
)

// Collection control plane over JetStream (pg_delphi's `delphi.sync` / `unsync` / `reconcile`).
//
// Subjects: `delphi.control.<collection>.<op>` with op in {upsert, delete, reconcile}.
// Stream:   DELPHI_CONTROL (disjoint from DELPHI_INGEST), consumed by ONE serial durable consumer
//
//	(MaxAckPending=1) so reconcile open → pages → commit apply in producer commit order.
//
// AuthZ:    NATS subject permissions. A database's NATS user may publish only
//
//	`delphi.control.<its prefix>.>` (and `delphi.ingest.<its prefix>.>`). Delphi additionally
//	pins each collection to the first Delphi-Source that manages it (collections.managed_by),
//	requires the header on every control message, and never lets control messages change
//	egress, profiles, epochs or grants.
const (
	NATSControlStream        = "DELPHI_CONTROL"
	NATSControlSubjectPrefix = "delphi.control."
	NATSControlDLQPrefix     = "delphi.dlq.control."
	NATSControlDurable       = "delphi-control-worker"
	NATSControlMaxDeliver    = 5
	NATSControlAckWait       = 2 * time.Minute
)

// ControlCollectionUpsert creates a collection or merges field definitions into an existing one.
// Only description and field_schema are honoured on existing collections; existing fields not named here are kept.
// TextConfig, StorageClass, and FieldTermsFastupdate are safe initial-create hints honoured ONLY when creating
// a brand-new collection (never mutable on existing collections, and control messages can never touch egress,
// profiles, epochs, or grants).
type ControlCollectionUpsert struct {
	Collection           string                 `json:"collection,omitempty"`
	Op                   string                 `json:"op,omitempty"`
	Description          *string                `json:"description,omitempty"`
	FieldSchema          map[string]db.FieldDef `json:"field_schema,omitempty"`
	TextConfig           *string                `json:"text_config,omitempty"`
	StorageClass         *string                `json:"storage_class,omitempty"`
	FieldTermsFastupdate *bool                  `json:"field_terms_fastupdate,omitempty"`
}

// ValidateControlCreateHints validates initial-create hints using the same db validators as the HTTP API.
func ValidateControlCreateHints(m ControlCollectionUpsert) (textCfg, storageClass string, err error) {
	if m.TextConfig != nil {
		textCfg, err = db.ResolveTextConfig(*m.TextConfig)
		if err != nil {
			return "", "", fmt.Errorf("%w: %v", ErrBadRequest, err)
		}
	}
	if m.StorageClass != nil {
		storageClass, err = db.ResolveStorageClass(*m.StorageClass)
		if err != nil {
			return "", "", fmt.Errorf("%w: %v", ErrBadRequest, err)
		}
	}
	return textCfg, storageClass, nil
}

// ControlCollectionDelete drops a collection. `confirm` must equal the collection name; a collection
// that still holds live records additionally needs allow_mass_delete (the mass-delete guard).
type ControlCollectionDelete struct {
	Collection      string `json:"collection,omitempty"`
	Op              string `json:"op,omitempty"`
	Confirm         string `json:"confirm"`
	AllowMassDelete bool   `json:"allow_mass_delete,omitempty"`
}

// ControlReconcile carries one phase of a fenced reconcile session (see fenced.go).
type ControlReconcile struct {
	Collection      string              `json:"collection,omitempty"`
	Op              string              `json:"op,omitempty"`
	Phase           string              `json:"phase"` // open | page | commit
	SessionID       string              `json:"session_id"`
	FenceVersion    int64               `json:"fence_version,omitempty"`
	MaxDeletePct    int                 `json:"max_delete_pct,omitempty"`
	Force           bool                `json:"force,omitempty"`
	PageSeq         int                 `json:"page_seq,omitempty"`
	Records         []NATSIngestMessage `json:"records,omitempty"`
	ExpectedCount   int64               `json:"expected_count,omitempty"`
	AllowMassDelete bool                `json:"allow_mass_delete,omitempty"`
}

// parseControlSubject parses `delphi.control.<collection>.<op>`.
func parseControlSubject(subject string) (collection, op string, ok bool) {
	if !strings.HasPrefix(subject, NATSControlSubjectPrefix) {
		return "", "", false
	}
	rest := strings.TrimPrefix(subject, NATSControlSubjectPrefix)
	lastDot := strings.LastIndexByte(rest, '.')
	if lastDot <= 0 || lastDot == len(rest)-1 {
		return "", "", false
	}
	collection, op = rest[:lastDot], rest[lastDot+1:]
	if !db.ValidCollectionName(collection) {
		return "", "", false
	}
	switch op {
	case "upsert", "delete", "reconcile":
		return collection, op, true
	}
	return "", "", false
}

// ControlConsumer runs the serial DELPHI_CONTROL consumer.
type ControlConsumer struct {
	nc      *nats.Conn
	store   *db.Store
	svc     *Service
	logger  *slog.Logger
	Metrics IngestMetrics
}

func NewControlConsumer(nc *nats.Conn, store *db.Store, svc *Service, logger *slog.Logger) *ControlConsumer {
	if logger == nil {
		logger = slog.Default()
	}
	return &ControlConsumer{nc: nc, store: store, svc: svc, logger: logger}
}

// EnsureStream idempotently creates DELPHI_CONTROL (the DLQ is shared with ingest: DELPHI_INGEST_DLQ).
func (c *ControlConsumer) EnsureStream(ctx context.Context) (jetstream.JetStream, jetstream.Stream, error) {
	js, err := jetstream.New(c.nc)
	if err != nil {
		return nil, nil, fmt.Errorf("init jetstream: %w", err)
	}
	stream, err := ensureStream(ctx, js, controlStreamConfig(), c.logger)
	if err != nil {
		return nil, nil, fmt.Errorf("ensure stream %s: %w", NATSControlStream, err)
	}
	return js, stream, nil
}

// Run blocks until ctx is canceled.
func (c *ControlConsumer) Run(ctx context.Context) {
	if c == nil || c.nc == nil {
		return
	}
	backoff := time.Second
	for ctx.Err() == nil {
		err := c.runOnce(ctx)
		if err == nil || ctx.Err() != nil {
			return
		}
		c.logger.Warn("delphi nats control consumer restarting", "err", err, "backoff", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

func (c *ControlConsumer) runOnce(ctx context.Context) error {
	if _, _, err := (&NATSConsumer{nc: c.nc, logger: c.logger}).EnsureStreams(ctx); err != nil { // shared DLQ stream
		return err
	}
	js, stream, err := c.EnsureStream(ctx)
	if err != nil {
		return err
	}
	cons, err := stream.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{
		Durable:       NATSControlDurable,
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		AckWait:       NATSControlAckWait,
		MaxDeliver:    NATSControlMaxDeliver,
		MaxAckPending: 1, // strict order across all Delphi replicas
	})
	if err != nil {
		return fmt.Errorf("ensure consumer %s: %w", NATSControlDurable, err)
	}
	c.logger.Info("delphi jetstream control consumer started", "stream", NATSControlStream, "durable", NATSControlDurable)
	for ctx.Err() == nil {
		batch, err := cons.Fetch(1, jetstream.FetchMaxWait(5*time.Second))
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				continue
			}
			return fmt.Errorf("fetch: %w", err)
		}
		for msg := range batch.Messages() {
			c.handle(ctx, js, msg)
		}
		if err := batch.Error(); err != nil && !errors.Is(err, nats.ErrTimeout) && !errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("batch error: %w", err)
		}
	}
	return nil
}

func (c *ControlConsumer) handle(ctx context.Context, js jetstream.JetStream, msg jetstream.Msg) {
	meta, _ := msg.Metadata()
	var delivered uint64 = 1
	if meta != nil && meta.NumDelivered > 0 {
		delivered = meta.NumDelivered
	}
	hdr := msg.Headers()
	source := hdr.Get(HeaderSource)
	collection, op, _ := parseControlSubject(msg.Subject())
	ctx, span := startConsumerSpan(ctx, hdr, NATSControlStream, msg.Subject(), collection, op, source, delivered)
	defer span.End()

	opCtx, cancel := context.WithTimeout(ctx, NATSControlAckWait-10*time.Second)
	defer cancel()

	phase, err := c.process(opCtx, msg.Subject(), msg.Data(), source)
	if phase != "" {
		span.SetAttributes(attribute.String("delphi.reconcile.phase", phase))
	}
	obs := func(outcome string) {
		if c.Metrics != nil {
			o := op
			if phase != "" {
				o = op + "." + phase
			}
			c.Metrics.ObserveNATSIngest(NATSControlStream, orUnknown(collection), source, o, outcome, 0)
		}
	}
	if err == nil {
		_ = msg.Ack()
		obs("ack")
		return
	}
	span.RecordError(err)
	if !isPermanentIngestError(err) && delivered < NATSControlMaxDeliver {
		delay := retryDelay(delivered)
		c.logger.WarnContext(ctx, "delphi control transient error; scheduling retry", "subject", msg.Subject(), "source", source, "attempt", delivered, "delay", delay, "err", err)
		if c.store != nil && collection != "" {
			if rerr := c.store.RecordIngestError(opCtx, collection, NATSControlStream, op, source, err.Error(), false); rerr != nil {
				c.logger.WarnContext(ctx, "record control error failed", "collection", collection, "err", rerr)
			}
		}
		_ = msg.NakWithDelay(delay)
		obs("retry")
		return
	}
	span.SetStatus(codes.Error, "routed to DLQ")
	c.logger.ErrorContext(ctx, "delphi control message routed to DLQ", "subject", msg.Subject(), "source", source, "attempt", delivered, "err", err)
	dec := ingestDecision{outcome: outcomeDLQ, collection: orUnknown(collection), op: op, err: err}
	if perr := (&NATSConsumer{}).publishDLQ(opCtx, js, msg, dec, delivered, NATSControlDLQPrefix); perr != nil {
		c.logger.ErrorContext(ctx, "delphi control DLQ publish failed; nakking", "err", perr)
		_ = msg.NakWithDelay(5 * time.Second)
		obs("dlq_error")
		return
	}
	if c.store != nil && collection != "" {
		if rerr := c.store.RecordIngestError(opCtx, collection, NATSControlStream, op, source, err.Error(), true); rerr != nil {
			c.logger.WarnContext(ctx, "record control DLQ status failed", "collection", collection, "err", rerr)
		}
	}
	_ = msg.Term()
	obs("dlq")
}

func orUnknown(s string) string {
	if s == "" {
		return "unknown"
	}
	return s
}

// process applies one control message. Exported behaviour is covered by internal/e2e.
func (c *ControlConsumer) process(ctx context.Context, subject string, data []byte, source string) (phase string, err error) {
	collection, op, ok := parseControlSubject(subject)
	if !ok {
		return "", fmt.Errorf("%w: unexpected control subject %q", ErrBadRequest, subject)
	}
	if source == "" {
		return "", fmt.Errorf("%w: control messages require a %s header", ErrBadRequest, HeaderSource)
	}
	switch op {
	case "upsert":
		var m ControlCollectionUpsert
		if err := json.Unmarshal(data, &m); err != nil {
			return "", fmt.Errorf("%w: invalid json: %v", ErrBadRequest, err)
		}
		if m.Collection != "" && m.Collection != collection {
			return "", fmt.Errorf("%w: payload collection %q does not match subject", ErrBadRequest, m.Collection)
		}
		return "", c.upsertCollection(ctx, collection, source, m)
	case "delete":
		var m ControlCollectionDelete
		if err := json.Unmarshal(data, &m); err != nil {
			return "", fmt.Errorf("%w: invalid json: %v", ErrBadRequest, err)
		}
		return "", c.deleteCollection(ctx, collection, source, m)
	case "reconcile":
		var m ControlReconcile
		if err := json.Unmarshal(data, &m); err != nil {
			return "", fmt.Errorf("%w: invalid json: %v", ErrBadRequest, err)
		}
		return m.Phase, c.reconcile(ctx, collection, source, m, data)
	}
	return "", fmt.Errorf("%w: unsupported control op %q", ErrBadRequest, op)
}

// claimCollection pins managed_by to source (first claim wins) and returns ErrConflict when another
// source already manages the collection.
func (c *ControlConsumer) claimCollection(ctx context.Context, name, source string) error {
	var managedBy *string
	err := c.store.Pool.QueryRow(ctx, `
		UPDATE collections SET managed_by = COALESCE(managed_by, $2)
		WHERE name = $1 RETURNING managed_by`, name, source).Scan(&managedBy)
	if errors.Is(err, pgx.ErrNoRows) {
		return db.ErrNotFound
	}
	if err != nil {
		return err
	}
	if managedBy == nil || *managedBy != source {
		owner := ""
		if managedBy != nil {
			owner = *managedBy
		}
		return fmt.Errorf("%w: collection %q is managed by %q, not %q", ErrConflict, name, owner, source)
	}
	return nil
}

func (c *ControlConsumer) upsertCollection(ctx context.Context, name, source string, m ControlCollectionUpsert) error {
	existing, err := c.store.GetCollection(ctx, name)
	if err != nil && !errors.Is(err, db.ErrNotFound) {
		return err
	}
	if existing != nil {
		if err := c.claimCollection(ctx, name, source); err != nil {
			return err
		}
		schema := make(map[string]db.FieldDef, len(existing.FieldSchema)+len(m.FieldSchema))
		for k, v := range existing.FieldSchema {
			schema[k] = v
		}
		changed := false
		for k, v := range m.FieldSchema {
			if cur, ok := schema[k]; !ok || !sameFieldDef(cur, v) {
				// Keep an operator-assigned physical slot when the producer does not name one.
				if ok && v.Slot == "" {
					v.Slot = cur.Slot
				}
				schema[k] = v
				changed = true
			}
		}
		desc := existing.Description
		if m.Description != nil && *m.Description != desc {
			desc = *m.Description
			changed = true
		}
		if !changed {
			return nil
		}
		_, err := c.store.UpsertCollection(ctx, db.UpsertCollectionParams{
			Name:             name,
			TrustDomain:      existing.TrustDomain,
			Description:      desc,
			ValidTimeDefault: existing.ValidTimeDefault,
			SourceEpoch:      existing.SourceEpoch,
			FieldSchema:      schema,
			Profiles:         existing.Profiles,
		})
		return err
	}
	textCfg, storageClass, err := ValidateControlCreateHints(m)
	if err != nil {
		return err
	}
	desc := ""
	if m.Description != nil {
		desc = *m.Description
	}
	if _, err := c.store.UpsertCollection(ctx, db.UpsertCollectionParams{
		Name:                 name,
		Description:          desc,
		FieldSchema:          m.FieldSchema,
		TextConfig:           textCfg,
		StorageClass:         storageClass,
		FieldTermsFastupdate: m.FieldTermsFastupdate,
	}); err != nil {
		if errors.Is(err, db.ErrBadRequest) || strings.Contains(err.Error(), "invalid collection name") {
			return fmt.Errorf("%w: %v", ErrBadRequest, err)
		}
		return err
	}
	return c.claimCollection(ctx, name, source)
}

func sameFieldDef(a, b db.FieldDef) bool {
	ja, _ := json.Marshal(a)
	jb, _ := json.Marshal(b)
	return string(ja) == string(jb)
}

func (c *ControlConsumer) deleteCollection(ctx context.Context, name, source string, m ControlCollectionDelete) error {
	if m.Confirm != name {
		return fmt.Errorf("%w: delete requires confirm=%q", ErrBadRequest, name)
	}
	col, err := c.store.GetCollection(ctx, name)
	if errors.Is(err, db.ErrNotFound) {
		return nil // already gone: idempotent
	}
	if err != nil {
		return err
	}
	var managedBy *string
	if err := c.store.Pool.QueryRow(ctx, `SELECT managed_by FROM collections WHERE id = $1`, col.ID).Scan(&managedBy); err != nil {
		return err
	}
	if managedBy == nil || *managedBy != source {
		return fmt.Errorf("%w: collection %q is not managed by %q; delete it through the admin API", ErrConflict, name, source)
	}
	var live int64
	if err := c.store.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s WHERE NOT deleted`, col.RecordsTable())).Scan(&live); err != nil {
		return err
	}
	if live > 0 && !m.AllowMassDelete {
		return fmt.Errorf("%w: collection %q still has %d live records; resend with allow_mass_delete", ErrMassDeleteStop, name, live)
	}
	if err := c.store.DeleteCollection(ctx, name); err != nil && !errors.Is(err, db.ErrNotFound) {
		return err
	}
	return nil
}

func (c *ControlConsumer) reconcile(ctx context.Context, name, source string, m ControlReconcile, raw []byte) error {
	sid, err := uuid.Parse(m.SessionID)
	if err != nil {
		return fmt.Errorf("%w: invalid session_id", ErrBadRequest)
	}
	col, err := c.store.GetCollection(ctx, name)
	if errors.Is(err, db.ErrNotFound) {
		return fmt.Errorf("%w: %q", errCollectionNotFound, name)
	}
	if err != nil {
		return err
	}
	if err := c.claimCollection(ctx, name, source); err != nil {
		return err
	}
	switch m.Phase {
	case "open":
		return c.svc.OpenFencedReconcile(ctx, col, FencedReconcileOpen{
			SessionID: sid, FenceVersion: m.FenceVersion, MaxDeletePct: m.MaxDeletePct, Force: m.Force, Source: source,
		})
	case "page":
		inputs := make([]UpsertInput, 0, len(m.Records))
		for i, r := range m.Records {
			if r.Op != "" && r.Op != "upsert" {
				return fmt.Errorf("%w: page entry %d op %q (pages carry upserts only)", ErrBadRequest, i, r.Op)
			}
			if r.Collection != "" && r.Collection != name {
				return fmt.Errorf("%w: page entry %d collection %q", ErrBadRequest, i, r.Collection)
			}
			inputs = append(inputs, UpsertInput{
				ExternalID: r.ExternalID, ParentExternalID: r.ParentExternalID, SourceEpoch: r.SourceEpoch,
				Version: r.Version, ContentHash: r.ContentHash, MetaHash: r.MetaHash,
				ValidFrom: r.ValidFrom, ValidUntil: r.ValidUntil, Title: r.Title, Text: r.Text,
				Fields: r.Fields, Tags: r.Tags, Chunks: r.Chunks, Links: r.Links, Media: r.Media,
				Chunking: r.Chunking, SkipEmbedding: r.SkipEmbedding,
			})
		}
		sum := sha256.Sum256(raw)
		res, err := c.svc.ApplyFencedReconcilePage(ctx, col, sid, m.PageSeq, hex.EncodeToString(sum[:]), inputs)
		if err != nil {
			return err
		}
		if c.Metrics != nil && !res.Replayed {
			c.Metrics.AddReconcileItems(name, "checked", res.Checked)
			c.Metrics.AddReconcileItems(name, "repaired", res.Repaired)
			c.Metrics.AddReconcileItems(name, "confirmed", res.Confirmed)
		}
		return nil
	case "commit":
		res, err := c.svc.CommitFencedReconcile(ctx, col, sid, m.ExpectedCount, m.AllowMassDelete)
		if err != nil {
			return err
		}
		if res.Committed {
			c.logger.InfoContext(ctx, "delphi fenced reconcile committed", "collection", name, "source", source,
				"session_id", sid, "received", res.Received, "orphaned", res.Orphaned, "floor", res.Floor)
			if c.Metrics != nil {
				c.Metrics.AddReconcileItems(name, "orphaned", res.Orphaned)
			}
		}
		return nil
	}
	return fmt.Errorf("%w: unknown reconcile phase %q", ErrBadRequest, m.Phase)
}
