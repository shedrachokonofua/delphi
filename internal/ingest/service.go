package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	pgvector "github.com/pgvector/pgvector-go"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/events"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/fuzzy"
	"github.com/shedrachokonofua/delphi/internal/media"
)

var (
	ErrConflict       = errors.New("conflict")
	ErrBadRequest     = errors.New("bad request")
	ErrNotFound       = errors.New("not found")
	ErrMassDeleteStop = errors.New("mass delete guard triggered")
)

// LinkInput is also the NATS wire shape (api/asyncapi.yaml): the JSON tags are
// required. Without them encoding/json cannot match `target_external_id` to
// TargetExternalID (case folding does not drop underscores), every link decodes
// empty, and replaceLinksTx deletes the record's links and writes none.
type LinkInput struct {
	TargetCollection string            `json:"target_collection,omitempty"`
	TargetExternalID string            `json:"target_external_id"`
	Relation         string            `json:"relation"`
	Weight           float64           `json:"weight,omitempty"`
	Evidence         map[string]string `json:"evidence,omitempty"`
}

type MediaInput struct {
	MediaID    string         `json:"media_id,omitempty"`
	URI        string         `json:"uri"`
	MimeType   string         `json:"mime_type"`
	SHA256     string         `json:"sha256,omitempty"`
	Modality   string         `json:"modality,omitempty"` // image | pdf_page | audio_segment | video_segment
	Width      int            `json:"width,omitempty"`
	Height     int            `json:"height,omitempty"`
	DurationMs int            `json:"duration_ms,omitempty"`
	PageCount  int            `json:"page_count,omitempty"`
	Locator    map[string]any `json:"locator,omitempty"`
	Enrich     string         `json:"enrich,omitempty"` // auto | never | force
	Caption    *string        `json:"caption,omitempty"`
	Transcript *string        `json:"transcript,omitempty"`
}

// ExplicitChunkInput is also decoded from NATS ingest messages; tags match the REST contract.
type ExplicitChunkInput struct {
	ChunkID    string            `json:"chunk_id"`
	Text       string            `json:"text"`
	Provenance map[string]string `json:"provenance,omitempty"`
}

// FieldTermInput indexes one searchable metadata value or multivalued alias (with optional canonical entity ID)
// into record_field_terms_cN for pg_trgm + B-tree field-scoped fuzzy matching.
type FieldTermInput struct {
	Field       string
	Value       string
	CanonicalID string
}

type UpsertInput struct {
	Vector           []float32
	ExternalID       string
	ParentExternalID *string
	SourceEpoch      string
	Version          int64
	ContentHash      string
	MetaHash         string
	ValidFrom        *time.Time
	ValidUntil       *time.Time
	Title            *string
	Text             *string
	Fields           map[string]string
	FieldTerms       []FieldTermInput
	Tags             []string
	Chunks           []ExplicitChunkInput
	Links            []LinkInput
	Media            []MediaInput
	Chunking         string
	SkipEmbedding    bool
	// EnforceReconcileFloor ignores (as stale) upserts whose version is <= the collection's fenced
	// reconcile floor. Set by the JetStream consumer only; see fenced.go.
	EnforceReconcileFloor bool
}

type UpsertOutput struct {
	ExternalID     string
	Status         string // accepted | unchanged | ignored_stale
	Version        int64
	WriteSeq       int64
	LexicalVisible bool
	SemanticStatus string // queued | reused | skipped | ready
	GenerationID   int64
}

type RecordDetails struct {
	ExternalID       string
	ParentExternalID *string
	EpochSeq         int64
	Version          int64
	WriteSeq         int64
	ContentHash      string
	MetaHash         string
	Deleted          bool
	Title            *string
	Text             *string
	Fields           map[string]string
	Tags             []string
	ChunkCount       int
	EmbeddedCount    int
	UpdatedAt        time.Time
}

// TTLSweepMetrics is an optional metrics sink for background valid_until TTL sweeps.
type TTLSweepMetrics interface {
	AddTTLSwept(collection string, n int)
}

type Service struct {
	Store     *db.Store
	Publisher events.Publisher
	Metrics   TTLSweepMetrics
}

func NewService(store *db.Store, pub ...events.Publisher) *Service {
	var p events.Publisher = events.Noop()
	if len(pub) > 0 && pub[0] != nil {
		p = pub[0]
	}
	return &Service{Store: store, Publisher: p}
}

type slotValues struct {
	groupKey       *string
	occurredAt     *time.Time
	actorLabel     *string
	tags           []string
	k1, k2, k3, k4 *string
	b1, b2         *bool
	i1, i2         *int64
}

func extractSlots(col *db.Collection, fields map[string]string, tags []string) (slotValues, error) {
	sv := slotValues{tags: tags}
	if sv.tags == nil {
		sv.tags = []string{}
	}
	for fname, def := range col.FieldSchema {
		raw, ok := fields[fname]
		if !ok || def.Slot == "" {
			continue
		}
		switch def.Slot {
		case "group_key":
			v := raw
			sv.groupKey = &v
		case "actor_label":
			v := raw
			sv.actorLabel = &v
		case "occurred_at":
			t, err := time.Parse(time.RFC3339, raw)
			if err != nil {
				return sv, fmt.Errorf("%w: invalid RFC3339 timestamp for %q: %v", ErrBadRequest, fname, err)
			}
			utc := t.UTC()
			sv.occurredAt = &utc
		case "slot_k1":
			v := raw
			sv.k1 = &v
		case "slot_k2":
			v := raw
			sv.k2 = &v
		case "slot_k3":
			v := raw
			sv.k3 = &v
		case "slot_k4":
			v := raw
			sv.k4 = &v
		case "slot_b1":
			b, err := strconv.ParseBool(raw)
			if err != nil {
				return sv, fmt.Errorf("%w: invalid bool for %q: %v", ErrBadRequest, fname, err)
			}
			sv.b1 = &b
		case "slot_b2":
			b, err := strconv.ParseBool(raw)
			if err != nil {
				return sv, fmt.Errorf("%w: invalid bool for %q: %v", ErrBadRequest, fname, err)
			}
			sv.b2 = &b
		case "slot_i1":
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil {
				return sv, fmt.Errorf("%w: invalid int64 for %q: %v", ErrBadRequest, fname, err)
			}
			sv.i1 = &n
		case "slot_i2":
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil {
				return sv, fmt.Errorf("%w: invalid int64 for %q: %v", ErrBadRequest, fname, err)
			}
			sv.i2 = &n
		}
	}
	return sv, nil
}

// BatchItemResult carries the per-item outcome of BatchUpsertRecords.
type BatchItemResult struct {
	Output *UpsertOutput
	Err    error
}

// UpsertRecord atomically commits record + immutable passage_sets + passages + links + embed job.
// Keyword BM25 search is live immediately on commit; metadata-only edits skip re-embedding;
// partial text edits reuse embeddings for unchanged chunks via chunk_input_hash.
func (s *Service) UpsertRecord(ctx context.Context, col *db.Collection, in UpsertInput) (*UpsertOutput, error) {
	if in.ExternalID == "" || in.ExternalID == "." || in.ExternalID == ".." {
		return nil, fmt.Errorf("%w: invalid external_id", ErrBadRequest)
	}
	if in.SourceEpoch != col.SourceEpoch {
		return nil, fmt.Errorf("%w: source_epoch %q does not match active epoch %q", ErrConflict, in.SourceEpoch, col.SourceEpoch)
	}
	slots, err := extractSlots(col, in.Fields, in.Tags)
	if err != nil {
		return nil, err
	}

	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	// Shared row lock allows concurrent writers in parallel while still serializing against
	// RotateEpoch / OpenReconcileSession / CommitReconcileSession (which take UPDATE/FOR UPDATE).
	var epochSeq, writeSeq, activeGen int64
	var activeEpoch string
	var taggersRaw []byte
	var floor *int64
	if err := tx.QueryRow(ctx, `
		SELECT source_epoch, epoch_seq, COALESCE(active_generation, 0), auto_taggers, reconcile_floor_version
		FROM collections
		WHERE id = $1
		FOR SHARE`,
		col.ID,
	).Scan(&activeEpoch, &epochSeq, &activeGen, &taggersRaw, &floor); err != nil {
		return nil, err
	}
	if activeEpoch != in.SourceEpoch {
		return nil, fmt.Errorf("%w: source_epoch rotated concurrently", ErrConflict)
	}
	if in.EnforceReconcileFloor && FloorBlocks(floor, in.Version) {
		return &UpsertOutput{
			ExternalID:     in.ExternalID,
			Status:         "ignored_stale",
			Version:        in.Version,
			SemanticStatus: "skipped",
			GenerationID:   activeGen,
		}, nil
	}
	if err := tx.QueryRow(ctx, `SELECT nextval('delphi_write_seq')`).Scan(&writeSeq); err != nil {
		return nil, err
	}

	var embedModel string
	if col.HasManagedVectors() && activeGen > 0 {
		if err := tx.QueryRow(ctx, `SELECT embed_model FROM embedding_generations WHERE id = $1`, activeGen).Scan(&embedModel); err != nil {
			return nil, err
		}
	}
	var taggers []db.AutoTaggerConfig
	_ = json.Unmarshal(taggersRaw, &taggers)

	out, ev, publish, err := s.upsertRecordTx(ctx, tx, col, epochSeq, writeSeq, activeGen, embedModel, taggers, in, slots)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	s.Store.ObserveCollectionWriteSeq(col.ID, writeSeq)
	s.Store.InvalidateFreshness(col.ID)
	if publish && s.Publisher != nil {
		s.Publisher.PublishRecordIndexed(ev)
	}
	return out, nil
}

// BatchUpsertRecords commits all valid items in one shared-locked transaction (single WAL fsync)
// and falls back to per-item UpsertRecord only if the batch hits a conflict or transient error.
func (s *Service) BatchUpsertRecords(ctx context.Context, col *db.Collection, items []UpsertInput) []BatchItemResult {
	results := make([]BatchItemResult, len(items))
	if len(items) == 0 {
		return results
	}

	validIdxs := make([]int, 0, len(items))
	validSlots := make([]slotValues, 0, len(items))
	for i, in := range items {
		if in.ExternalID == "" || in.ExternalID == "." || in.ExternalID == ".." {
			results[i].Err = fmt.Errorf("%w: invalid external_id", ErrBadRequest)
			continue
		}
		if in.SourceEpoch != col.SourceEpoch {
			results[i].Err = fmt.Errorf("%w: source_epoch %q does not match active epoch %q", ErrConflict, in.SourceEpoch, col.SourceEpoch)
			continue
		}
		slots, err := extractSlots(col, in.Fields, in.Tags)
		if err != nil {
			results[i].Err = err
			continue
		}
		validIdxs = append(validIdxs, i)
		validSlots = append(validSlots, slots)
	}
	if len(validIdxs) == 0 {
		return results
	}

	tryBatch := func() ([]events.RecordIndexedEvent, error) {
		tx, err := s.Store.Pool.Begin(ctx)
		if err != nil {
			return nil, err
		}
		defer tx.Rollback(ctx)

		var epochSeq, writeSeq, activeGen int64
		var activeEpoch string
		var taggersRaw []byte
		if err := tx.QueryRow(ctx, `
			SELECT source_epoch, epoch_seq, COALESCE(active_generation, 0), auto_taggers
			FROM collections
			WHERE id = $1
			FOR SHARE`,
			col.ID,
		).Scan(&activeEpoch, &epochSeq, &activeGen, &taggersRaw); err != nil {
			return nil, err
		}
		if err := tx.QueryRow(ctx, `SELECT nextval('delphi_write_seq')`).Scan(&writeSeq); err != nil {
			return nil, err
		}

		var embedModel string
		if col.HasManagedVectors() && activeGen > 0 {
			if err := tx.QueryRow(ctx, `SELECT embed_model FROM embedding_generations WHERE id = $1`, activeGen).Scan(&embedModel); err != nil {
				return nil, err
			}
		}
		var taggers []db.AutoTaggerConfig
		_ = json.Unmarshal(taggersRaw, &taggers)

		pendingEvents := make([]events.RecordIndexedEvent, 0, len(validIdxs))
		for k, idx := range validIdxs {
			in := items[idx]
			if activeEpoch != in.SourceEpoch {
				return nil, fmt.Errorf("%w: source_epoch rotated concurrently", ErrConflict)
			}
			out, ev, publish, err := s.upsertRecordTx(ctx, tx, col, epochSeq, writeSeq, activeGen, embedModel, taggers, in, validSlots[k])
			if err != nil {
				return nil, err
			}
			results[idx] = BatchItemResult{Output: out}
			if publish {
				pendingEvents = append(pendingEvents, ev)
			}
		}
		if err := tx.Commit(ctx); err != nil {
			return nil, err
		}
		return pendingEvents, nil
	}

	if pendingEvents, err := tryBatch(); err == nil {
		for _, ev := range pendingEvents {
			s.Store.ObserveCollectionWriteSeq(col.ID, ev.WriteSeq)
		}
		s.Store.InvalidateFreshness(col.ID)
		if s.Publisher != nil {
			for _, ev := range pendingEvents {
				s.Publisher.PublishRecordIndexed(ev)
			}
		}
		return results
	}

	// Fallback: isolate per-item conflicts/errors cleanly so valid items still commit.
	for _, idx := range validIdxs {
		out, err := s.UpsertRecord(ctx, col, items[idx])
		results[idx] = BatchItemResult{Output: out, Err: err}
	}
	return results
}

func (s *Service) upsertRecordTx(
	ctx context.Context,
	tx pgx.Tx,
	col *db.Collection,
	epochSeq, writeSeq, activeGen int64,
	embedModel string,
	taggers []db.AutoTaggerConfig,
	in UpsertInput,
	slots slotValues,
) (*UpsertOutput, events.RecordIndexedEvent, bool, error) {
	if err := col.Vector.ValidateValues(in.Vector); err != nil {
		return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("%w: %v", ErrBadRequest, err)
	}
	// Check existing record fence (FOR UPDATE prevents concurrent duplicate writers)
	var existingID int64
	var existingEpoch, existingVer, existingWriteSeq int64
	var existingContentHash, existingMetaHash string
	var existingDeleted bool
	var existingSetID *int64
	err := tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT id, epoch_seq, version, write_seq, content_hash, meta_hash, deleted, current_set_id
		FROM %s WHERE external_id = $1 FOR UPDATE`, col.RecordsTable()), in.ExternalID,
	).Scan(&existingID, &existingEpoch, &existingVer, &existingWriteSeq, &existingContentHash, &existingMetaHash, &existingDeleted, &existingSetID)
	hasExisting := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, events.RecordIndexedEvent{}, false, err
	}

	cur := RecordState{Exists: hasExisting, Epoch: existingEpoch, Version: existingVer,
		ContentHash: existingContentHash, MetaHash: existingMetaHash, Deleted: existingDeleted}
	switch DecideUpsert(cur, epochSeq, in.Version, in.ContentHash, in.MetaHash) {
	case VerdictStale:
		return &UpsertOutput{
			ExternalID:     in.ExternalID,
			Status:         "ignored_stale",
			Version:        existingVer,
			WriteSeq:       existingWriteSeq,
			LexicalVisible: !existingDeleted,
			SemanticStatus: "ready",
			GenerationID:   activeGen,
		}, events.RecordIndexedEvent{}, false, nil
	case VerdictUnchanged:
		// Content and metadata hashes do not establish vector identity.
		// Compare coordinates under the same row lock as the version fence.
		if col.Vector != nil {
			var equal bool
			if err := tx.QueryRow(ctx, fmt.Sprintf(
				`SELECT embedding = $2 FROM %s WHERE record_id=$1`, col.RecordVectorsTable()),
				existingID, pgvector.NewVector(in.Vector)).Scan(&equal); err != nil {
				return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("check record vector: %w", err)
			}
			if !equal {
				return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("%w: same version %d with differing vector", ErrConflict, in.Version)
			}
		}
		return &UpsertOutput{
			ExternalID:     in.ExternalID,
			Status:         "unchanged",
			Version:        existingVer,
			WriteSeq:       existingWriteSeq,
			LexicalVisible: true,
			SemanticStatus: "ready",
			GenerationID:   activeGen,
		}, events.RecordIndexedEvent{}, false, nil
	case VerdictConflict:
		return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("%w: same version %d with differing hash", ErrConflict, in.Version)
	}

	hasPassages := col.HasPassages()
	hasVectors := col.HasManagedVectors() && activeGen > 0
	if !hasVectors {
		in.SkipEmbedding = true
	}

	fieldsJSON, _ := json.Marshal(in.Fields)
	if in.Fields == nil {
		fieldsJSON = []byte("{}")
	}
	mediaJSON, _ := json.Marshal(in.Media)
	if in.Media == nil {
		mediaJSON = []byte("[]")
	}
	mediaModalities := collectMediaModalities(in.Media)

	titleStr := ""
	if in.Title != nil {
		titleStr = *in.Title
	}
	bodyStr := ""
	if in.Text != nil {
		bodyStr = *in.Text
	}

	filterTokens := filter.RecordTokens(in.Fields, in.Tags)
	vectorTokens := filter.TokenIDs(filterTokens)

	// Fast path: metadata-only edit (content_hash unchanged & not previously deleted)
	if hasExisting && !existingDeleted && existingContentHash == in.ContentHash && (existingSetID != nil || !hasPassages || (in.SkipEmbedding && len(in.Chunks) == 0 && len(in.Media) == 0)) {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			UPDATE %s
			SET parent_external_id = $2, epoch_seq = $3, version = $4, write_seq = $5,
			    meta_hash = $6, skip_embedding = $7, valid_from = $8, valid_until = $9,
			    group_key = $10, occurred_at = $11, slot_k1 = $12, slot_k2 = $13, slot_k3 = $14, slot_k4 = $15,
			    slot_b1 = $16, slot_b2 = $17, slot_i1 = $18, slot_i2 = $19, actor_label = $20,
			    tags = $21, fields = $22, media = $23, media_modalities = $24, updated_at = now()
			WHERE id = $1`, col.RecordsTable()),
			existingID, in.ParentExternalID, epochSeq, in.Version, writeSeq,
			in.MetaHash, in.SkipEmbedding, in.ValidFrom, in.ValidUntil,
			slots.groupKey, slots.occurredAt, slots.k1, slots.k2, slots.k3, slots.k4,
			slots.b1, slots.b2, slots.i1, slots.i2, slots.actorLabel,
			slots.tags, fieldsJSON, mediaJSON, mediaModalities,
		); err != nil {
			return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("update metadata-only record: %w", err)
		}
		if existingSetID != nil && hasPassages {
			// The index entry holds these tokens, so only a real change rewrites the passage.
			if _, err := tx.Exec(ctx, fmt.Sprintf(`
				UPDATE %s SET filter_tokens = $2 WHERE record_id = $1 AND filter_tokens <> $2`, col.PassagesTable()),
				existingID, filterTokens,
			); err != nil {
				return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("sync passage filter tokens: %w", err)
			}
		}
		if existingSetID != nil && hasVectors {
			// Sync hot filter columns on narrow passage_bits partition (cheap, zero re-embed!)
			gens, err := liveGenerations(ctx, tx, col.ID)
			if err != nil {
				return nil, events.RecordIndexedEvent{}, false, err
			}
			for _, gen := range gens {
				if _, err := tx.Exec(ctx, fmt.Sprintf(`
					UPDATE passage_bits_g%d
					SET group_key = $2, occurred_at = $3, valid_from = $4, valid_until = $5,
					    slot_k1 = $6, slot_k2 = $7, slot_b1 = $8, tags = $9, filter_tokens = $10
					WHERE record_id = $1`, gen),
					existingID, slots.groupKey, slots.occurredAt, in.ValidFrom, in.ValidUntil,
					slots.k1, slots.k2, slots.b1, slots.tags, vectorTokens,
				); err != nil {
					return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("sync passage_bits metadata: %w", err)
				}
			}
		}
		if err := s.replaceLinksTx(ctx, tx, col.ID, in.ExternalID, in.Links); err != nil {
			return nil, events.RecordIndexedEvent{}, false, err
		}
		if err := s.replaceRecordIndexesTx(ctx, tx, col, existingID, in); err != nil {
			return nil, events.RecordIndexedEvent{}, false, err
		}
		if _, err := db.AppendChangeEventTx(ctx, tx, db.ChangeEvent{
			CollectionID:   col.ID,
			ExternalID:     in.ExternalID,
			EventKind:      db.ChangeEventUpsert,
			RecordVersion:  in.Version,
			RecordWriteSeq: writeSeq,
		}); err != nil {
			return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("append change event: %w", err)
		}
		semStatus := "reused"
		if col.Vector != nil {
			semStatus = "ready"
		} else if existingSetID == nil {
			semStatus = "skipped"
		}
		return acceptedRecord(col, in, writeSeq, activeGen, semStatus, col.Vector != nil)
	}

	// Capture existing chunk embeddings by chunk_input_hash BEFORE replacing passage_sets
	// so partial edits reuse unchanged chunk vectors with zero GPU calls!
	type cachedVec struct {
		bits string
		vec  pgvector.HalfVector
	}
	reusable := map[string]cachedVec{}
	if hasExisting && !existingDeleted && existingSetID != nil && hasPassages && hasVectors && !in.SkipEmbedding {
		rows, err := tx.Query(ctx, fmt.Sprintf(`
			SELECT v.chunk_input_hash, b.bits::text, v.embedding
			FROM %s p
			JOIN %s b ON b.generation_id = $2 AND b.passage_id = p.id
			JOIN %s v ON v.generation_id = $2 AND v.passage_id = p.id
			WHERE p.set_id = $1`, col.PassagesTable(), col.BitsTable(), col.VectorsTable()),
			*existingSetID, activeGen)
		if err == nil {
			for rows.Next() {
				var ch, bstr string
				var hv pgvector.HalfVector
				if err := rows.Scan(&ch, &bstr, &hv); err == nil {
					reusable[ch] = cachedVec{bits: bstr, vec: hv}
				}
			}
			rows.Close()
		}
	}

	// Build chunks (skip auto-chunking for storage_class=metadata, or when skip_embedding=true and caller
	// didn't supply explicit chunks or media, avoiding duplicate passages + BM25 storage).
	var chunks []Chunk
	needsEnrich := false
	if hasPassages && (!in.SkipEmbedding || len(in.Chunks) > 0 || len(in.Media) > 0) {
		if in.Chunking == "explicit" || len(in.Chunks) > 0 {
			seenChunkIDs := make(map[string]struct{}, len(in.Chunks))
			for idx, c := range in.Chunks {
				cid := strings.TrimSpace(c.ChunkID)
				if cid == "" {
					cid = fmt.Sprintf("c%d", idx)
				}
				if _, dup := seenChunkIDs[cid]; dup {
					return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("%w: duplicate chunk_id %q in explicit chunks", ErrBadRequest, cid)
				}
				seenChunkIDs[cid] = struct{}{}
				prov := c.Provenance
				if prov == nil {
					prov = map[string]string{}
				}
				chunks = append(chunks, Chunk{
					ChunkIndex: idx,
					ChunkID:    cid,
					Text:       c.Text,
					TokenCount: EstimateTokens(c.Text),
					InputHash:  ComputeChunkInputHash(embedModel, titleStr, c.Text),
					Modality:   "text",
					Provenance: prov,
				})
			}
		} else {
			chunks = ChunkText(embedModel, titleStr, bodyStr)
			for i := range chunks {
				chunks[i].Modality = "text"
			}
		}
		// Reject media_id collisions with existing chunk_id values so block identities stay unique.
		existingChunkIDs := make(map[string]struct{}, len(chunks)+len(in.Media))
		for _, ch := range chunks {
			existingChunkIDs[ch.ChunkID] = struct{}{}
		}
		// Append modality-typed media passages (caller caption/transcript is BM25-searchable on commit!)
		for mi, m := range in.Media {
			mod := media.InferModality(m.MimeType, m.Modality)
			var parts []string
			if m.Caption != nil && strings.TrimSpace(*m.Caption) != "" {
				parts = append(parts, strings.TrimSpace(*m.Caption))
			}
			if m.Transcript != nil && strings.TrimSpace(*m.Transcript) != "" {
				parts = append(parts, strings.TrimSpace(*m.Transcript))
			}
			mText := strings.Join(parts, "\n")
			cid := strings.TrimSpace(m.MediaID)
			if cid == "" {
				cid = fmt.Sprintf("m%d", mi)
			}
			if _, dup := existingChunkIDs[cid]; dup {
				return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("%w: duplicate passage/media id %q", ErrBadRequest, cid)
			}
			existingChunkIDs[cid] = struct{}{}
			loc := m.Locator
			if loc == nil {
				loc = map[string]any{}
			}
			if m.Width > 0 {
				loc["width"] = m.Width
			}
			if m.Height > 0 {
				loc["height"] = m.Height
			}
			if m.DurationMs > 0 {
				loc["duration_ms"] = m.DurationMs
			}
			if m.PageCount > 0 {
				loc["page_count"] = m.PageCount
			}
			locBytes, _ := json.Marshal(loc)
			mIdx := mi
			mURI := m.URI
			mMime := m.MimeType
			var mSHA *string
			if strings.TrimSpace(m.SHA256) != "" {
				s := strings.TrimSpace(m.SHA256)
				mSHA = &s
			}
			prov := map[string]string{"modality": mod, "media_mime": mMime}
			chunks = append(chunks, Chunk{
				ChunkIndex:  len(chunks),
				ChunkID:     cid,
				Text:        mText,
				TokenCount:  EstimateTokens(mText),
				InputHash:   ComputeMultimodalChunkInputHash(embedModel, mod, titleStr, mText, m.SHA256, mURI, string(locBytes)),
				Modality:    mod,
				MediaIndex:  &mIdx,
				MediaURI:    &mURI,
				MediaMime:   &mMime,
				MediaSHA256: mSHA,
				Locator:     loc,
				Provenance:  prov,
			})
			if shouldEnrichMedia(col.Enrichment, mod, m) {
				needsEnrich = true
			}
		}
	}

	// Upsert record row
	var recordID int64
	if hasExisting {
		recordID = existingID
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			UPDATE %s
			SET parent_external_id = $2, epoch_seq = $3, version = $4, write_seq = $5,
			    content_hash = $6, meta_hash = $7, deleted = false, skip_embedding = $8,
			    valid_from = $9, valid_until = $10, group_key = $11, occurred_at = $12,
			    slot_k1 = $13, slot_k2 = $14, slot_k3 = $15, slot_k4 = $16,
			    slot_b1 = $17, slot_b2 = $18, slot_i1 = $19, slot_i2 = $20,
			    actor_label = $21, tags = $22, fields = $23, media = $24, media_modalities = $25,
			    title = $26, body = $27, updated_at = now()
			WHERE id = $1`, col.RecordsTable()),
			recordID, in.ParentExternalID, epochSeq, in.Version, writeSeq,
			in.ContentHash, in.MetaHash, in.SkipEmbedding,
			in.ValidFrom, in.ValidUntil, slots.groupKey, slots.occurredAt,
			slots.k1, slots.k2, slots.k3, slots.k4,
			slots.b1, slots.b2, slots.i1, slots.i2,
			slots.actorLabel, slots.tags, fieldsJSON, mediaJSON, mediaModalities,
			in.Title, in.Text,
		); err != nil {
			return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("update record: %w", err)
		}
	} else {
		if err := tx.QueryRow(ctx, fmt.Sprintf(`
			INSERT INTO %s (
				collection_id, external_id, parent_external_id, epoch_seq, version, write_seq,
				content_hash, meta_hash, deleted, skip_embedding,
				valid_from, valid_until, group_key, occurred_at,
				slot_k1, slot_k2, slot_k3, slot_k4, slot_b1, slot_b2, slot_i1, slot_i2,
				actor_label, tags, fields, media, media_modalities, title, body
			) VALUES (
				$1,$2,$3,$4,$5,$6,$7,$8,false,$9,$10,$11,$12,$13,
				$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28
			) RETURNING id`, col.RecordsTable()),
			col.ID, in.ExternalID, in.ParentExternalID, epochSeq, in.Version, writeSeq,
			in.ContentHash, in.MetaHash, in.SkipEmbedding,
			in.ValidFrom, in.ValidUntil, slots.groupKey, slots.occurredAt,
			slots.k1, slots.k2, slots.k3, slots.k4, slots.b1, slots.b2, slots.i1, slots.i2,
			slots.actorLabel, slots.tags, fieldsJSON, mediaJSON, mediaModalities, in.Title, in.Text,
		).Scan(&recordID); err != nil {
			return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("insert record: %w", err)
		}
	}

	// Create immutable passage_set only when chunks exist; avoids a redundant UPDATE on records
	// (and duplicate BM25 dead tuples) for record-only skip_embedding corpora.
	var newSetID int64
	missingEmbeddings := 0
	if hasPassages && len(chunks) > 0 {
		if err := tx.QueryRow(ctx, fmt.Sprintf(`
			INSERT INTO %s (collection_id, record_id, epoch_seq, record_version, chunker_version, chunk_count)
			VALUES ($1, $2, $3, $4, $5, $6)
			RETURNING id`, col.PassageSetsTable()),
			col.ID, recordID, epochSeq, in.Version, DefaultChunkerVersion, len(chunks),
		).Scan(&newSetID); err != nil {
			return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("insert passage_set: %w", err)
		}

		for _, ch := range chunks {
			provJSON, _ := json.Marshal(ch.Provenance)
			locJSON := []byte("{}")
			if len(ch.Locator) > 0 {
				locJSON, _ = json.Marshal(ch.Locator)
			}
			mod := ch.Modality
			if mod == "" {
				mod = "text"
			}
			var passageID int64
			if err := tx.QueryRow(ctx, fmt.Sprintf(`
				INSERT INTO %s (collection_id, set_id, record_id, chunk_index, chunk_id, chunk_input_hash, token_count, chunk_text, provenance, modality, media_index, media_uri, media_mime, media_sha256, locator, filter_tokens)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
				RETURNING id`, col.PassagesTable()),
				col.ID, newSetID, recordID, ch.ChunkIndex, ch.ChunkID, ch.InputHash, ch.TokenCount, ch.Text, provJSON,
				mod, ch.MediaIndex, ch.MediaURI, ch.MediaMime, ch.MediaSHA256, locJSON, filterTokens,
			).Scan(&passageID); err != nil {
				return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("insert passage: %w", err)
			}
			if hasVectors && !in.SkipEmbedding {
				if cached, ok := reusable[ch.InputHash]; ok {
					if _, err := tx.Exec(ctx, fmt.Sprintf(`
						INSERT INTO %s (generation_id, passage_id, record_id, bits, group_key, occurred_at, valid_from, valid_until, slot_k1, slot_k2, slot_b1, tags, modality, filter_tokens)
						VALUES ($1,$2,$3,$4::bit(1024),$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)`, col.BitsTable()),
						activeGen, passageID, recordID, cached.bits, slots.groupKey, slots.occurredAt, in.ValidFrom, in.ValidUntil, slots.k1, slots.k2, slots.b1, slots.tags, mod, vectorTokens,
					); err != nil {
						return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("reuse passage_bits: %w", err)
					}
					if _, err := tx.Exec(ctx, fmt.Sprintf(`
						INSERT INTO %s (generation_id, passage_id, chunk_input_hash, embedding)
						VALUES ($1,$2,$3,$4)`, col.VectorsTable()),
						activeGen, passageID, ch.InputHash, cached.vec,
					); err != nil {
						return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("reuse passage_vectors: %w", err)
					}
				} else {
					missingEmbeddings++
				}
			}
		}

		if _, err := tx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET current_set_id = $2 WHERE id = $1`, col.RecordsTable()), recordID, newSetID); err != nil {
			return nil, events.RecordIndexedEvent{}, false, err
		}
	} else if existingSetID != nil {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET current_set_id = NULL WHERE id = $1`, col.RecordsTable()), recordID); err != nil {
			return nil, events.RecordIndexedEvent{}, false, err
		}
	}

	if existingSetID != nil && hasPassages {
		if hasVectors {
			if err := deleteVectors(ctx, tx, col, "set_id", *existingSetID); err != nil {
				return nil, events.RecordIndexedEvent{}, false, err
			}
		}
		if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE id = $1`, col.PassageSetsTable()), *existingSetID); err != nil {
			return nil, events.RecordIndexedEvent{}, false, err
		}
	}

	if hasExisting || len(in.Links) > 0 {
		if err := s.replaceLinksTx(ctx, tx, col.ID, in.ExternalID, in.Links); err != nil {
			return nil, events.RecordIndexedEvent{}, false, err
		}
	}
	if err := s.replaceRecordIndexesTx(ctx, tx, col, recordID, in); err != nil {
		return nil, events.RecordIndexedEvent{}, false, err
	}
	// Pillar 4: Deterministic inferred link extraction ([[col:ext_id]], [[ext_id]], delphi://col/ext_id)
	// stored strictly under provenance='inferred' so source-provided links are never overwritten.
	if inferred := extractInferredLinks(titleStr+"\n"+bodyStr, in.ExternalID); hasExisting || len(inferred) > 0 {
		if err := s.replaceInferredLinksTx(ctx, tx, col.ID, in.ExternalID, inferred); err != nil {
			return nil, events.RecordIndexedEvent{}, false, err
		}
	}

	// Enqueue CAS-fenced embed job if needed (invalidating any in-flight lease on previous version!)
	semStatus := "skipped"
	dedupeKey := fmt.Sprintf("embed:g%d:r%d", activeGen, recordID)
	if hasVectors && !in.SkipEmbedding && len(chunks) > 0 {
		if missingEmbeddings == 0 {
			semStatus = "reused"
			_, _ = tx.Exec(ctx, `DELETE FROM jobs WHERE dedupe_key = $1`, dedupeKey)
		} else {
			semStatus = "queued"
			payload, _ := json.Marshal(map[string]any{"set_id": newSetID})
			if _, err := tx.Exec(ctx, `
				INSERT INTO jobs (priority, job_kind, dedupe_key, collection_id, generation_id, record_id, epoch_seq, record_version, payload, status, lease_token, lease_until, attempts, last_error, available_at)
				VALUES (1, 'embed', $1, $2, $3, $4, $5, $6, $7, 'pending', NULL, NULL, 0, '', now())
				ON CONFLICT (dedupe_key) DO UPDATE SET
					priority = 1,
					epoch_seq = EXCLUDED.epoch_seq,
					record_version = EXCLUDED.record_version,
					payload = EXCLUDED.payload,
					status = 'pending',
					lease_token = NULL,
					lease_until = NULL,
					attempts = 0,
					last_error = '',
					available_at = now()`,
				dedupeKey, col.ID, activeGen, recordID, epochSeq, in.Version, payload,
			); err != nil {
				return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("enqueue embed job: %w", err)
			}
		}
	} else if hasExisting {
		_, _ = tx.Exec(ctx, `DELETE FROM jobs WHERE dedupe_key = $1`, dedupeKey)
	}

	// Dual-write: enqueue P2 embed jobs for any non-active 'building' / 'ready' blue/green generations!
	if hasVectors && !in.SkipEmbedding && len(chunks) > 0 {
		payload, _ := json.Marshal(map[string]any{"set_id": newSetID})
		if _, err := tx.Exec(ctx, `
			INSERT INTO jobs (priority, job_kind, dedupe_key, collection_id, generation_id, record_id, epoch_seq, record_version, payload, status)
			SELECT 2, 'embed', 'embed:g' || g.id::text || ':r' || ($2::bigint)::text, $1, g.id, $2::bigint, $3, $4, $5::jsonb, 'pending'
			FROM embedding_generations g
			WHERE g.collection_id = $1 AND g.id != $6 AND g.status IN ('building', 'ready')
			ON CONFLICT (dedupe_key) DO UPDATE SET
				epoch_seq = EXCLUDED.epoch_seq,
				record_version = EXCLUDED.record_version,
				payload = EXCLUDED.payload,
				status = 'pending',
				lease_token = NULL,
				lease_until = NULL,
				available_at = now()`,
			col.ID, recordID, epochSeq, in.Version, payload, activeGen,
		); err != nil {
			return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("enqueue dual-write jobs: %w", err)
		}
	}

	// Enqueue async multimodal enrich job (P2) when media requires OCR/captioning or ASR
	enrichKey := fmt.Sprintf("enrich:c%d:r%d", col.ID, recordID)
	if needsEnrich && newSetID > 0 {
		ePayload, _ := json.Marshal(map[string]any{"set_id": newSetID})
		if _, err := tx.Exec(ctx, `
			INSERT INTO jobs (priority, job_kind, dedupe_key, collection_id, generation_id, record_id, epoch_seq, record_version, payload, status)
			VALUES (2, 'enrich', $1, $2, $3, $4, $5, $6, $7::jsonb, 'pending')
			ON CONFLICT (dedupe_key) DO UPDATE SET
				epoch_seq = EXCLUDED.epoch_seq,
				record_version = EXCLUDED.record_version,
				payload = EXCLUDED.payload,
				status = 'pending',
				lease_token = NULL,
				lease_until = NULL,
				attempts = 0,
				last_error = '',
				available_at = now()`,
			enrichKey, col.ID, activeGen, recordID, epochSeq, in.Version, ePayload,
		); err != nil {
			return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("enqueue enrich job: %w", err)
		}
	} else if hasExisting {
		_, _ = tx.Exec(ctx, `DELETE FROM jobs WHERE dedupe_key = $1`, enrichKey)
	}

	// Enqueue declarative derived.* auto-tagger P2 jobs if configured on collection
	for _, tg := range taggers {
		if tg.Name == "" || tg.Question == "" {
			continue
		}
		tPayload, _ := json.Marshal(tg)
		tKey := fmt.Sprintf("tag:%s:c%d:r%d", tg.Name, col.ID, recordID)
		if _, err := tx.Exec(ctx, `
			INSERT INTO jobs (priority, job_kind, dedupe_key, collection_id, generation_id, record_id, epoch_seq, record_version, payload, status)
			VALUES (2, 'tag', $1, $2, $3, $4, $5, $6, $7::jsonb, 'pending')
			ON CONFLICT (dedupe_key) DO UPDATE SET
				epoch_seq = EXCLUDED.epoch_seq,
				record_version = EXCLUDED.record_version,
				payload = EXCLUDED.payload,
				status = 'pending',
				lease_token = NULL,
				lease_until = NULL,
				available_at = now()`,
			tKey, col.ID, activeGen, recordID, epochSeq, in.Version, tPayload,
		); err != nil {
			return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("enqueue tagger job %s: %w", tg.Name, err)
		}
	}

	if col.Vector != nil {
		semStatus = "ready"
	}
	if _, err := db.AppendChangeEventTx(ctx, tx, db.ChangeEvent{
		CollectionID:   col.ID,
		ExternalID:     in.ExternalID,
		EventKind:      db.ChangeEventUpsert,
		RecordVersion:  in.Version,
		RecordWriteSeq: writeSeq,
	}); err != nil {
		return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("append change event: %w", err)
	}
	if semStatus == "reused" || semStatus == "ready" {
		if _, err := db.AppendChangeEventTx(ctx, tx, db.ChangeEvent{
			CollectionID:   col.ID,
			ExternalID:     in.ExternalID,
			EventKind:      db.ChangeEventSemanticReady,
			RecordVersion:  in.Version,
			RecordWriteSeq: writeSeq,
		}); err != nil {
			return nil, events.RecordIndexedEvent{}, false, fmt.Errorf("append semantic_ready change event: %w", err)
		}
	}
	return acceptedRecord(col, in, writeSeq, activeGen, semStatus, true)
}

func acceptedRecord(col *db.Collection, in UpsertInput, writeSeq, activeGen int64, semStatus string, publish bool) (*UpsertOutput, events.RecordIndexedEvent, bool, error) {
	ev := events.RecordIndexedEvent{
		Collection:    col.Name,
		ExternalID:    in.ExternalID,
		EventKind:     db.ChangeEventUpsert,
		Version:       in.Version,
		WriteSeq:      writeSeq,
		Deleted:       false,
		SemanticReady: semStatus == "reused" || semStatus == "ready",
	}
	return &UpsertOutput{
		ExternalID:     in.ExternalID,
		Status:         "accepted",
		Version:        in.Version,
		WriteSeq:       writeSeq,
		LexicalVisible: true,
		SemanticStatus: semStatus,
		GenerationID:   activeGen,
	}, ev, publish, nil
}

func (s *Service) replaceRecordIndexesTx(ctx context.Context, tx pgx.Tx, col *db.Collection, recordID int64, in UpsertInput) error {
	if col.Vector != nil {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s AS v (record_id,embedding) VALUES ($1,$2)
			ON CONFLICT(record_id) DO UPDATE SET embedding=EXCLUDED.embedding
			WHERE v.embedding <> EXCLUDED.embedding`, col.RecordVectorsTable()), recordID, pgvector.NewVector(in.Vector)); err != nil {
			return fmt.Errorf("store record vector: %w", err)
		}
	}
	return s.replaceFieldTermsTx(ctx, tx, col, recordID, in)
}

func (s *Service) replaceLinksTx(ctx context.Context, tx pgx.Tx, srcColID int, srcExtID string, links []LinkInput) error {
	if _, err := tx.Exec(ctx, `DELETE FROM record_links WHERE src_collection_id = $1 AND src_external_id = $2 AND provenance = 'source'`, srcColID, srcExtID); err != nil {
		return err
	}
	for _, ln := range links {
		if ln.TargetExternalID == "" || ln.Relation == "" {
			continue
		}
		dstColID := srcColID
		if ln.TargetCollection != "" {
			if err := tx.QueryRow(ctx, `SELECT id FROM collections WHERE name = $1`, ln.TargetCollection).Scan(&dstColID); err != nil {
				// Ignore dangling cross-collection link if target collection doesn't exist yet
				continue
			}
		}
		w := ln.Weight
		if w <= 0 {
			w = 1.0
		}
		evJSON := "{}"
		if len(ln.Evidence) > 0 {
			if b, err := json.Marshal(ln.Evidence); err == nil {
				evJSON = string(b)
			}
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO record_links (src_collection_id, src_external_id, dst_collection_id, dst_external_id, relation, weight, provenance, evidence)
			VALUES ($1, $2, $3, $4, $5, $6, 'source', $7::jsonb)
			ON CONFLICT (src_collection_id, src_external_id, dst_collection_id, dst_external_id, relation)
			DO UPDATE SET weight = EXCLUDED.weight, evidence = EXCLUDED.evidence`,
			srcColID, srcExtID, dstColID, ln.TargetExternalID, ln.Relation, w, evJSON,
		); err != nil {
			return err
		}
	}
	return nil
}

var (
	wikiLinkRe   = regexp.MustCompile(`\[\[([a-zA-Z0-9._:/-]+)\]\]`)
	delphiURIRef = regexp.MustCompile(`delphi://([a-zA-Z0-9._-]+)/([a-zA-Z0-9._:/-]+)`)
)

func extractInferredLinks(text, selfExternalID string) []LinkInput {
	if strings.TrimSpace(text) == "" {
		return nil
	}
	seen := map[string]bool{}
	var out []LinkInput
	add := func(colName, extID string) {
		extID = strings.TrimRight(strings.TrimSpace(extID), ".,;:!?)")
		colName = strings.TrimSpace(colName)
		if extID == "" || (colName == "" && extID == selfExternalID) {
			return
		}
		key := colName + "|" + extID
		if seen[key] || len(out) >= 32 {
			return
		}
		seen[key] = true
		out = append(out, LinkInput{
			TargetCollection: colName,
			TargetExternalID: extID,
			Relation:         "inferred_ref",
			Weight:           0.7,
		})
	}
	for _, m := range wikiLinkRe.FindAllStringSubmatch(text, -1) {
		raw := m[1]
		if idx := strings.Index(raw, ":"); idx > 0 && idx < len(raw)-1 {
			add(raw[:idx], raw[idx+1:])
		} else {
			add("", raw)
		}
	}
	for _, m := range delphiURIRef.FindAllStringSubmatch(text, -1) {
		add(m[1], m[2])
	}
	return out
}

func (s *Service) replaceInferredLinksTx(ctx context.Context, tx pgx.Tx, srcColID int, srcExtID string, links []LinkInput) error {
	if _, err := tx.Exec(ctx, `DELETE FROM record_links WHERE src_collection_id = $1 AND src_external_id = $2 AND provenance = 'inferred'`, srcColID, srcExtID); err != nil {
		return err
	}
	for _, ln := range links {
		if ln.TargetExternalID == "" || ln.Relation == "" {
			continue
		}
		dstColID := srcColID
		if ln.TargetCollection != "" {
			if err := tx.QueryRow(ctx, `SELECT id FROM collections WHERE name = $1`, ln.TargetCollection).Scan(&dstColID); err != nil {
				continue
			}
		}
		w := ln.Weight
		if w <= 0 {
			w = 0.7
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO record_links (src_collection_id, src_external_id, dst_collection_id, dst_external_id, relation, weight, provenance)
			VALUES ($1, $2, $3, $4, $5, $6, 'inferred')
			ON CONFLICT (src_collection_id, src_external_id, dst_collection_id, dst_external_id, relation)
			DO NOTHING`,
			srcColID, srcExtID, dstColID, ln.TargetExternalID, ln.Relation, w,
		); err != nil {
			return err
		}
	}
	return nil
}

// replaceFieldTermsTx atomically syncs normalized field values & multivalued aliases into record_field_terms_cN
// using the shared fuzzy.ExtractRecordTerms helper (single source of truth with online field reindex).
func (s *Service) replaceFieldTermsTx(ctx context.Context, tx pgx.Tx, col *db.Collection, recordID int64, in UpsertInput) error {
	explicit := make([]fuzzy.TermInput, 0, len(in.FieldTerms))
	for _, ft := range in.FieldTerms {
		explicit = append(explicit, fuzzy.TermInput{
			Field:       ft.Field,
			Value:       ft.Value,
			CanonicalID: ft.CanonicalID,
		})
	}
	rows := fuzzy.ExtractRecordTerms(col, in.Fields, explicit, nil)

	// Always clear prior terms on update so removed aliases never linger
	if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE record_id = $1`, col.FieldTermsTable()), recordID); err != nil {
		return fmt.Errorf("clear field terms: %w", err)
	}
	if len(rows) == 0 {
		return nil
	}
	for _, r := range rows {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			INSERT INTO %s (collection_id, record_id, field_name, raw_value, norm_value, canonical_id)
			VALUES ($1, $2, $3, $4, $5, $6)`, col.FieldTermsTable()),
			col.ID, recordID, r.Field, r.RawValue, r.NormValue, r.CanonicalID,
		); err != nil {
			return fmt.Errorf("insert field term %s: %w", r.Field, err)
		}
	}
	return nil
}

// DeleteRecord performs a version-fenced tombstone delete clearing all searchable text, passages,
// embeddings, derived tags, links, and pending jobs.
func (s *Service) DeleteRecord(ctx context.Context, col *db.Collection, externalID string, sourceEpoch *string, version *int64) (*UpsertOutput, error) {
	if externalID == "" {
		return nil, fmt.Errorf("%w: external_id required", ErrBadRequest)
	}
	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	var epochSeq, writeSeq, activeGen int64
	var activeEpoch string
	if err := tx.QueryRow(ctx, `
		SELECT source_epoch, epoch_seq, COALESCE(active_generation, 0)
		FROM collections
		WHERE id = $1
		FOR SHARE`,
		col.ID,
	).Scan(&activeEpoch, &epochSeq, &activeGen); err != nil {
		return nil, err
	}
	if sourceEpoch != nil && *sourceEpoch != "" && *sourceEpoch != activeEpoch {
		return nil, fmt.Errorf("%w: source_epoch mismatch", ErrConflict)
	}
	if err := tx.QueryRow(ctx, `SELECT nextval('delphi_write_seq')`).Scan(&writeSeq); err != nil {
		return nil, err
	}

	var recID, existingEpoch, existingVer, existingWriteSeq int64
	var existingDeleted bool
	err = tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT id, epoch_seq, version, write_seq, deleted
		FROM %s WHERE external_id = $1 FOR UPDATE`, col.RecordsTable()), externalID,
	).Scan(&recID, &existingEpoch, &existingVer, &existingWriteSeq, &existingDeleted)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	cur := RecordState{Exists: true, Epoch: existingEpoch, Version: existingVer, Deleted: existingDeleted}
	newVer := DeleteVersion(cur, version)
	if DecideDelete(cur, epochSeq, version, false) == VerdictStale {
		return &UpsertOutput{
			ExternalID:     externalID,
			Status:         "ignored_stale",
			Version:        existingVer,
			WriteSeq:       existingWriteSeq,
			LexicalVisible: !existingDeleted,
			SemanticStatus: "skipped",
			GenerationID:   activeGen,
		}, nil
	}

	if err := s.tombstoneRecordTx(ctx, tx, col, recID, externalID, epochSeq, newVer, writeSeq); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	s.Store.ObserveCollectionWriteSeq(col.ID, writeSeq)
	if s.Publisher != nil {
		s.Publisher.PublishRecordIndexed(events.RecordIndexedEvent{
			Collection:    col.Name,
			ExternalID:    externalID,
			Version:       newVer,
			WriteSeq:      writeSeq,
			Deleted:       true,
			SemanticReady: true,
		})
	}
	return &UpsertOutput{
		ExternalID:     externalID,
		Status:         "accepted",
		Version:        newVer,
		WriteSeq:       writeSeq,
		LexicalVisible: false,
		SemanticStatus: "skipped",
		GenerationID:   activeGen,
	}, nil
}

// liveGenerations returns every generation that serves searches or may be promoted to. An edit must reach all of them:
// one that is being built, or kept for rollback, would otherwise bring outdated rows back when it takes over.
func liveGenerations(ctx context.Context, tx pgx.Tx, colID int) ([]int64, error) {
	rows, err := tx.Query(ctx, `
		SELECT id FROM embedding_generations
		WHERE collection_id = $1 AND status IN ('active', 'building', 'ready') ORDER BY id`, colID)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[int64])
}

// deleteVectors removes the vectors of all passages whose column (set_id or record_id) equals id, in every generation.
func deleteVectors(ctx context.Context, tx pgx.Tx, col *db.Collection, column string, id int64) error {
	gens, err := liveGenerations(ctx, tx, col.ID)
	if err != nil {
		return err
	}
	for _, gen := range gens {
		for _, table := range []string{"passage_bits", "passage_vectors"} {
			if _, err := tx.Exec(ctx, fmt.Sprintf(`
				DELETE FROM %s_g%[2]d WHERE generation_id = %[2]d AND passage_id IN (SELECT id FROM %[3]s WHERE %[4]s = $1)`,
				table, gen, col.PassagesTable(), column), id); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Service) tombstoneRecordTx(ctx context.Context, tx pgx.Tx, col *db.Collection, recID int64, externalID string, epochSeq, newVer, writeSeq int64) error {
	if col.Vector != nil {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE record_id=$1`, col.RecordVectorsTable()), recID); err != nil {
			return err
		}
	}
	if col.HasManagedVectors() && col.ActiveGeneration > 0 {
		if err := deleteVectors(ctx, tx, col, "record_id", recID); err != nil {
			return err
		}
	}
	if col.HasPassages() {
		if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE record_id = $1`, col.PassageSetsTable()), recID); err != nil {
			return err
		}
	}
	if _, err := tx.Exec(ctx, fmt.Sprintf(`DELETE FROM %s WHERE record_id = $1`, col.FieldTermsTable()), recID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM record_links WHERE src_collection_id = $1 AND src_external_id = $2`, col.ID, externalID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM jobs WHERE collection_id = $1 AND record_id = $2`, col.ID, recID); err != nil {
		return err
	}
	// Capture pre-delete scope attributes (stripped of title/body/derived/media PII) so scoped
	// change-feed readers receive full tombstones for their own records and zero signal for foreign ones.
	var preRow []byte
	if err := tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT to_jsonb(r) - 'title' - 'body' - 'derived' - 'media'
		FROM %s r WHERE r.id = $1`, col.RecordsTable()), recID).Scan(&preRow); err != nil {
		return fmt.Errorf("snapshot pre-delete row: %w", err)
	}
	_, err := tx.Exec(ctx, fmt.Sprintf(`
		UPDATE %s
		SET deleted = true, epoch_seq = $2, version = $3, write_seq = $4,
		    current_set_id = NULL, title = NULL, body = NULL,
		    fields = '{}'::jsonb, derived = '{}'::jsonb, media = '[]'::jsonb, tags = '{}',
		    group_key = NULL, actor_label = NULL, slot_k1 = NULL, slot_k2 = NULL,
		    slot_k3 = NULL, slot_k4 = NULL, slot_b1 = NULL, slot_b2 = NULL,
		    slot_i1 = NULL, slot_i2 = NULL, updated_at = now()
		WHERE id = $1`, col.RecordsTable()),
		recID, epochSeq, newVer, writeSeq)
	if err != nil {
		return err
	}
	if _, err := db.AppendChangeEventTx(ctx, tx, db.ChangeEvent{
		CollectionID:   col.ID,
		ExternalID:     externalID,
		EventKind:      db.ChangeEventDelete,
		RecordVersion:  newVer,
		RecordWriteSeq: writeSeq,
		PreRow:         preRow,
	}); err != nil {
		return fmt.Errorf("append delete change event: %w", err)
	}
	return nil
}

func (s *Service) GetRecord(ctx context.Context, col *db.Collection, externalID string) (*RecordDetails, error) {
	return s.GetRecordScoped(ctx, col, externalID, nil)
}

// GetRecordScoped fetches a record only if it satisfies the optional mandatory authz scope filter.
// Returns ErrNotFound when the record does not exist or falls outside mandatory scope (prevents existence leaks).
func (s *Service) GetRecordScoped(ctx context.Context, col *db.Collection, externalID string, mandatory *filter.Node) (*RecordDetails, error) {
	compiled, err := filter.CompilePredicateOnly(col, mandatory, "r", "r", 2)
	if err != nil {
		return nil, err
	}
	args := append([]any{externalID}, compiled.Args...)

	var d RecordDetails
	var recID int64
	var fieldsRaw []byte
	err = s.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT r.id, r.external_id, r.parent_external_id, r.epoch_seq, r.version, r.write_seq,
		       r.content_hash, r.meta_hash, r.deleted, r.title, r.body, r.fields, r.tags, r.updated_at
		FROM %s r WHERE r.external_id = $1 AND (%s)`, col.RecordsTable(), compiled.SQL), args...,
	).Scan(
		&recID, &d.ExternalID, &d.ParentExternalID, &d.EpochSeq, &d.Version, &d.WriteSeq,
		&d.ContentHash, &d.MetaHash, &d.Deleted, &d.Title, &d.Text, &fieldsRaw, &d.Tags, &d.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	_ = json.Unmarshal(fieldsRaw, &d.Fields)
	if d.Fields == nil {
		d.Fields = map[string]string{}
	}
	if col.HasPassages() {
		_ = s.Store.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s WHERE record_id = $1`, col.PassagesTable()), recID).Scan(&d.ChunkCount)
	}
	if col.Vector != nil {
		if err := s.Store.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s WHERE record_id = $1`, col.RecordVectorsTable()), recID).Scan(&d.EmbeddedCount); err != nil {
			return nil, err
		}
	} else if col.HasManagedVectors() && col.ActiveGeneration > 0 {
		_ = s.Store.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s WHERE record_id = $1`, col.BitsTable()), recID).Scan(&d.EmbeddedCount)
	}
	return &d, nil
}

// --- Safe 3-Step Sorted-Range Reconciliation ---

type ReconcileSessionState struct {
	SessionID      uuid.UUID
	Collection     string
	EpochSeq       int64
	StartWriteSeq  int64
	Status         string
	ReceivedCount  int64
	PendingDeletes int64
	ExpiresAt      time.Time
}

type ReconcileEntryInput struct {
	ExternalID  string
	Version     int64
	ContentHash string
	MetaHash    string
}

type ReconcilePageOutput struct {
	PageSeq       int
	ReceivedCount int64
	MissingCount  int
	StaleCount    int
	OrphanDelta   int
}

func (s *Service) OpenReconcileSession(ctx context.Context, col *db.Collection, sourceEpoch string, maxDeletePct int) (*ReconcileSessionState, error) {
	if sourceEpoch != col.SourceEpoch {
		return nil, fmt.Errorf("%w: source_epoch mismatch", ErrConflict)
	}
	if maxDeletePct <= 0 {
		maxDeletePct = 20
	}
	id := uuid.New()
	expires := time.Now().UTC().Add(2 * time.Hour)

	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	// Brief FOR UPDATE waits for in-flight FOR SHARE writers to commit so startWriteSeq
	// strictly separates already-committed rows from concurrent writers started afterward.
	var activeEpoch string
	var epochSeq, startWriteSeq int64
	if err := tx.QueryRow(ctx, `SELECT source_epoch, epoch_seq FROM collections WHERE id = $1 FOR UPDATE`, col.ID).Scan(&activeEpoch, &epochSeq); err != nil {
		return nil, err
	}
	if activeEpoch != sourceEpoch {
		return nil, fmt.Errorf("%w: source_epoch mismatch", ErrConflict)
	}
	if err := tx.QueryRow(ctx, `SELECT nextval('delphi_write_seq')`).Scan(&startWriteSeq); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `UPDATE collections SET write_seq = $2, updated_at = now() WHERE id = $1`, col.ID, startWriteSeq); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO reconcile_sessions (id, collection_id, epoch_seq, start_write_seq, max_delete_pct, status, expires_at)
		VALUES ($1, $2, $3, $4, $5, 'open', $6)`,
		id, col.ID, epochSeq, startWriteSeq, maxDeletePct, expires,
	); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &ReconcileSessionState{
		SessionID:     id,
		Collection:    col.Name,
		EpochSeq:      epochSeq,
		StartWriteSeq: startWriteSeq,
		Status:        "open",
		ExpiresAt:     expires,
	}, nil
}

func (s *Service) UploadReconcilePage(ctx context.Context, col *db.Collection, sessionID uuid.UUID, pageSeq int, pageDigest string, entries []ReconcileEntryInput) (*ReconcilePageOutput, error) {
	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	var sessColID int
	var epochSeq, startWriteSeq, receivedCount int64
	var lastExt *string
	var lastPageSeq int
	var status string
	var expiresAt time.Time
	err = tx.QueryRow(ctx, `
		SELECT collection_id, epoch_seq, start_write_seq, last_external_id, last_page_seq, status, received_count, expires_at
		FROM reconcile_sessions WHERE id = $1 FOR UPDATE`, sessionID,
	).Scan(&sessColID, &epochSeq, &startWriteSeq, &lastExt, &lastPageSeq, &status, &receivedCount, &expiresAt)
	if errors.Is(err, pgx.ErrNoRows) || sessColID != col.ID {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if status != "open" || time.Now().UTC().After(expiresAt) {
		return nil, fmt.Errorf("%w: session is %s", ErrConflict, status)
	}

	// Idempotency check on retried pageSeq
	var prevDigest string
	var prevMissing, prevStale, prevOrphan int
	err = tx.QueryRow(ctx, `SELECT page_digest, missing_count, stale_count, orphan_delta FROM reconcile_pages WHERE session_id = $1 AND page_seq = $2`, sessionID, pageSeq).
		Scan(&prevDigest, &prevMissing, &prevStale, &prevOrphan)
	if err == nil {
		if prevDigest == pageDigest {
			return &ReconcilePageOutput{
				PageSeq:       pageSeq,
				ReceivedCount: receivedCount,
				MissingCount:  prevMissing,
				StaleCount:    prevStale,
				OrphanDelta:   prevOrphan,
			}, nil
		}
		return nil, fmt.Errorf("%w: page_seq %d retried with different page_digest", ErrConflict, pageSeq)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if pageSeq != lastPageSeq+1 {
		return nil, fmt.Errorf("%w: expected page_seq %d, got %d", ErrBadRequest, lastPageSeq+1, pageSeq)
	}

	// Verify strict ascending COLLATE "C" order (Go string '<' matches PostgreSQL COLLATE "C" bytewise!)
	entryMap := make(map[string]ReconcileEntryInput, len(entries))
	for i, e := range entries {
		if i > 0 && e.ExternalID <= entries[i-1].ExternalID {
			return nil, fmt.Errorf("%w: entries must be strictly ascending COLLATE C", ErrBadRequest)
		}
		if i == 0 && lastExt != nil && e.ExternalID <= *lastExt {
			return nil, fmt.Errorf("%w: page start %q <= previous page end %q", ErrBadRequest, e.ExternalID, *lastExt)
		}
		entryMap[e.ExternalID] = e
	}

	missing, stale, orphan := 0, 0, 0
	var newLastExt *string = lastExt

	if len(entries) > 0 {
		upper := entries[len(entries)-1].ExternalID
		newLastExt = &upper

		// Fetch existing live rows in (lastExt, upper] with write_seq <= startWriteSeq
		var q string
		var args []any
		if lastExt == nil {
			q = fmt.Sprintf(`SELECT external_id, version, content_hash, meta_hash FROM %s WHERE NOT deleted AND write_seq <= $1 AND (external_id COLLATE "C") <= $2`, col.RecordsTable())
			args = []any{startWriteSeq, upper}
		} else {
			q = fmt.Sprintf(`SELECT external_id, version, content_hash, meta_hash FROM %s WHERE NOT deleted AND write_seq <= $1 AND (external_id COLLATE "C") > $2 AND (external_id COLLATE "C") <= $3`, col.RecordsTable())
			args = []any{startWriteSeq, *lastExt, upper}
		}
		rows, err := tx.Query(ctx, q, args...)
		if err != nil {
			return nil, err
		}
		seenInDB := map[string]struct{}{}
		for rows.Next() {
			var ext, ch, mh string
			var ver int64
			if err := rows.Scan(&ext, &ver, &ch, &mh); err != nil {
				rows.Close()
				return nil, err
			}
			seenInDB[ext] = struct{}{}
			if ent, ok := entryMap[ext]; ok {
				if ver < ent.Version || ch != ent.ContentHash || mh != ent.MetaHash {
					stale++
				}
			} else {
				orphan++
				if _, err := tx.Exec(ctx, `INSERT INTO reconcile_pending_deletes (session_id, external_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, sessionID, ext); err != nil {
					rows.Close()
					return nil, err
				}
			}
		}
		rows.Close()
		for ext := range entryMap {
			if _, ok := seenInDB[ext]; !ok {
				missing++
			}
		}
	}

	receivedCount += int64(len(entries))
	if _, err := tx.Exec(ctx, `
		INSERT INTO reconcile_pages (session_id, page_seq, page_digest, entry_count, missing_count, stale_count, orphan_delta)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`,
		sessionID, pageSeq, pageDigest, len(entries), missing, stale, orphan,
	); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE reconcile_sessions
		SET last_external_id = $2, last_page_seq = $3, received_count = $4, pending_deletes = pending_deletes + $5
		WHERE id = $1`,
		sessionID, newLastExt, pageSeq, receivedCount, orphan,
	); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return &ReconcilePageOutput{
		PageSeq:       pageSeq,
		ReceivedCount: receivedCount,
		MissingCount:  missing,
		StaleCount:    stale,
		OrphanDelta:   orphan,
	}, nil
}

func (s *Service) CommitReconcileSession(ctx context.Context, col *db.Collection, sessionID uuid.UUID, expectedCount int64, overrideMassDelete bool) (*ReconcileSessionState, error) {
	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	// Lock collection row to serialize commit against epoch rotation & concurrent commits
	var colEpochSeq, writeSeq int64
	if err := tx.QueryRow(ctx, `UPDATE collections SET write_seq = nextval('delphi_write_seq'), last_reconciled_at = now(), updated_at = now() WHERE id = $1 RETURNING epoch_seq, write_seq`, col.ID).
		Scan(&colEpochSeq, &writeSeq); err != nil {
		return nil, err
	}

	var sessColID int
	var epochSeq, startWriteSeq, receivedCount int64
	var lastExt *string
	var maxDelPct int
	var status string
	var expiresAt time.Time
	err = tx.QueryRow(ctx, `
		SELECT collection_id, epoch_seq, start_write_seq, last_external_id, max_delete_pct, status, received_count, expires_at
		FROM reconcile_sessions WHERE id = $1 FOR UPDATE`, sessionID,
	).Scan(&sessColID, &epochSeq, &startWriteSeq, &lastExt, &maxDelPct, &status, &receivedCount, &expiresAt)
	if errors.Is(err, pgx.ErrNoRows) || sessColID != col.ID {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if status != "open" || epochSeq != colEpochSeq {
		return nil, fmt.Errorf("%w: session %s is %s or epoch rotated", ErrConflict, sessionID, status)
	}
	if receivedCount != expectedCount {
		return nil, fmt.Errorf("%w: expected_count %d != received_count %d", ErrConflict, expectedCount, receivedCount)
	}

	// Capture remaining tail (lastExt, +inf) with write_seq <= startWriteSeq
	var tailQ string
	var tailArgs []any
	if lastExt == nil {
		tailQ = fmt.Sprintf(`SELECT external_id FROM %s WHERE NOT deleted AND write_seq <= $1`, col.RecordsTable())
		tailArgs = []any{startWriteSeq}
	} else {
		tailQ = fmt.Sprintf(`SELECT external_id FROM %s WHERE NOT deleted AND write_seq <= $1 AND (external_id COLLATE "C") > $2`, col.RecordsTable())
		tailArgs = []any{startWriteSeq, *lastExt}
	}
	tRows, err := tx.Query(ctx, tailQ, tailArgs...)
	if err != nil {
		return nil, err
	}
	var tailExts []string
	for tRows.Next() {
		var ext string
		if err := tRows.Scan(&ext); err != nil {
			tRows.Close()
			return nil, err
		}
		tailExts = append(tailExts, ext)
	}
	tRows.Close()
	for _, ext := range tailExts {
		if _, err := tx.Exec(ctx, `INSERT INTO reconcile_pending_deletes (session_id, external_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`, sessionID, ext); err != nil {
			return nil, err
		}
	}

	// Compute eligible deletions fenced by write_seq <= startWriteSeq (protects concurrent upserts!)
	var totalLive, pendingCount int64
	_ = tx.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s WHERE NOT deleted AND write_seq <= $1`, col.RecordsTable()), startWriteSeq).Scan(&totalLive)
	_ = tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT count(*)
		FROM reconcile_pending_deletes d
		JOIN %s r ON r.external_id = d.external_id
		WHERE d.session_id = $1 AND NOT r.deleted AND r.write_seq <= $2`, col.RecordsTable()),
		sessionID, startWriteSeq,
	).Scan(&pendingCount)

	if !overrideMassDelete && totalLive > 0 && pendingCount*100 > totalLive*int64(maxDelPct) {
		return nil, fmt.Errorf("%w: refusing to delete %d/%d records (exceeds max_delete_pct=%d%%)", ErrMassDeleteStop, pendingCount, totalLive, maxDelPct)
	}

	// Apply version-guarded tombstones strictly to rows with write_seq <= startWriteSeq
	delRows, err := tx.Query(ctx, fmt.Sprintf(`
		SELECT r.id, r.external_id, r.version
		FROM reconcile_pending_deletes d
		JOIN %s r ON r.external_id = d.external_id
		WHERE d.session_id = $1 AND NOT r.deleted AND r.write_seq <= $2
		FOR UPDATE OF r`, col.RecordsTable()), sessionID, startWriteSeq)
	if err != nil {
		return nil, err
	}
	type toDel struct {
		id  int64
		ext string
		ver int64
	}
	var dels []toDel
	for delRows.Next() {
		var d toDel
		if err := delRows.Scan(&d.id, &d.ext, &d.ver); err != nil {
			delRows.Close()
			return nil, err
		}
		dels = append(dels, d)
	}
	delRows.Close()

	for _, d := range dels {
		if err := s.tombstoneRecordTx(ctx, tx, col, d.id, d.ext, colEpochSeq, d.ver+1, writeSeq); err != nil {
			return nil, err
		}
	}

	if _, err := tx.Exec(ctx, `UPDATE reconcile_sessions SET status = 'committed', pending_deletes = $2 WHERE id = $1`, sessionID, len(dels)); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM reconcile_pending_deletes WHERE session_id = $1`, sessionID); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	s.Store.ObserveCollectionWriteSeq(col.ID, writeSeq)

	return &ReconcileSessionState{
		SessionID:      sessionID,
		Collection:     col.Name,
		EpochSeq:       epochSeq,
		StartWriteSeq:  startWriteSeq,
		Status:         "committed",
		ReceivedCount:  receivedCount,
		PendingDeletes: int64(len(dels)),
		ExpiresAt:      expiresAt,
	}, nil
}

func collectMediaModalities(items []MediaInput) []string {
	if len(items) == 0 {
		return []string{}
	}
	seen := make(map[string]bool, len(items))
	out := make([]string, 0, len(items))
	for _, m := range items {
		mod := media.InferModality(m.MimeType, m.Modality)
		if !seen[mod] {
			seen[mod] = true
			out = append(out, mod)
		}
	}
	return out
}

func shouldEnrichMedia(cfg db.EnrichmentConfig, mod string, m MediaInput) bool {
	if strings.EqualFold(strings.TrimSpace(m.Enrich), "never") || strings.TrimSpace(m.URI) == "" {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(m.Enrich), "force") {
		return true
	}
	if media.IsVisualModality(mod) && cfg.AutoCaptionImages {
		return m.Caption == nil || strings.TrimSpace(*m.Caption) == ""
	}
	if (mod == "audio_segment" || mod == "video_segment") && cfg.AutoTranscribeAudio {
		return m.Transcript == nil || strings.TrimSpace(*m.Transcript) == ""
	}
	return false
}

// Helper to suppress unused import warning if strings used later
var _ = strings.TrimSpace
