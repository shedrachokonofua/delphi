package fuzzy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/shedrachokonofua/delphi/internal/db"
)

var ErrRunNotFound = errors.New("field reindex run not found")

const (
	DefaultReindexBatchSize = 200
	MinReindexBatchSize     = 10
	MaxReindexBatchSize     = 1000
)

// TermInput represents one caller-supplied explicit field value or alias.
type TermInput struct {
	Field       string
	Value       string
	CanonicalID string
}

// TermRow is a normalized term row ready to insert into record_field_terms_cN.
type TermRow struct {
	Field       string
	RawValue    string
	NormValue   string
	CanonicalID *string
}

// ExtractRecordTerms is the single source of truth shared by ingest (replaceFieldTermsTx)
// and the online field reindexer. When onlyFields is non-empty, only those field names are emitted.
func ExtractRecordTerms(col *db.Collection, fields map[string]string, explicit []TermInput, onlyFields map[string]bool) []TermRow {
	seen := map[string]bool{}
	var rows []TermRow

	addTerm := func(field, raw, canonID string, def db.FieldDef) {
		field = strings.TrimSpace(field)
		raw = strings.TrimSpace(raw)
		if field == "" || raw == "" {
			return
		}
		if len(onlyFields) > 0 && !onlyFields[field] {
			return
		}
		normVal := Normalize(raw, OptionsFromFieldDef(def))
		if normVal == "" {
			return
		}
		canonID = strings.TrimSpace(canonID)
		key := field + "\x00" + normVal + "\x00" + canonID
		if seen[key] {
			return
		}
		seen[key] = true
		var cp *string
		if canonID != "" {
			c := canonID
			cp = &c
		}
		rows = append(rows, TermRow{Field: field, RawValue: raw, NormValue: normVal, CanonicalID: cp})
	}

	// 1. Explicit FieldTerms (supports multivalued aliases + per-alias canonical_id)
	for _, ft := range explicit {
		def := col.FieldSchema[ft.Field]
		canon := ft.CanonicalID
		if canon == "" && def.Fuzzy != nil && def.Fuzzy.CanonicalField != "" {
			canon = fields[def.Fuzzy.CanonicalField]
		}
		addTerm(ft.Field, ft.Value, canon, def)
	}

	// 2. Declared fuzzy-enabled fields from fields map (scalar string OR JSON string array)
	for fname, def := range col.FieldSchema {
		if !def.IsFuzzyEnabled() {
			continue
		}
		if len(onlyFields) > 0 && !onlyFields[fname] {
			continue
		}
		canon := ""
		if def.Fuzzy != nil && def.Fuzzy.CanonicalField != "" {
			canon = fields[def.Fuzzy.CanonicalField]
		}
		raw, ok := fields[fname]
		if !ok || strings.TrimSpace(raw) == "" {
			continue
		}
		trimmed := strings.TrimSpace(raw)
		if strings.HasPrefix(trimmed, "[") {
			var arr []string
			if err := json.Unmarshal([]byte(trimmed), &arr); err == nil {
				for _, v := range arr {
					addTerm(fname, v, canon, def)
				}
				continue
			}
		}
		addTerm(fname, trimmed, canon, def)
	}

	return rows
}

// ReindexRun captures persisted progress and stats for one online field reindex job.
type ReindexRun struct {
	ID             uuid.UUID  `json:"run_id"`
	Collection     string     `json:"collection"`
	Fields         []string   `json:"fields"`
	Status         string     `json:"status"`
	LastRecordID   int64      `json:"last_record_id"`
	RecordsScanned int64      `json:"records_scanned"`
	RecordsUpdated int64      `json:"records_updated"`
	TermsWritten   int64      `json:"terms_written"`
	Error          string     `json:"error,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	CompletedAt    *time.Time `json:"completed_at,omitempty"`
}

// resolveReindexFields validates requested fields (or returns all fuzzy-enabled fields when empty).
func resolveReindexFields(col *db.Collection, requested []string) ([]string, error) {
	if len(requested) > 0 {
		seen := map[string]bool{}
		out := make([]string, 0, len(requested))
		for _, f := range requested {
			f = strings.TrimSpace(f)
			if f == "" {
				continue
			}
			if _, ok := col.FieldSchema[f]; !ok {
				return nil, fmt.Errorf("%w: undeclared field %q", ErrBadRequest, f)
			}
			if !seen[f] {
				seen[f] = true
				out = append(out, f)
			}
		}
		if len(out) == 0 {
			return nil, fmt.Errorf("%w: no valid fields specified", ErrBadRequest)
		}
		sort.Strings(out)
		return out, nil
	}
	var out []string
	for fname, def := range col.FieldSchema {
		if def.IsFuzzyEnabled() {
			out = append(out, fname)
		}
	}
	sort.Strings(out)
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: collection %q has no fuzzy-enabled fields in field_schema", ErrBadRequest, col.Name)
	}
	return out, nil
}

// EnqueueFieldReindex creates a tracked field_reindex_runs row and optionally enqueues a CAS-leased
// 'reindex_fields' worker job. When sync is true, it executes inline before returning.
func (e *Engine) EnqueueFieldReindex(ctx context.Context, col *db.Collection, requestedFields []string, batchSize int, syncExec bool) (*ReindexRun, error) {
	fields, err := resolveReindexFields(col, requestedFields)
	if err != nil {
		return nil, err
	}
	if batchSize <= 0 {
		batchSize = DefaultReindexBatchSize
	}
	if batchSize < MinReindexBatchSize {
		batchSize = MinReindexBatchSize
	}
	if batchSize > MaxReindexBatchSize {
		batchSize = MaxReindexBatchSize
	}

	runID := uuid.New()
	if _, err := e.Store.Pool.Exec(ctx, `
		INSERT INTO public.field_reindex_runs (id, collection_id, fields, status)
		VALUES ($1, $2, $3, 'pending')`,
		runID, col.ID, fields,
	); err != nil {
		return nil, fmt.Errorf("create field_reindex_run: %w", err)
	}

	if syncExec {
		if err := e.RunFieldReindex(ctx, col.ID, runID, fields, batchSize); err != nil {
			return e.GetReindexRun(ctx, col, runID)
		}
		return e.GetReindexRun(ctx, col, runID)
	}

	payload, _ := json.Marshal(map[string]any{
		"run_id":     runID.String(),
		"fields":     fields,
		"batch_size": batchSize,
	})
	dedupeKey := fmt.Sprintf("reindex_fields:%d:%s", col.ID, runID.String())
	if _, err := e.Store.Pool.Exec(ctx, `
		INSERT INTO public.jobs (priority, job_kind, dedupe_key, collection_id, payload, status)
		VALUES (2, 'reindex_fields', $1, $2, $3::jsonb, 'pending')
		ON CONFLICT (dedupe_key) DO NOTHING`,
		dedupeKey, col.ID, payload,
	); err != nil {
		return nil, fmt.Errorf("enqueue reindex_fields job: %w", err)
	}
	return e.GetReindexRun(ctx, col, runID)
}

// GetReindexRun fetches one tracked field reindex run for a collection.
func (e *Engine) GetReindexRun(ctx context.Context, col *db.Collection, runID uuid.UUID) (*ReindexRun, error) {
	var r ReindexRun
	r.Collection = col.Name
	err := e.Store.Pool.QueryRow(ctx, `
		SELECT id, fields, status, last_record_id, records_scanned, records_updated, terms_written, error, created_at, completed_at
		FROM public.field_reindex_runs
		WHERE id = $1 AND collection_id = $2`,
		runID, col.ID,
	).Scan(&r.ID, &r.Fields, &r.Status, &r.LastRecordID, &r.RecordsScanned, &r.RecordsUpdated, &r.TermsWritten, &r.Error, &r.CreatedAt, &r.CompletedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, err
	}
	if r.Fields == nil {
		r.Fields = []string{}
	}
	return &r, nil
}

// ListReindexRuns lists the most recent field reindex runs for a collection.
func (e *Engine) ListReindexRuns(ctx context.Context, col *db.Collection, limit int) ([]ReindexRun, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	rows, err := e.Store.Pool.Query(ctx, `
		SELECT id, fields, status, last_record_id, records_scanned, records_updated, terms_written, error, created_at, completed_at
		FROM public.field_reindex_runs
		WHERE collection_id = $1
		ORDER BY created_at DESC
		LIMIT $2`,
		col.ID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []ReindexRun{}
	for rows.Next() {
		var r ReindexRun
		r.Collection = col.Name
		if err := rows.Scan(&r.ID, &r.Fields, &r.Status, &r.LastRecordID, &r.RecordsScanned, &r.RecordsUpdated, &r.TermsWritten, &r.Error, &r.CreatedAt, &r.CompletedAt); err != nil {
			return nil, err
		}
		if r.Fields == nil {
			r.Fields = []string{}
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// RunFieldReindex executes a resumable, keyset-paginated online reindex of record_field_terms_cN
// for the given collection and target fields. Only the targeted field_name rows are replaced,
// preserving any caller-supplied explicit field_terms on other fields. Safe alongside live writes.
func (e *Engine) RunFieldReindex(ctx context.Context, colID int, runID uuid.UUID, fields []string, batchSize int) error {
	if batchSize <= 0 {
		batchSize = DefaultReindexBatchSize
	}
	if batchSize > MaxReindexBatchSize {
		batchSize = MaxReindexBatchSize
	}

	failRun := func(runErr error) error {
		msg := runErr.Error()
		if len(msg) > 1024 {
			msg = msg[:1024]
		}
		_, _ = e.Store.Pool.Exec(context.WithoutCancel(ctx), `
			UPDATE public.field_reindex_runs
			SET status = 'failed', error = $2, completed_at = now()
			WHERE id = $1`,
			runID, msg,
		)
		return runErr
	}

	col, err := e.Store.GetCollectionByID(ctx, colID)
	if err != nil {
		return failRun(fmt.Errorf("load collection %d: %w", colID, err))
	}
	targetFields, err := resolveReindexFields(col, fields)
	if err != nil {
		return failRun(err)
	}
	onlySet := make(map[string]bool, len(targetFields))
	for _, f := range targetFields {
		onlySet[f] = true
	}

	// Resume from persisted last_record_id if this job was re-leased after a crash.
	var lastID int64
	if err := e.Store.Pool.QueryRow(ctx, `
		UPDATE public.field_reindex_runs
		SET status = 'running', error = ''
		WHERE id = $1 AND collection_id = $2
		RETURNING last_record_id`,
		runID, col.ID,
	).Scan(&lastID); err != nil {
		return failRun(fmt.Errorf("mark reindex running: %w", err))
	}

	for {
		if err := ctx.Err(); err != nil {
			return failRun(err)
		}

		tx, err := e.Store.Pool.Begin(ctx)
		if err != nil {
			return failRun(err)
		}

		// Lock only this small keyset batch FOR UPDATE so concurrent ingest upserts serialize cleanly.
		rows, err := tx.Query(ctx, fmt.Sprintf(`
			SELECT id, fields
			FROM %s
			WHERE id > $1 AND NOT deleted
			ORDER BY id ASC
			LIMIT $2
			FOR UPDATE`, col.RecordsTable()),
			lastID, batchSize,
		)
		if err != nil {
			_ = tx.Rollback(ctx)
			return failRun(fmt.Errorf("scan records batch: %w", err))
		}

		type recEntry struct {
			id     int64
			fields map[string]string
		}
		batch := make([]recEntry, 0, batchSize)
		batchIDs := make([]int64, 0, batchSize)
		var maxID int64 = lastID

		for rows.Next() {
			var id int64
			var raw []byte
			if err := rows.Scan(&id, &raw); err != nil {
				rows.Close()
				_ = tx.Rollback(ctx)
				return failRun(err)
			}
			flds := map[string]string{}
			if len(raw) > 2 {
				_ = json.Unmarshal(raw, &flds)
			}
			batch = append(batch, recEntry{id: id, fields: flds})
			batchIDs = append(batchIDs, id)
			if id > maxID {
				maxID = id
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			_ = tx.Rollback(ctx)
			return failRun(err)
		}
		rows.Close()

		if len(batch) == 0 {
			_ = tx.Rollback(ctx)
			break
		}

		// Compute desired terms for the batch using the exact shared ingest extractor.
		var toInsert [][]any
		updatedRecs := int64(0)
		for _, rec := range batch {
			terms := ExtractRecordTerms(col, rec.fields, nil, onlySet)
			if len(terms) > 0 {
				updatedRecs++
			}
			for _, tr := range terms {
				toInsert = append(toInsert, []any{
					col.ID, rec.id, tr.Field, tr.RawValue, tr.NormValue, tr.CanonicalID,
				})
			}
		}

		// Delete ONLY the targeted field_name rows for this batch, preserving all other field_terms.
		if _, err := tx.Exec(ctx, fmt.Sprintf(`
			DELETE FROM %s
			WHERE record_id = ANY($1::bigint[]) AND field_name = ANY($2::text[])`,
			col.FieldTermsTable(),
		), batchIDs, targetFields); err != nil {
			_ = tx.Rollback(ctx)
			return failRun(fmt.Errorf("delete old field terms: %w", err))
		}

		termsWritten := int64(0)
		if len(toInsert) > 0 {
			n, err := tx.CopyFrom(
				ctx,
				pgx.Identifier{"public", col.FieldTermsTable()},
				[]string{"collection_id", "record_id", "field_name", "raw_value", "norm_value", "canonical_id"},
				pgx.CopyFromRows(toInsert),
			)
			if err != nil {
				_ = tx.Rollback(ctx)
				return failRun(fmt.Errorf("copy new field terms: %w", err))
			}
			termsWritten = n
		}

		if _, err := tx.Exec(ctx, `
			UPDATE public.field_reindex_runs
			SET last_record_id = $2,
			    records_scanned = records_scanned + $3,
			    records_updated = records_updated + $4,
			    terms_written = terms_written + $5
			WHERE id = $1`,
			runID, maxID, int64(len(batch)), updatedRecs, termsWritten,
		); err != nil {
			_ = tx.Rollback(ctx)
			return failRun(fmt.Errorf("checkpoint reindex progress: %w", err))
		}

		if err := tx.Commit(ctx); err != nil {
			return failRun(fmt.Errorf("commit reindex batch: %w", err))
		}
		lastID = maxID
	}

	// Refresh planner statistics so pg_trgm GIN Bitmap Index Scan is chosen immediately.
	_, _ = e.Store.Pool.Exec(ctx, fmt.Sprintf(`ANALYZE public.%s`, col.FieldTermsTable()))

	if _, err := e.Store.Pool.Exec(ctx, `
		UPDATE public.field_reindex_runs
		SET status = 'completed', completed_at = now()
		WHERE id = $1`,
		runID,
	); err != nil {
		return err
	}
	return nil
}
