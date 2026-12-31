package tagger

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

var (
	ErrBadRequest  = errors.New("bad tagger backfill request")
	ErrRunNotFound = errors.New("tagger backfill run not found")
	ErrNotFound    = errors.New("record not found")
	ErrLeaseLost   = errors.New("tagger backfill worker lease lost")
)

const (
	DefaultBatchSize = 200
	MinBatchSize     = 10
	MaxBatchSize     = 1000
)

// BackfillRun tracks progress, cancellation, and manual-override skips for one selective reclassification run.
type BackfillRun struct {
	ID                   uuid.UUID `json:"run_id"`
	Collection           string    `json:"collection"`
	Taggers              []string  `json:"taggers"`
	StaleOnly            bool      `json:"stale_only"`
	Status               string    `json:"status"`
	CancelRequested      bool      `json:"cancel_requested"`
	LastRecordID         int64     `json:"last_record_id"`
	RecordsEligible      int64     `json:"records_eligible"`
	RecordsScanned       int64     `json:"records_scanned"`
	RecordsEnqueued      int64     `json:"records_enqueued"`
	RecordsSkippedManual int64     `json:"records_skipped_manual"`
	RecordsCompleted     int64     `json:"records_completed"`
	RecordsFailed        int64     `json:"records_failed"`
	Error                string    `json:"error,omitempty"`
	CreatedAt            time.Time `json:"created_at"`
	CompletedAt          *time.Time `json:"completed_at,omitempty"`
}

// StartRequest configures a selective tagger backfill run.
type StartRequest struct {
	Taggers           []string          `json:"taggers,omitempty"`
	Filter            *filter.Node      `json:"-"`
	StaleOnly         *bool             `json:"stale_only,omitempty"`
	ExpectedModelRevs map[string]string `json:"expected_model_revs,omitempty"`
	BatchSize         int               `json:"batch_size,omitempty"`
	Sync              bool              `json:"sync,omitempty"`
}

// StaleRecordItem describes one record whose derived classification is missing or outdated.
type StaleRecordItem struct {
	ExternalID     string `json:"external_id"`
	RecordVersion  string `json:"record_version"`
	Tagger         string `json:"tagger"`
	Reason         string `json:"reason"`
	CurrentRubric  string `json:"current_rubric,omitempty"`
	ExpectedRubric string `json:"expected_rubric"`
	CurrentModel   string `json:"current_model,omitempty"`
	ExpectedModel  string `json:"expected_model,omitempty"`
}

// StaleReport discloses detected stale classifications alongside cursor pagination and honest coverage counts.
type StaleReport struct {
	Collection string              `json:"collection"`
	Items      []StaleRecordItem   `json:"items" nullable:"false"`
	NextCursor string              `json:"next_cursor,omitempty"`
	HasMore    bool                `json:"has_more"`
	Coverage   db.SemanticCoverage `json:"coverage"`
}

// DetectStaleRequest configures keyset-paginated stale detection.
type DetectStaleRequest struct {
	Mandatory         *filter.Node
	UserFilter        *filter.Node
	TaggerNames       []string
	ExpectedModelRevs map[string]string
	Limit             int
	AfterCursor       string // optional decimal record ID cursor ("" or "0" starts at beginning)
	ExactCount        bool   // opt-in full eligible count (default false to avoid full table scans)
}

// Service manages stale-result detection, selective backfill lifecycles, cancellation, and manual overrides.
type Service struct {
	Store *db.Store
}

func NewService(store *db.Store) *Service {
	return &Service{Store: store}
}

// IsEntryStale reports whether a record's derived[tg.Name] entry requires reclassification.
// Manual human overrides (source == "manual") are NEVER considered stale and are never overwritten.
func IsEntryStale(entry map[string]any, tg db.AutoTaggerConfig, recEpoch, recVersion int64, expectedModelRev string) (bool, string) {
	if entry == nil {
		return true, "missing"
	}
	if src, _ := entry["source"].(string); src == "manual" {
		return false, "manual_preserved"
	}
	if curRubric, _ := entry["rubric_rev"].(string); curRubric != tg.RubricRev {
		return true, "rubric_rev_mismatch"
	}
	if recEpoch > 0 {
		// Only flag source_epoch mismatch when present so pre-upgrade legacy labels are not mass-reclassified.
		if _, present := entry["source_epoch"]; present {
			if se, ok := asInt64(entry["source_epoch"]); !ok || se != recEpoch {
				return true, "source_epoch_stale"
			}
		}
	}
	if sv, ok := asInt64(entry["source_version"]); !ok || sv < recVersion {
		return true, "source_version_stale"
	}
	if expectedModelRev != "" {
		if curModel, _ := entry["model_rev"].(string); curModel != expectedModelRev {
			return true, "model_rev_mismatch"
		}
	}
	return false, "fresh"
}

func decodeDerived(raw []byte) map[string]map[string]any {
	if len(raw) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // preserve full 64-bit bigint source_version / source_epoch precision
	var out map[string]map[string]any
	_ = dec.Decode(&out)
	return out
}

func asInt64(v any) (int64, bool) {
	switch x := v.(type) {
	case int64:
		return x, true
	case int:
		return int64(x), true
	case float64:
		return int64(x), true
	case json.Number:
		n, err := x.Int64()
		return n, err == nil
	case string:
		n, err := strconv.ParseInt(x, 10, 64)
		return n, err == nil
	default:
		return 0, false
	}
}

func resolveTaggers(configured []db.AutoTaggerConfig, requested []string) ([]db.AutoTaggerConfig, []string, error) {
	if len(configured) == 0 {
		return nil, nil, fmt.Errorf("%w: collection has no configured auto_taggers", ErrBadRequest)
	}
	byName := make(map[string]db.AutoTaggerConfig, len(configured))
	for _, tg := range configured {
		if strings.TrimSpace(tg.Name) != "" {
			byName[tg.Name] = tg
		}
	}
	var names []string
	if len(requested) == 0 {
		for name := range byName {
			names = append(names, name)
		}
		sort.Strings(names)
	} else {
		seen := map[string]bool{}
		for _, r := range requested {
			r = strings.TrimSpace(r)
			if r == "" {
				continue
			}
			if _, ok := byName[r]; !ok {
				return nil, nil, fmt.Errorf("%w: unknown tagger %q", ErrBadRequest, r)
			}
			if !seen[r] {
				seen[r] = true
				names = append(names, r)
			}
		}
		sort.Strings(names)
	}
	if len(names) == 0 {
		return nil, nil, fmt.Errorf("%w: no valid taggers selected", ErrBadRequest)
	}
	selected := make([]db.AutoTaggerConfig, len(names))
	for i, n := range names {
		selected[i] = byName[n]
	}
	return selected, names, nil
}

// DetectStale scans the first page of live authorized records (compat wrapper over DetectStalePaged).
func (s *Service) DetectStale(ctx context.Context, col *db.Collection, mandatory, userFilter *filter.Node, taggerNames []string, expectedModelRevs map[string]string, limit int) (*StaleReport, error) {
	return s.DetectStalePaged(ctx, col, DetectStaleRequest{
		Mandatory:         mandatory,
		UserFilter:        userFilter,
		TaggerNames:       taggerNames,
		ExpectedModelRevs: expectedModelRevs,
		Limit:             limit,
		ExactCount:        false,
	})
}

// DetectStalePaged scans live authorized records in (collection_id, id) keyset order with optional exact counting.
func (s *Service) DetectStalePaged(ctx context.Context, col *db.Collection, req DetectStaleRequest) (*StaleReport, error) {
	configured, err := s.Store.GetAutoTaggers(ctx, col.ID)
	if err != nil {
		return nil, err
	}
	selected, _, err := resolveTaggers(configured, req.TaggerNames)
	if err != nil {
		return nil, err
	}
	if err := validateExpectedModelRevs(selected, req.ExpectedModelRevs); err != nil {
		return nil, err
	}
	limit := req.Limit
	if limit <= 0 {
		limit = 200
	}
	if limit > 1000 {
		limit = 1000
	}
	var afterID int64
	if raw := strings.TrimSpace(req.AfterCursor); raw != "" && raw != "0" {
		v, perr := strconv.ParseInt(raw, 10, 64)
		if perr != nil || v < 0 {
			return nil, fmt.Errorf("%w: invalid after_cursor %q", ErrBadRequest, req.AfterCursor)
		}
		afterID = v
	}
	combined := filter.Intersect(req.Mandatory, req.UserFilter)
	compiled, err := filter.CompilePredicateOnly(col, combined, "r", "r", 2)
	if err != nil {
		return nil, err
	}

	var totalEligible int64
	if req.ExactCount {
		cCompiled, cerr := filter.CompilePredicateOnly(col, combined, "r", "r", 1)
		if cerr != nil {
			return nil, cerr
		}
		if err := s.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
			SELECT count(*) FROM %s r WHERE r.collection_id = %d AND NOT r.deleted AND %s`,
			col.RecordsTable(), col.ID, cCompiled.SQL),
			cCompiled.Args...,
		).Scan(&totalEligible); err != nil {
			return nil, err
		}
	}

	args := append([]any{afterID}, compiled.Args...)
	args = append(args, limit+1)
	rows, err := s.Store.Pool.Query(ctx, fmt.Sprintf(`
		SELECT r.id, r.external_id, r.epoch_seq, r.version, r.derived
		FROM %s r
		WHERE r.collection_id = %d AND r.id > $1 AND NOT r.deleted AND %s
		ORDER BY r.collection_id ASC, r.id ASC
		LIMIT $%d`, col.RecordsTable(), col.ID, compiled.SQL, len(args)),
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type scannedRow struct {
		id         int64
		ext        string
		epoch, ver int64
		derivedRaw []byte
	}
	rawRows := make([]scannedRow, 0, min(limit+1, 256))
	for rows.Next() {
		var sr scannedRow
		if err := rows.Scan(&sr.id, &sr.ext, &sr.epoch, &sr.ver, &sr.derivedRaw); err != nil {
			return nil, err
		}
		rawRows = append(rawRows, sr)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	hasMore := len(rawRows) > limit
	if hasMore {
		rawRows = rawRows[:limit]
	}

	items := make([]StaleRecordItem, 0)
	var lastID int64
	for _, sr := range rawRows {
		lastID = sr.id
		derived := decodeDerived(sr.derivedRaw)
		for _, tg := range selected {
			var entry map[string]any
			if derived != nil {
				entry = derived[tg.Name]
			}
			expMod := req.ExpectedModelRevs[tg.Name]
			stale, reason := IsEntryStale(entry, tg, sr.epoch, sr.ver, expMod)
			if !stale {
				continue
			}
			curRub, _ := entry["rubric_rev"].(string)
			curMod, _ := entry["model_rev"].(string)
			items = append(items, StaleRecordItem{
				ExternalID:     sr.ext,
				RecordVersion:  strconv.FormatInt(sr.ver, 10),
				Tagger:         tg.Name,
				Reason:         reason,
				CurrentRubric:  curRub,
				ExpectedRubric: tg.RubricRev,
				CurrentModel:   curMod,
				ExpectedModel:  expMod,
			})
		}
	}
	scanned := int64(len(rawRows))
	nextCursor := ""
	if hasMore && lastID > 0 {
		nextCursor = strconv.FormatInt(lastID, 10)
	}
	cov := db.SemanticCoverage{
		Processed: scanned,
		Limit:     limit,
		Capped:    hasMore,
	}
	if req.ExactCount {
		known := true
		cov.CountsKnown = &known
		cov.Eligible = totalEligible
		if !hasMore && afterID == 0 {
			cov.Capped = totalEligible > scanned
		}
	} else {
		known := false
		cov.CountsKnown = &known
		cov.AddDegradedLeg("coverage_not_computed")
	}
	cov.Finalize()
	return &StaleReport{
		Collection: col.Name,
		Items:      items,
		NextCursor: nextCursor,
		HasMore:    hasMore,
		Coverage:   cov,
	}, nil
}

// StartBackfill creates a tracked tagger_backfill_runs record and either runs inline (Sync=true)
// or enqueues a CAS-leased 'tagger_backfill' worker job.
func (s *Service) StartBackfill(ctx context.Context, col *db.Collection, req StartRequest) (*BackfillRun, error) {
	configured, err := s.Store.GetAutoTaggers(ctx, col.ID)
	if err != nil {
		return nil, err
	}
	selected, names, err := resolveTaggers(configured, req.Taggers)
	if err != nil {
		return nil, err
	}
	if err := validateExpectedModelRevs(selected, req.ExpectedModelRevs); err != nil {
		return nil, err
	}
	staleOnly := true
	if req.StaleOnly != nil {
		staleOnly = *req.StaleOnly
	}
	batchSize := req.BatchSize
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}
	if batchSize < MinBatchSize {
		batchSize = MinBatchSize
	}
	if batchSize > MaxBatchSize {
		batchSize = MaxBatchSize
	}
	var filterJSON []byte
	if req.Filter != nil {
		// Validate filter strictly against collection schema BEFORE creating any run or job row.
		if _, err := filter.CompilePredicateOnly(col, req.Filter, "r", "r", 1); err != nil {
			return nil, err
		}
		filterJSON, err = filter.MarshalNodeJSON(req.Filter)
		if err != nil {
			return nil, fmt.Errorf("%w: marshal filter: %v", ErrBadRequest, err)
		}
	}
	expRevsJSON := "{}"
	if len(req.ExpectedModelRevs) > 0 {
		if b, err := json.Marshal(req.ExpectedModelRevs); err == nil {
			expRevsJSON = string(b)
		}
	}

	runID := uuid.New()
	if req.Sync {
		if _, err := s.Store.Pool.Exec(ctx, `
			INSERT INTO public.tagger_backfill_runs (
				id, collection_id, taggers, filter_json, stale_only, expected_model_revs, status
			) VALUES ($1, $2, $3, $4, $5, $6::jsonb, 'pending')`,
			runID, col.ID, names, filterJSON, staleOnly, expRevsJSON,
		); err != nil {
			return nil, fmt.Errorf("create tagger_backfill_run: %w", err)
		}
		if err := s.RunTaggerBackfill(ctx, col.ID, runID, batchSize, 0, uuid.Nil); err != nil {
			return nil, err
		}
		return s.GetRun(ctx, col, runID)
	}

	// Atomically persist both the pending run and its CAS-leased worker job in one transaction.
	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `
		INSERT INTO public.tagger_backfill_runs (
			id, collection_id, taggers, filter_json, stale_only, expected_model_revs, status
		) VALUES ($1, $2, $3, $4, $5, $6::jsonb, 'pending')`,
		runID, col.ID, names, filterJSON, staleOnly, expRevsJSON,
	); err != nil {
		return nil, fmt.Errorf("create tagger_backfill_run: %w", err)
	}
	payload, _ := json.Marshal(map[string]any{
		"run_id":     runID.String(),
		"batch_size": batchSize,
	})
	dedupeKey := fmt.Sprintf("tagger_backfill:%d:%s", col.ID, runID.String())
	if _, err := tx.Exec(ctx, `
		INSERT INTO public.jobs (priority, job_kind, dedupe_key, collection_id, payload, status)
		VALUES (2, 'tagger_backfill', $1, $2, $3::jsonb, 'pending')
		ON CONFLICT (dedupe_key) DO NOTHING`,
		dedupeKey, col.ID, payload,
	); err != nil {
		return nil, fmt.Errorf("enqueue tagger_backfill job: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return s.GetRun(ctx, col, runID)
}

// RunTaggerBackfill executes a selective, keyset-checkpointed, cancellable backfill run.
// Manual judgments (source == 'manual') are never enqueued and increment records_skipped_manual.
// When jobID > 0, each batch renews and fences writes against (jobID, leaseToken) so reclaimed
// workers cannot overlap or overwrite checkpoints.
func (s *Service) RunTaggerBackfill(ctx context.Context, colID int, runID uuid.UUID, batchSize int, jobID int64, leaseToken uuid.UUID) error {
	if batchSize <= 0 {
		batchSize = DefaultBatchSize
	}
	if batchSize > MaxBatchSize {
		batchSize = MaxBatchSize
	}
	failRun := func(runErr error) error {
		if errors.Is(runErr, ErrLeaseLost) {
			return runErr
		}
		msg := runErr.Error()
		if len(msg) > 1024 {
			msg = msg[:1024]
		}
		_, _ = s.Store.Pool.Exec(context.WithoutCancel(ctx), `
			UPDATE public.tagger_backfill_runs
			SET status = 'failed', error = $2, completed_at = now()
			WHERE id = $1 AND status <> 'cancelled'`,
			runID, msg,
		)
		return runErr
	}
	renewLease := func() error {
		if jobID <= 0 {
			return nil
		}
		tag, rerr := s.Store.Pool.Exec(ctx, `
			UPDATE public.jobs
			SET lease_until = now() + interval '2 minutes'
			WHERE id = $1 AND lease_token = $2 AND status = 'processing'`,
			jobID, leaseToken,
		)
		if rerr != nil {
			return rerr
		}
		if tag.RowsAffected() != 1 {
			return ErrLeaseLost
		}
		return nil
	}
	if err := renewLease(); err != nil {
		return err
	}

	col, err := s.Store.GetCollectionByID(ctx, colID)
	if err != nil {
		return failRun(fmt.Errorf("load collection %d: %w", colID, err))
	}
	configured, err := s.Store.GetAutoTaggers(ctx, colID)
	if err != nil {
		return failRun(err)
	}

	var taggerNames []string
	var filterRaw, expRevsRaw []byte
	var staleOnly, cancelReq bool
	var lastID int64
	if err := s.Store.Pool.QueryRow(ctx, `
		UPDATE public.tagger_backfill_runs
		SET status = CASE WHEN cancel_requested THEN 'cancelled' ELSE 'running' END,
		    completed_at = CASE WHEN cancel_requested THEN now() ELSE completed_at END,
		    error = ''
		WHERE id = $1 AND collection_id = $2
		RETURNING taggers, filter_json, stale_only, expected_model_revs, cancel_requested, last_record_id`,
		runID, col.ID,
	).Scan(&taggerNames, &filterRaw, &staleOnly, &expRevsRaw, &cancelReq, &lastID); err != nil {
		return failRun(fmt.Errorf("mark tagger backfill running: %w", err))
	}
	if cancelReq {
		return nil
	}

	selected, _, err := resolveTaggers(configured, taggerNames)
	if err != nil {
		return failRun(err)
	}
	var userFilter *filter.Node
	if len(filterRaw) > 0 && string(filterRaw) != "null" {
		userFilter, err = filter.UnmarshalNodeJSON(filterRaw)
		if err != nil {
			return failRun(fmt.Errorf("decode backfill filter_json: %w", err))
		}
	}
	expRevs := map[string]string{}
	if len(expRevsRaw) > 0 {
		_ = json.Unmarshal(expRevsRaw, &expRevs)
	}
	compiled, err := filter.CompilePredicateOnly(col, userFilter, "r", "r", 3)
	if err != nil {
		return failRun(err)
	}

	// Snapshot initial eligible count once for progress reporting.
	cntCompiled, err := filter.CompilePredicateOnly(col, userFilter, "r", "r", 1)
	if err != nil {
		return failRun(err)
	}
	var eligible int64
	if err := s.Store.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT count(*) FROM %s r WHERE NOT r.deleted AND %s`, col.RecordsTable(), cntCompiled.SQL), cntCompiled.Args...).Scan(&eligible); err != nil {
		return failRun(fmt.Errorf("count eligible backfill records: %w", err))
	}
	_, _ = s.Store.Pool.Exec(ctx, `UPDATE public.tagger_backfill_runs SET records_eligible = $2 WHERE id = $1`, runID, eligible)

	for {
		if err := ctx.Err(); err != nil {
			return failRun(err)
		}
		if err := renewLease(); err != nil {
			return err
		}
		// Re-read current collection auto_taggers every batch so an older run never overwrites a newer rubric.
		liveConfigured, cerr := s.Store.GetAutoTaggers(ctx, colID)
		if cerr != nil {
			return failRun(cerr)
		}
		liveByName := make(map[string]db.AutoTaggerConfig, len(liveConfigured))
		for _, lt := range liveConfigured {
			liveByName[lt.Name] = lt
		}
		activeSelected := make([]db.AutoTaggerConfig, 0, len(selected))
		for _, tg := range selected {
			if cur, ok := liveByName[tg.Name]; ok && cur.RubricRev == tg.RubricRev {
				activeSelected = append(activeSelected, tg)
			}
		}
		if len(activeSelected) == 0 {
			_, _ = s.Store.Pool.Exec(ctx, `
				UPDATE public.tagger_backfill_runs SET status = 'cancelled', error = 'superseded by newer rubric config', completed_at = now()
				WHERE id = $1 AND status NOT IN ('completed', 'failed')`, runID)
			return nil
		}
		var shouldCancel bool
		if err := s.Store.Pool.QueryRow(ctx, `SELECT cancel_requested FROM public.tagger_backfill_runs WHERE id = $1`, runID).Scan(&shouldCancel); err != nil {
			return failRun(err)
		}
		if shouldCancel {
			_, _ = s.Store.Pool.Exec(ctx, `
				UPDATE public.tagger_backfill_runs SET status = 'cancelled', completed_at = now() WHERE id = $1`, runID)
			return nil
		}

		tx, err := s.Store.Pool.Begin(ctx)
		if err != nil {
			return failRun(err)
		}
		if jobID > 0 {
			// Hold the job row lock for the entire batch transaction so another worker cannot reclaim
			// and overlap checkpoints before this batch commits.
			var locked int64
			err := tx.QueryRow(ctx, `
				SELECT id FROM public.jobs
				WHERE id = $1 AND lease_token = $2 AND status = 'processing'
				FOR UPDATE`,
				jobID, leaseToken,
			).Scan(&locked)
			if errors.Is(err, pgx.ErrNoRows) {
				_ = tx.Rollback(ctx)
				return ErrLeaseLost
			}
			if err != nil {
				_ = tx.Rollback(ctx)
				return failRun(err)
			}
		}
		args := append([]any{lastID, batchSize}, compiled.Args...)
		rows, err := tx.Query(ctx, fmt.Sprintf(`
			SELECT r.id, r.external_id, r.epoch_seq, r.version, r.write_seq, r.derived
			FROM %s r
			WHERE r.collection_id = %d AND r.id > $1 AND NOT r.deleted AND %s
			ORDER BY r.collection_id ASC, r.id ASC
			LIMIT $2`, col.RecordsTable(), col.ID, compiled.SQL), args...)
		if err != nil {
			_ = tx.Rollback(ctx)
			return failRun(err)
		}
		type recRow struct {
			id       int64
			extID    string
			epochSeq int64
			version  int64
			writeSeq int64
			derived  map[string]map[string]any
		}
		batch := make([]recRow, 0, batchSize)
		for rows.Next() {
			var rr recRow
			var dRaw []byte
			if err := rows.Scan(&rr.id, &rr.extID, &rr.epochSeq, &rr.version, &rr.writeSeq, &dRaw); err != nil {
				rows.Close()
				_ = tx.Rollback(ctx)
				return failRun(err)
			}
			rr.derived = decodeDerived(dRaw)
			batch = append(batch, rr)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			_ = tx.Rollback(ctx)
			return failRun(err)
		}
		if len(batch) == 0 {
			_ = tx.Commit(ctx)
			break
		}

		var scanned, enqueued, skippedManual int64
		for _, rr := range batch {
			scanned++
			lastID = rr.id
			for _, tg := range activeSelected {
				var entry map[string]any
				if rr.derived != nil {
					entry = rr.derived[tg.Name]
				}
				if src, _ := entry["source"].(string); src == "manual" {
					skippedManual++
					continue
				}
				if staleOnly {
					stale, _ := IsEntryStale(entry, tg, rr.epochSeq, rr.version, expRevs[tg.Name])
					if !stale {
						continue
					}
				}
				tPayload, _ := json.Marshal(struct {
					db.AutoTaggerConfig
					BackfillRunID string `json:"backfill_run_id"`
				}{
					AutoTaggerConfig: tg,
					BackfillRunID:    runID.String(),
				})
				tKey := fmt.Sprintf("tag:%s:c%d:r%d", tg.Name, col.ID, rr.id)
				jtag, jerr := tx.Exec(ctx, `
					INSERT INTO public.jobs (priority, job_kind, dedupe_key, collection_id, generation_id, record_id, epoch_seq, record_version, payload, status, lease_token, lease_until, attempts, last_error, available_at)
					VALUES (2, 'tag', $1, $2, NULL, $3, $4, $5, $6::jsonb, 'pending', NULL, NULL, 0, '', now())
					ON CONFLICT (dedupe_key) DO UPDATE SET
						epoch_seq = EXCLUDED.epoch_seq,
						record_version = EXCLUDED.record_version,
						payload = EXCLUDED.payload,
						status = 'pending',
						lease_token = NULL,
						lease_until = NULL,
						attempts = 0,
						last_error = '',
						available_at = now()
					WHERE (public.jobs.epoch_seq, public.jobs.record_version) < (EXCLUDED.epoch_seq, EXCLUDED.record_version)
					   OR ((public.jobs.epoch_seq, public.jobs.record_version) = (EXCLUDED.epoch_seq, EXCLUDED.record_version)
					       AND (public.jobs.status <> 'processing'
					            OR COALESCE(public.jobs.payload->>'rubric_rev', '') <> COALESCE(EXCLUDED.payload->>'rubric_rev', '')))`,
					tKey, col.ID, rr.id, rr.epochSeq, rr.version, tPayload,
				)
				if jerr != nil {
					_ = tx.Rollback(ctx)
					return failRun(jerr)
				}
				if jtag.RowsAffected() == 0 {
					continue
				}
				if _, err := db.AppendChangeEventTx(ctx, tx, db.ChangeEvent{
					CollectionID:   col.ID,
					ExternalID:     rr.extID,
					EventKind:      db.ChangeEventRubricInvalidated,
					RecordVersion:  rr.version,
					RecordWriteSeq: rr.writeSeq,
					DerivedKey:     tg.Name,
					RubricRev:      tg.RubricRev,
				}); err != nil {
					_ = tx.Rollback(ctx)
					return failRun(err)
				}
				enqueued++
			}
		}

		if _, err := tx.Exec(ctx, `
			UPDATE public.tagger_backfill_runs
			SET last_record_id = $2,
			    records_scanned = records_scanned + $3,
			    records_enqueued = records_enqueued + $4,
			    records_skipped_manual = records_skipped_manual + $5
			WHERE id = $1`,
			runID, lastID, scanned, enqueued, skippedManual,
		); err != nil {
			_ = tx.Rollback(ctx)
			return failRun(err)
		}
		if err := tx.Commit(ctx); err != nil {
			return failRun(err)
		}
	}

	if err := renewLease(); err != nil {
		return err
	}
	_, err = s.Store.Pool.Exec(ctx, `
		UPDATE public.tagger_backfill_runs
		SET status = CASE WHEN cancel_requested THEN 'cancelled' ELSE 'completed' END,
		    completed_at = now()
		WHERE id = $1`, runID)
	return err
}

// CancelBackfill marks any non-terminal backfill run ('pending', 'running', or 'retrying') for cancellation.
func (s *Service) CancelBackfill(ctx context.Context, col *db.Collection, runID uuid.UUID) (*BackfillRun, error) {
	tag, err := s.Store.Pool.Exec(ctx, `
		UPDATE public.tagger_backfill_runs
		SET cancel_requested = true,
		    status = CASE WHEN status IN ('pending', 'retrying') THEN 'cancelled' ELSE status END,
		    completed_at = CASE WHEN status IN ('pending', 'retrying') THEN now() ELSE completed_at END
		WHERE id = $1 AND collection_id = $2 AND status IN ('pending', 'running', 'retrying')`,
		runID, col.ID,
	)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		// Verify existence before returning current terminal run state.
		return s.GetRun(ctx, col, runID)
	}
	return s.GetRun(ctx, col, runID)
}

func validateExpectedModelRevs(selected []db.AutoTaggerConfig, revs map[string]string) error {
	if len(revs) == 0 {
		return nil
	}
	allowed := make(map[string]bool, len(selected))
	for _, tg := range selected {
		allowed[tg.Name] = true
	}
	for k := range revs {
		if !allowed[k] {
			return fmt.Errorf("%w: unknown tagger %q in expected_model_revs", ErrBadRequest, k)
		}
	}
	return nil
}

// SetManualDerived records a human-verified override at records.derived[key] with source="manual",
// protecting it permanently from future auto-taggers and rubric backfills while enforcing mandatory write scope.
func (s *Service) SetManualDerived(ctx context.Context, col *db.Collection, mandatory *filter.Node, externalID, key, label, note string) error {
	key = strings.TrimSpace(key)
	label = strings.TrimSpace(label)
	if key == "" || label == "" {
		return fmt.Errorf("%w: derived key and label are required", ErrBadRequest)
	}
	compiled, err := filter.CompilePredicateOnly(col, mandatory, "r", "r", 3)
	if err != nil {
		return err
	}
	tx, err := s.Store.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	payload, _ := json.Marshal(map[string]any{
		key: map[string]any{
			"label":      label,
			"confidence": 1.0,
			"source":     "manual",
			"note":       note,
			"updated_at": time.Now().UTC().Format(time.RFC3339),
		},
	})
	args := append([]any{externalID, payload}, compiled.Args...)
	var recVer, writeSeq int64
	err = tx.QueryRow(ctx, fmt.Sprintf(`
		UPDATE %s r
		SET derived = r.derived || $2::jsonb, updated_at = now()
		WHERE r.external_id = $1 AND NOT r.deleted AND %s
		RETURNING r.version, r.write_seq`, col.RecordsTable(), compiled.SQL),
		args...,
	).Scan(&recVer, &writeSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if _, err := db.AppendChangeEventTx(ctx, tx, db.ChangeEvent{
		CollectionID:   col.ID,
		ExternalID:     externalID,
		EventKind:      db.ChangeEventDerivedUpdated,
		RecordVersion:  recVer,
		RecordWriteSeq: writeSeq,
		DerivedKey:     key,
		RubricRev:      "manual",
	}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *Service) GetRun(ctx context.Context, col *db.Collection, runID uuid.UUID) (*BackfillRun, error) {
	var r BackfillRun
	r.Collection = col.Name
	err := s.Store.Pool.QueryRow(ctx, `
		SELECT id, taggers, stale_only, status, cancel_requested, last_record_id,
		       records_eligible, records_scanned, records_enqueued, records_skipped_manual,
		       records_completed, records_failed, error, created_at, completed_at
		FROM public.tagger_backfill_runs
		WHERE id = $1 AND collection_id = $2`,
		runID, col.ID,
	).Scan(&r.ID, &r.Taggers, &r.StaleOnly, &r.Status, &r.CancelRequested, &r.LastRecordID,
		&r.RecordsEligible, &r.RecordsScanned, &r.RecordsEnqueued, &r.RecordsSkippedManual,
		&r.RecordsCompleted, &r.RecordsFailed, &r.Error, &r.CreatedAt, &r.CompletedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, err
	}
	if r.Taggers == nil {
		r.Taggers = []string{}
	}
	return &r, nil
}

func (s *Service) ListRuns(ctx context.Context, col *db.Collection, limit int) ([]BackfillRun, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	rows, err := s.Store.Pool.Query(ctx, `
		SELECT id, taggers, stale_only, status, cancel_requested, last_record_id,
		       records_eligible, records_scanned, records_enqueued, records_skipped_manual,
		       records_completed, records_failed, error, created_at, completed_at
		FROM public.tagger_backfill_runs
		WHERE collection_id = $1
		ORDER BY created_at DESC
		LIMIT $2`,
		col.ID, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []BackfillRun{}
	for rows.Next() {
		var r BackfillRun
		r.Collection = col.Name
		if err := rows.Scan(&r.ID, &r.Taggers, &r.StaleOnly, &r.Status, &r.CancelRequested, &r.LastRecordID,
			&r.RecordsEligible, &r.RecordsScanned, &r.RecordsEnqueued, &r.RecordsSkippedManual,
			&r.RecordsCompleted, &r.RecordsFailed, &r.Error, &r.CreatedAt, &r.CompletedAt); err != nil {
			return nil, err
		}
		if r.Taggers == nil {
			r.Taggers = []string{}
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
