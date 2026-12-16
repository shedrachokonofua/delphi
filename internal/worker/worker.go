package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	pgvector "github.com/pgvector/pgvector-go"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/events"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/judge"
	"github.com/shedrachokonofua/delphi/internal/metrics"
)

// EvalExecutor runs an async eval_runs entry (wired from internal/eval to avoid import cycles).
type EvalExecutor interface {
	ExecuteEvalRun(ctx context.Context, runID uuid.UUID) error
}

// Embedder computes 1024-dim embeddings for a batch of input strings.
type Embedder interface {
	Embed(ctx context.Context, model string, inputs []string) ([][]float32, error)
}

// LiteLLMEmbedder calls OpenAI-compatible /v1/embeddings (LiteLLM -> llama-swap qwen3-embedding:0.6b).
type LiteLLMEmbedder struct {
	BaseURL string
	APIKey  string
	Client  *http.Client
}

func NewLiteLLMEmbedder(baseURL, apiKey string) *LiteLLMEmbedder {
	return &LiteLLMEmbedder{
		BaseURL: strings.TrimRight(baseURL, "/"),
		APIKey:  apiKey,
		Client:  &http.Client{Timeout: 30 * time.Second},
	}
}

const (
	embedSubBatchMaxItems = 16
	embedSubBatchMaxChars = 16000
	embedSingleMaxChars   = 24000
	embedMinTruncateChars = 512
)

func (e *LiteLLMEmbedder) Embed(ctx context.Context, model string, inputs []string) ([][]float32, error) {
	if len(inputs) == 0 {
		return nil, nil
	}
	out := make([][]float32, len(inputs))
	for start := 0; start < len(inputs); {
		end := start
		chars := 0
		sub := make([]string, 0, embedSubBatchMaxItems)
		for end < len(inputs) && len(sub) < embedSubBatchMaxItems {
			txt := truncateUTF8(inputs[end], embedSingleMaxChars)
			if len(sub) > 0 && chars+len(txt) > embedSubBatchMaxChars {
				break
			}
			sub = append(sub, txt)
			chars += len(txt)
			end++
		}
		vecs, err := e.embedBatchWithContextFallback(ctx, model, sub)
		if err != nil {
			return nil, err
		}
		for i, v := range vecs {
			out[start+i] = v
		}
		start = end
	}
	return out, nil
}

func (e *LiteLLMEmbedder) embedBatchWithContextFallback(ctx context.Context, model string, sub []string) ([][]float32, error) {
	vecs, err := e.embedBatch(ctx, model, sub)
	if err == nil || !isContextWindowError(err) {
		return vecs, err
	}
	if len(sub) > 1 {
		mid := len(sub) / 2
		left, err := e.embedBatchWithContextFallback(ctx, model, sub[:mid])
		if err != nil {
			return nil, err
		}
		right, err := e.embedBatchWithContextFallback(ctx, model, sub[mid:])
		if err != nil {
			return nil, err
		}
		return append(left, right...), nil
	}
	// Single input exceeded context window (e.g. dense code/JSON/URLs): halve safely until it fits.
	if len(sub) == 1 && len(sub[0]) > embedMinTruncateChars {
		nextLen := len(sub[0]) / 2
		if nextLen < embedMinTruncateChars {
			nextLen = embedMinTruncateChars
		}
		trimmed := truncateUTF8(sub[0], nextLen)
		if len(trimmed) < len(sub[0]) {
			return e.embedBatchWithContextFallback(ctx, model, []string{trimmed})
		}
	}
	return nil, err
}

func isContextWindowError(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "exceed_context_size_error") ||
		strings.Contains(msg, "ContextWindowExceededError") ||
		strings.Contains(msg, "exceeds the available context size")
}

func truncateUTF8(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut]
}

func (e *LiteLLMEmbedder) embedBatch(ctx context.Context, model string, inputs []string) ([][]float32, error) {
	body, _ := json.Marshal(map[string]any{
		"model": model,
		"input": inputs,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.BaseURL+"/v1/embeddings", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+e.APIKey)
	}
	resp, err := e.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("embed status %d: %s", resp.StatusCode, string(raw))
	}
	var parsed struct {
		Data []struct {
			Index     int       `json:"index"`
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("decode embeddings: %w", err)
	}
	out := make([][]float32, len(inputs))
	for _, d := range parsed.Data {
		if d.Index >= 0 && d.Index < len(out) {
			out[d.Index] = d.Embedding
		}
	}
	return out, nil
}

// Scheduler coordinates P0 (interactive search), P1 (fresh ingest), and P2 (backfill) GPU access.
type Scheduler struct {
	Embedder          Embedder
	activeInteractive atomic.Int32
	p0Sem             chan struct{}
}

func NewScheduler(embedder Embedder) *Scheduler {
	return &Scheduler{
		Embedder: embedder,
		p0Sem:    make(chan struct{}, 2),
	}
}

// EmbedInteractive runs a P0 interactive query embedding, signaling P1/P2 workers to yield.
func (s *Scheduler) EmbedInteractive(ctx context.Context, model, queryInstruct, query string) ([]float32, error) {
	s.activeInteractive.Add(1)
	defer s.activeInteractive.Add(-1)

	select {
	case s.p0Sem <- struct{}{}:
		defer func() { <-s.p0Sem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	input := query
	if strings.TrimSpace(queryInstruct) != "" {
		input = fmt.Sprintf("Instruct: %s\nQuery: %s", strings.TrimSpace(queryInstruct), query)
	}
	vecs, err := s.Embedder.Embed(ctx, model, []string{input})
	if err != nil {
		return nil, err
	}
	if len(vecs) == 0 || len(vecs[0]) == 0 {
		return nil, fmt.Errorf("empty embedding returned")
	}
	return vecs[0], nil
}

func (s *Scheduler) InteractiveActive() bool {
	return s.activeInteractive.Load() > 0
}

// Worker processes CAS-leased async embed, derived.* auto-tag, and eval jobs
// without holding DB connections across GPU or external model calls.
type Worker struct {
	Store          *db.Store
	Scheduler      *Scheduler
	Judges         map[string]judge.Judge
	EvalExec       EvalExecutor
	Publisher      events.Publisher
	PollEvery      time.Duration
	Concurrency    int
	EmbedBatchJobs int
	Logger         *slog.Logger
	Metrics        *metrics.Registry
}

func New(store *db.Store, sched *Scheduler, pollEvery time.Duration, logger *slog.Logger) *Worker {
	if pollEvery <= 0 {
		pollEvery = 500 * time.Millisecond
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Worker{
		Store:          store,
		Scheduler:      sched,
		Judges:         map[string]judge.Judge{},
		Publisher:      events.Noop(),
		PollEvery:      pollEvery,
		Concurrency:    1,
		EmbedBatchJobs: embedSubBatchMaxItems,
		Logger:         logger,
	}
}

func (w *Worker) Run(ctx context.Context) {
	n := w.Concurrency
	if n < 1 {
		n = 1
	}
	if n == 1 {
		w.runLoop(ctx)
		return
	}
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			w.runLoop(ctx)
		}()
	}
	wg.Wait()
}

func (w *Worker) runLoop(ctx context.Context) {
	ticker := time.NewTicker(w.PollEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			for {
				if ctx.Err() != nil || w.Scheduler.InteractiveActive() {
					break
				}
				worked, err := w.ProcessOne(ctx)
				if err != nil {
					w.Logger.Warn("embed worker job error", "err", err)
					break
				}
				if !worked {
					break
				}
			}
		}
	}
}

type leasedJob struct {
	id            int64
	jobKind       string
	collectionID  int
	generationID  *int64
	recordID      *int64
	epochSeq      *int64
	recordVersion *int64
	leaseToken    uuid.UUID
	payloadRaw    []byte
}

// ProcessOne claims one pending/expired-lease job (embed, tag, or eval), runs inference outside any DB tx,
// and commits results in a final CAS-fenced transaction.
func (w *Worker) ProcessOne(ctx context.Context) (worked bool, retErr error) {
	leaseToken := uuid.New()
	var job leasedJob

	// Phase 1: Acquire CAS lease (brief DB tx, released before GPU/HTTP call)
	tx, err := w.Store.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	err = tx.QueryRow(ctx, `
		WITH next_job AS (
			SELECT id FROM jobs
			WHERE (
			    (status = 'pending' AND available_at <= now())
			    OR (status = 'processing' AND lease_until < now())
			  )
			ORDER BY priority ASC, available_at ASC, id ASC
			LIMIT 1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE jobs j
		SET status = 'processing',
		    lease_token = $1,
		    lease_until = now() + interval '2 minutes',
		    attempts = attempts + 1
		FROM next_job
		WHERE j.id = next_job.id
		RETURNING j.id, j.job_kind, j.collection_id, j.generation_id, j.record_id, j.epoch_seq, j.record_version, j.payload`,
		leaseToken,
	).Scan(&job.id, &job.jobKind, &job.collectionID, &job.generationID, &job.recordID, &job.epochSeq, &job.recordVersion, &job.payloadRaw)
	if err != nil {
		_ = tx.Rollback(ctx)
		if err == pgx.ErrNoRows {
			return false, nil
		}
		return false, err
	}
	job.leaseToken = leaseToken

	if job.jobKind == "eval" {
		_ = tx.Commit(ctx)
		return true, w.processEvalJob(ctx, job)
	}
	if job.jobKind == "tag" {
		_ = tx.Commit(ctx)
		return true, w.processTagJob(ctx, job)
	}

	leasedCount := 1
	defer func() {
		status := "ok"
		if retErr != nil {
			status = "error"
		}
		for i := 0; i < leasedCount; i++ {
			w.Metrics.IncWorkerJob("embed", status)
		}
	}()

	if job.generationID == nil || job.recordID == nil {
		_, _ = tx.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		_ = tx.Commit(ctx)
		return true, nil
	}
	genID := *job.generationID
	colID := job.collectionID

	// Coalesce up to EmbedBatchJobs-1 sibling embed jobs for the same
	// (collection_id, generation_id) under the same CAS lease token so single-passage
	// records hit GPU batching (~5x higher throughput on large embedders).
	leased := []leasedJob{job}
	maxBatchJobs := w.EmbedBatchJobs
	if maxBatchJobs <= 0 {
		maxBatchJobs = embedSubBatchMaxItems
	}
	if maxBatchJobs > 1 {
		extraRows, err := tx.Query(ctx, `
			WITH next_jobs AS (
				SELECT id FROM jobs
				WHERE job_kind = 'embed'
				  AND collection_id = $2
				  AND generation_id = $3
				  AND record_id IS NOT NULL
				  AND (
				    (status = 'pending' AND available_at <= now())
				    OR (status = 'processing' AND lease_until < now())
				  )
				ORDER BY priority ASC, available_at ASC, id ASC
				LIMIT $4
				FOR UPDATE SKIP LOCKED
			)
			UPDATE jobs j
			SET status = 'processing',
			    lease_token = $1,
			    lease_until = now() + interval '2 minutes',
			    attempts = attempts + 1
			FROM next_jobs
			WHERE j.id = next_jobs.id
			RETURNING j.id, j.job_kind, j.collection_id, j.generation_id, j.record_id, j.epoch_seq, j.record_version, j.payload`,
			leaseToken, colID, genID, maxBatchJobs-1,
		)
		if err != nil {
			_ = tx.Rollback(ctx)
			return true, err
		}
		for extraRows.Next() {
			var ej leasedJob
			if err := extraRows.Scan(&ej.id, &ej.jobKind, &ej.collectionID, &ej.generationID, &ej.recordID, &ej.epochSeq, &ej.recordVersion, &ej.payloadRaw); err != nil {
				extraRows.Close()
				_ = tx.Rollback(ctx)
				return true, err
			}
			ej.leaseToken = leaseToken
			leased = append(leased, ej)
		}
		if err := extraRows.Err(); err != nil {
			extraRows.Close()
			_ = tx.Rollback(ctx)
			return true, err
		}
		extraRows.Close()
		leasedCount = len(leased)
	}

	// Read collection model once for the whole batch.
	var colName, litellmModel string
	if err := tx.QueryRow(ctx, `SELECT c.name, g.litellm_model FROM collections c JOIN embedding_generations g ON g.id = $2 WHERE c.id = $1`, colID, genID).
		Scan(&colName, &litellmModel); err != nil {
		_ = tx.Rollback(ctx)
		return true, err
	}

	recTable := fmt.Sprintf("records_c%d", colID)
	pasTable := fmt.Sprintf("passages_c%d", colID)
	bitsTable := fmt.Sprintf("passage_bits_g%d", genID)
	vecTable := fmt.Sprintf("passage_vectors_g%d", genID)

	type recordMeta struct {
		id         int64
		externalID string
		version    int64
		writeSeq   int64
		title      *string
		groupKey   *string
		k1         *string
		k2         *string
		occurredAt *time.Time
		validFrom  *time.Time
		validUntil *time.Time
		b1         *bool
		tags       []string
		deleted    bool
		curSetID   *int64
	}

	recIDSet := make(map[int64]struct{}, len(leased))
	recIDs := make([]int64, 0, len(leased))
	for _, lj := range leased {
		if lj.recordID == nil {
			continue
		}
		rid := *lj.recordID
		if _, ok := recIDSet[rid]; !ok {
			recIDSet[rid] = struct{}{}
			recIDs = append(recIDs, rid)
		}
	}

	recRows, err := tx.Query(ctx, fmt.Sprintf(`
		SELECT id, external_id, version, write_seq, title, group_key, occurred_at, valid_from, valid_until, slot_k1, slot_k2, slot_b1, tags, deleted, current_set_id
		FROM %s WHERE id = ANY($1)`, recTable), recIDs)
	if err != nil {
		_ = tx.Rollback(ctx)
		return true, err
	}
	recordsByID := make(map[int64]*recordMeta, len(recIDs))
	for recRows.Next() {
		rm := &recordMeta{}
		if err := recRows.Scan(&rm.id, &rm.externalID, &rm.version, &rm.writeSeq, &rm.title, &rm.groupKey, &rm.occurredAt, &rm.validFrom, &rm.validUntil, &rm.k1, &rm.k2, &rm.b1, &rm.tags, &rm.deleted, &rm.curSetID); err != nil {
			recRows.Close()
			_ = tx.Rollback(ctx)
			return true, err
		}
		if rm.tags == nil {
			rm.tags = []string{}
		}
		recordsByID[rm.id] = rm
	}
	if err := recRows.Err(); err != nil {
		recRows.Close()
		_ = tx.Rollback(ctx)
		return true, err
	}
	recRows.Close()

	type liveJob struct {
		job         leasedJob
		rec         *recordMeta
		targetSetID int64
	}
	var liveJobs []liveJob
	var staleJobIDs []int64
	setIDSet := make(map[int64]struct{}, len(leased))
	setIDs := make([]int64, 0, len(leased))

	for _, lj := range leased {
		var payload struct {
			SetID int64 `json:"set_id"`
		}
		_ = json.Unmarshal(lj.payloadRaw, &payload)
		if lj.recordID == nil {
			staleJobIDs = append(staleJobIDs, lj.id)
			continue
		}
		rm := recordsByID[*lj.recordID]
		if rm == nil || rm.deleted || rm.curSetID == nil || (payload.SetID > 0 && *rm.curSetID != payload.SetID) {
			staleJobIDs = append(staleJobIDs, lj.id)
			continue
		}
		sid := *rm.curSetID
		liveJobs = append(liveJobs, liveJob{job: lj, rec: rm, targetSetID: sid})
		if _, ok := setIDSet[sid]; !ok {
			setIDSet[sid] = struct{}{}
			setIDs = append(setIDs, sid)
		}
	}

	if len(staleJobIDs) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM jobs WHERE id = ANY($1) AND lease_token = $2`, staleJobIDs, leaseToken); err != nil {
			_ = tx.Rollback(ctx)
			return true, err
		}
	}

	type pendingPassage struct {
		id        int64
		setID     int64
		inputHash string
		text      string
	}
	passagesBySet := make(map[int64][]pendingPassage, len(setIDs))
	if len(setIDs) > 0 {
		rows, err := tx.Query(ctx, fmt.Sprintf(`
			SELECT p.id, p.set_id, p.chunk_input_hash, p.chunk_text
			FROM %s p
			LEFT JOIN %s v ON v.generation_id = $2 AND v.passage_id = p.id
			WHERE p.set_id = ANY($1) AND v.passage_id IS NULL
			ORDER BY p.set_id, p.chunk_index`, pasTable, vecTable), setIDs, genID)
		if err != nil {
			_ = tx.Rollback(ctx)
			return true, err
		}
		for rows.Next() {
			var pp pendingPassage
			if err := rows.Scan(&pp.id, &pp.setID, &pp.inputHash, &pp.text); err != nil {
				rows.Close()
				_ = tx.Rollback(ctx)
				return true, err
			}
			passagesBySet[pp.setID] = append(passagesBySet[pp.setID], pp)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			_ = tx.Rollback(ctx)
			return true, err
		}
		rows.Close()
	}

	if err := tx.Commit(ctx); err != nil {
		return true, err
	}

	if len(liveJobs) == 0 {
		return true, nil
	}

	// Flatten unique unembedded passages across all live jobs in the batch.
	type embedItem struct {
		pp    pendingPassage
		title string
	}
	seenPassage := make(map[int64]int)
	var items []embedItem
	liveJobIDs := make([]int64, 0, len(liveJobs))
	for _, lj := range liveJobs {
		liveJobIDs = append(liveJobIDs, lj.job.id)
		titleStr := ""
		if lj.rec.title != nil {
			titleStr = *lj.rec.title
		}
		for _, pp := range passagesBySet[lj.targetSetID] {
			if _, ok := seenPassage[pp.id]; !ok {
				seenPassage[pp.id] = len(items)
				items = append(items, embedItem{pp: pp, title: titleStr})
			}
		}
	}

	// Phase 2: Call GPU / LiteLLM completely OUTSIDE any database transaction or connection!
	if len(items) == 0 {
		_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = ANY($1) AND lease_token = $2`, liveJobIDs, leaseToken)
		return true, nil
	}

	inputs := make([]string, len(items))
	for i, it := range items {
		inputs[i] = ingest.FormatEmbedInput(it.title, it.pp.text)
	}
	vecs, err := w.Scheduler.Embedder.Embed(ctx, litellmModel, inputs)
	if err != nil {
		w.failJobs(ctx, liveJobIDs, leaseToken, err.Error())
		return true, fmt.Errorf("embed batch (%d jobs, %d passages, %s): %w", len(liveJobs), len(items), colName, err)
	}

	// Phase 3: Final CAS-fenced publication transaction!
	pubTx, err := w.Store.Pool.Begin(ctx)
	if err != nil {
		return true, err
	}
	defer pubTx.Rollback(ctx)

	validRows, err := pubTx.Query(ctx, fmt.Sprintf(`
		SELECT j.id, r.current_set_id
		FROM jobs j
		JOIN %s r ON r.id = j.record_id
		JOIN embedding_generations g ON g.id = j.generation_id
		WHERE j.id = ANY($1)
		  AND j.lease_token = $2
		  AND r.epoch_seq = j.epoch_seq
		  AND NOT r.deleted
		  AND g.status IN ('active', 'building', 'ready')`, recTable),
		liveJobIDs, leaseToken,
	)
	if err != nil {
		return true, err
	}
	validSetByJob := make(map[int64]int64, len(liveJobs))
	for validRows.Next() {
		var jid int64
		var cset *int64
		if err := validRows.Scan(&jid, &cset); err != nil {
			validRows.Close()
			return true, err
		}
		if cset != nil {
			validSetByJob[jid] = *cset
		}
	}
	if err := validRows.Err(); err != nil {
		validRows.Close()
		return true, err
	}
	validRows.Close()

	insertBitsSQL := fmt.Sprintf(`
		INSERT INTO %s (generation_id, passage_id, record_id, bits, group_key, occurred_at, valid_from, valid_until, slot_k1, slot_k2, slot_b1, tags)
		VALUES ($1,$2,$3,$4::bit(1024),$5,$6,$7,$8,$9,$10,$11,$12)
		ON CONFLICT (generation_id, passage_id) DO NOTHING`, bitsTable)
	insertVecSQL := fmt.Sprintf(`
		INSERT INTO %s (generation_id, passage_id, chunk_input_hash, embedding)
		VALUES ($1,$2,$3,$4)
		ON CONFLICT (generation_id, passage_id) DO NOTHING`, vecTable)

	batch := &pgx.Batch{}
	publishedPassage := make(map[int64]struct{}, len(items))
	var publishedRecs []*recordMeta
	publishedRecSeen := make(map[int64]struct{}, len(liveJobs))

	for _, lj := range liveJobs {
		curSet, ok := validSetByJob[lj.job.id]
		if !ok || curSet != lj.targetSetID {
			continue
		}
		rm := lj.rec
		for _, pp := range passagesBySet[lj.targetSetID] {
			if _, done := publishedPassage[pp.id]; done {
				continue
			}
			idx, ok := seenPassage[pp.id]
			if !ok || idx >= len(vecs) || len(vecs[idx]) == 0 {
				continue
			}
			bits := ingest.BinaryQuantize(vecs[idx])
			hv := pgvector.NewHalfVector(vecs[idx])
			batch.Queue(insertBitsSQL, genID, pp.id, rm.id, bits, rm.groupKey, rm.occurredAt, rm.validFrom, rm.validUntil, rm.k1, rm.k2, rm.b1, rm.tags)
			batch.Queue(insertVecSQL, genID, pp.id, pp.inputHash, hv)
			publishedPassage[pp.id] = struct{}{}
		}
		if _, seen := publishedRecSeen[rm.id]; !seen {
			publishedRecSeen[rm.id] = struct{}{}
			publishedRecs = append(publishedRecs, rm)
		}
	}

	if batch.Len() > 0 {
		br := pubTx.SendBatch(ctx, batch)
		for i := 0; i < batch.Len(); i++ {
			if _, err := br.Exec(); err != nil {
				_ = br.Close()
				return true, fmt.Errorf("publish passage batch: %w", err)
			}
		}
		if err := br.Close(); err != nil {
			return true, fmt.Errorf("close publish batch: %w", err)
		}
	}

	if _, err := pubTx.Exec(ctx, `DELETE FROM jobs WHERE id = ANY($1) AND lease_token = $2`, liveJobIDs, leaseToken); err != nil {
		return true, err
	}
	if err := pubTx.Commit(ctx); err != nil {
		return true, err
	}

	if w.Publisher != nil {
		for _, rm := range publishedRecs {
			w.Publisher.PublishRecordIndexed(events.RecordIndexedEvent{
				Collection:    colName,
				ExternalID:    rm.externalID,
				Version:       rm.version,
				WriteSeq:      rm.writeSeq,
				Deleted:       false,
				SemanticReady: true,
			})
		}
	}
	return true, nil
}

func (w *Worker) processEvalJob(ctx context.Context, job leasedJob) error {
	if w.EvalExec == nil {
		w.failJob(ctx, job.id, job.leaseToken, "eval executor not configured")
		w.Metrics.IncWorkerJob("eval", "error")
		return nil
	}
	var p struct {
		RunID string `json:"run_id"`
	}
	_ = json.Unmarshal(job.payloadRaw, &p)
	runID, err := uuid.Parse(p.RunID)
	if err != nil {
		_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		w.Metrics.IncWorkerJob("eval", "error")
		return err
	}
	if err := w.EvalExec.ExecuteEvalRun(ctx, runID); err != nil {
		w.failJob(ctx, job.id, job.leaseToken, err.Error())
		w.Metrics.IncWorkerJob("eval", "error")
		return err
	}
	_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
	w.Metrics.IncWorkerJob("eval", "ok")
	return nil
}

// processTagJob executes a declarative derived.* classifier (Choice/Noul) via an authorized Judge
// and stores provenance strictly inside records.derived[name] without mutating authoritative source fields.
func (w *Worker) processTagJob(ctx context.Context, job leasedJob) (retErr error) {
	failed := false
	defer func() {
		if failed || retErr != nil {
			w.Metrics.IncWorkerJob("tag", "error")
		} else {
			w.Metrics.IncWorkerJob("tag", "ok")
		}
	}()
	if job.recordID == nil {
		_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		return nil
	}
	var tg db.AutoTaggerConfig
	if err := json.Unmarshal(job.payloadRaw, &tg); err != nil {
		_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		return err
	}
	var egressAllowed bool
	if err := w.Store.Pool.QueryRow(ctx, `SELECT egress_allowed FROM collections WHERE id = $1`, job.collectionID).Scan(&egressAllowed); err != nil {
		return err
	}
	j := w.Judges[tg.Provider]
	if j == nil {
		w.failJob(ctx, job.id, job.leaseToken, fmt.Sprintf("unknown tagger provider %q", tg.Provider))
		failed = true
		return nil
	}
	if j.RequiresEgress() && !egressAllowed {
		w.failJob(ctx, job.id, job.leaseToken, fmt.Sprintf("provider %q blocked by egress_allowed=false", tg.Provider))
		failed = true
		return nil
	}
	cls, ok := j.(judge.Classifier)
	if !ok {
		w.failJob(ctx, job.id, job.leaseToken, fmt.Sprintf("provider %q does not implement Classifier", tg.Provider))
		failed = true
		return nil
	}

	recTable := fmt.Sprintf("records_c%d", job.collectionID)
	var title, body *string
	var deleted bool
	var recVer int64
	if err := w.Store.Pool.QueryRow(ctx, fmt.Sprintf(`SELECT title, body, deleted, version FROM %s WHERE id = $1`, recTable), *job.recordID).
		Scan(&title, &body, &deleted, &recVer); err != nil {
		return err
	}
	if deleted {
		_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		return nil
	}
	txt := ""
	if title != nil {
		txt = *title + "\n"
	}
	if body != nil {
		txt += *body
	}
	res, err := cls.Classify(ctx, judge.ClassifyRequest{Text: txt, Question: tg.Question, Options: tg.Options})
	if err != nil {
		w.failJob(ctx, job.id, job.leaseToken, err.Error())
		return err
	}

	derivedEntry, _ := json.Marshal(map[string]any{
		tg.Name: map[string]any{
			"label":          res.Label,
			"confidence":     res.Confidence,
			"model_rev":      res.ModelRev,
			"rubric_rev":     tg.RubricRev,
			"source_version": recVer,
		},
	})
	pubTx, err := w.Store.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer pubTx.Rollback(ctx)

	var valid bool
	_ = pubTx.QueryRow(ctx, fmt.Sprintf(`
		SELECT EXISTS (
			SELECT 1 FROM jobs j JOIN %s r ON r.id = j.record_id
			WHERE j.id = $1 AND j.lease_token = $2 AND r.epoch_seq = j.epoch_seq AND r.version = j.record_version AND NOT r.deleted
		)`, recTable), job.id, job.leaseToken).Scan(&valid)
	if !valid {
		_, _ = pubTx.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		_ = pubTx.Commit(ctx)
		return nil
	}
	if _, err := pubTx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET derived = derived || $2::jsonb, updated_at = now() WHERE id = $1`, recTable), *job.recordID, derivedEntry); err != nil {
		return err
	}
	if _, err := pubTx.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken); err != nil {
		return err
	}
	return pubTx.Commit(ctx)
}

func (w *Worker) failJob(ctx context.Context, id int64, leaseToken uuid.UUID, msg string) {
	w.failJobs(ctx, []int64{id}, leaseToken, msg)
}

func (w *Worker) failJobs(ctx context.Context, ids []int64, leaseToken uuid.UUID, msg string) {
	if len(ids) == 0 {
		return
	}
	_, _ = w.Store.Pool.Exec(ctx, `
		UPDATE jobs
		SET status = CASE WHEN attempts >= 5 THEN 'failed' ELSE 'pending' END,
		    last_error = $3,
		    lease_token = NULL,
		    lease_until = NULL,
		    available_at = now() + (attempts * interval '5 seconds')
		WHERE id = ANY($1) AND lease_token = $2`,
		ids, leaseToken, msg)
}
