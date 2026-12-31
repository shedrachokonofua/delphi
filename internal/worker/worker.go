package worker

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	pgvector "github.com/pgvector/pgvector-go"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/events"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/judge"
	"github.com/shedrachokonofua/delphi/internal/media"
	"github.com/shedrachokonofua/delphi/internal/metrics"
	"github.com/shedrachokonofua/delphi/internal/telemetry"
	"golang.org/x/sync/singleflight"
)

// EvalExecutor runs an async eval_runs entry (wired from internal/eval to avoid import cycles).
type EvalExecutor interface {
	ExecuteEvalRun(ctx context.Context, runID uuid.UUID) error
}

// LTRExecutor runs an async ltr_train job (wired from internal/ltr to avoid import cycles).
type LTRExecutor interface {
	ExecuteLTRTrain(ctx context.Context, collectionID int, profileName string) error
}

// FieldReindexExecutor runs a resumable online field reindex job (wired from internal/fuzzy to avoid import cycles).
type FieldReindexExecutor interface {
	RunFieldReindex(ctx context.Context, colID int, runID uuid.UUID, fields []string, batchSize int) error
}

// TaggerBackfillExecutor runs a selective, resumable, cancellable tagger backfill run (wired from internal/tagger).
type TaggerBackfillExecutor interface {
	RunTaggerBackfill(ctx context.Context, colID int, runID uuid.UUID, batchSize int, jobID int64, leaseToken uuid.UUID) error
}

// EmbedInput represents one text or multimodal item submitted to /v1/embeddings.
type EmbedInput struct {
	Text         string
	ImageDataURI string
	AudioDataURI string
	VideoDataURI string
	Instruction  string
}

func (e EmbedInput) IsMultimodal() bool {
	return e.ImageDataURI != "" || e.AudioDataURI != "" || e.VideoDataURI != ""
}

// Embedder computes 1024-dim embeddings for a batch of input strings.
type Embedder interface {
	Embed(ctx context.Context, model string, inputs []string) ([][]float32, error)
}

// MultimodalEmbedder extends Embedder with multimodal /v1/embeddings payloads (text + inline data URIs).
type MultimodalEmbedder interface {
	Embedder
	EmbedMultimodal(ctx context.Context, model string, inputs []EmbedInput) ([][]float32, error)
}

// LiteLLMEmbedder calls OpenAI-compatible /v1/embeddings (LiteLLM -> llama-swap qwen3-embedding:0.6b).
// When DirectBaseURL and DirectModels are set, text-only requests for listed aliases bypass LiteLLM
// directly to the local TEI/llama-swap endpoint (avoiding Python float-JSON & spend-log bottlenecks).
type LiteLLMEmbedder struct {
	BaseURL        string
	APIKey         string
	DirectBaseURL  string
	DirectModels   map[string]string
	EncodingFormat string
	Client         *http.Client
}

func NewLiteLLMEmbedder(baseURL, apiKey string) *LiteLLMEmbedder {
	return &LiteLLMEmbedder{
		BaseURL: strings.TrimRight(baseURL, "/"),
		APIKey:  apiKey,
		Client:  &http.Client{Timeout: 30 * time.Second, Transport: telemetry.Transport(http.DefaultTransport)},
	}
}

const (
	embedSubBatchMaxItems       = 16
	embedDirectSubBatchMaxItems = 32
	embedSubBatchMaxChars       = 16000
	embedDirectSubBatchMaxChars = 32000
	embedSingleMaxChars         = 24000
	embedMinTruncateChars       = 512
)

func (e *LiteLLMEmbedder) resolveEndpoint(model string, hasMM bool) (baseURL, apiKey, targetModel string, isDirect bool) {
	if !hasMM && e.DirectBaseURL != "" && len(e.DirectModels) > 0 {
		if upstream, ok := e.DirectModels[model]; ok {
			if upstream == "" {
				upstream = model
			}
			return e.DirectBaseURL, "", upstream, true
		}
	}
	return e.BaseURL, e.APIKey, model, false
}

func (e *LiteLLMEmbedder) Embed(ctx context.Context, model string, inputs []string) ([][]float32, error) {
	if len(inputs) == 0 {
		return nil, nil
	}
	_, _, _, direct := e.resolveEndpoint(model, false)
	maxItems := embedSubBatchMaxItems
	maxChars := embedSubBatchMaxChars
	if direct {
		maxItems = embedDirectSubBatchMaxItems
		maxChars = embedDirectSubBatchMaxChars
	}
	out := make([][]float32, len(inputs))
	for start := 0; start < len(inputs); {
		end := start
		chars := 0
		sub := make([]string, 0, maxItems)
		for end < len(inputs) && len(sub) < maxItems {
			txt := truncateUTF8(inputs[end], embedSingleMaxChars)
			if len(sub) > 0 && chars+len(txt) > maxChars {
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

// EmbedMultimodal embeds a mixed batch of text and multimodal inputs over the single OpenAI/LiteLLM /v1/embeddings contract.
// Pure text batches delegate directly to the fast string-array path.
func (e *LiteLLMEmbedder) EmbedMultimodal(ctx context.Context, model string, inputs []EmbedInput) ([][]float32, error) {
	if len(inputs) == 0 {
		return nil, nil
	}
	hasMM := false
	for _, in := range inputs {
		if in.IsMultimodal() {
			hasMM = true
			break
		}
	}
	if !hasMM {
		strs := make([]string, len(inputs))
		for i, in := range inputs {
			strs[i] = in.Text
		}
		return e.Embed(ctx, model, strs)
	}
	out := make([][]float32, len(inputs))
	for start := 0; start < len(inputs); start += embedSubBatchMaxItems {
		end := min(len(inputs), start+embedSubBatchMaxItems)
		sub := inputs[start:end]
		wire := make([]any, len(sub))
		for i, in := range sub {
			if !in.IsMultimodal() {
				wire[i] = truncateUTF8(in.Text, embedSingleMaxChars)
				continue
			}
			item := map[string]any{}
			if strings.TrimSpace(in.Text) != "" {
				item["text"] = truncateUTF8(in.Text, embedSingleMaxChars)
			}
			if in.ImageDataURI != "" {
				item["image"] = in.ImageDataURI
			}
			if in.AudioDataURI != "" {
				item["audio"] = in.AudioDataURI
			}
			if in.VideoDataURI != "" {
				item["video"] = in.VideoDataURI
			}
			wire[i] = item
		}
		vecs, err := e.embedBatchRaw(ctx, model, wire, true)
		if err != nil {
			return nil, err
		}
		for i, v := range vecs {
			out[start+i] = v
		}
	}
	return out, nil
}

func (e *LiteLLMEmbedder) embedBatch(ctx context.Context, model string, inputs []string) ([][]float32, error) {
	wire := make([]any, len(inputs))
	for i, s := range inputs {
		wire[i] = s
	}
	return e.embedBatchRaw(ctx, model, wire, false)
}

func (e *LiteLLMEmbedder) embedBatchRaw(ctx context.Context, model string, inputs []any, hasMM bool) ([][]float32, error) {
	baseURL, apiKey, targetModel, _ := e.resolveEndpoint(model, hasMM)
	payload := map[string]any{
		"model": targetModel,
		"input": inputs,
	}
	if e.EncodingFormat != "" && !hasMM {
		payload["encoding_format"] = e.EncodingFormat
	}
	body, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/embeddings", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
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
			Index     int             `json:"index"`
			Embedding json.RawMessage `json:"embedding"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("decode embeddings: %w", err)
	}
	out := make([][]float32, len(inputs))
	for _, d := range parsed.Data {
		if d.Index < 0 || d.Index >= len(out) {
			continue
		}
		vec, err := decodeEmbeddingField(d.Embedding)
		if err != nil {
			return nil, fmt.Errorf("decode embedding[%d]: %w", d.Index, err)
		}
		out[d.Index] = vec
	}
	return out, nil
}

func decodeEmbeddingField(raw json.RawMessage) ([]float32, error) {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return nil, nil
	}
	if raw[0] == '"' {
		var b64 string
		if err := json.Unmarshal(raw, &b64); err != nil {
			return nil, err
		}
		buf, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return nil, err
		}
		if len(buf)%4 != 0 {
			return nil, fmt.Errorf("invalid base64 float32 byte length %d", len(buf))
		}
		vec := make([]float32, len(buf)/4)
		for i := range vec {
			vec[i] = math.Float32frombits(binary.LittleEndian.Uint32(buf[i*4 : i*4+4]))
		}
		return vec, nil
	}
	var vec []float32
	if err := json.Unmarshal(raw, &vec); err != nil {
		return nil, err
	}
	return vec, nil
}

// Scheduler coordinates P0 (interactive search), P1 (fresh ingest), and P2 (backfill) GPU access,
// deduplicating concurrent identical interactive query embeddings via singleflight.
type Scheduler struct {
	Embedder          Embedder
	activeInteractive atomic.Int32
	p0Sem             chan struct{}
	sf                singleflight.Group
}

func NewScheduler(embedder Embedder) *Scheduler {
	return &Scheduler{
		Embedder: embedder,
		p0Sem:    make(chan struct{}, 2),
	}
}

// EmbedInteractive runs a P0 interactive query embedding with singleflight deduplication so
// concurrent multi-collection searches (e.g. orion-notes + orion-threads) embed the same query once.
func (s *Scheduler) EmbedInteractive(ctx context.Context, model, queryInstruct, query string) ([]float32, error) {
	input := query
	if strings.TrimSpace(queryInstruct) != "" {
		input = fmt.Sprintf("Instruct: %s\nQuery: %s", strings.TrimSpace(queryInstruct), query)
	}
	sfKey := model + "\x00" + input
	ch := s.sf.DoChan(sfKey, func() (any, error) {
		s.activeInteractive.Add(1)
		defer s.activeInteractive.Add(-1)

		// Detached short timeout so one caller aborting does not poison sibling singleflight waiters. The call
		// shows up in the trace of the search that started it.
		callCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		select {
		case s.p0Sem <- struct{}{}:
			defer func() { <-s.p0Sem }()
		case <-callCtx.Done():
			return nil, callCtx.Err()
		}

		vecs, err := s.Embedder.Embed(callCtx, model, []string{input})
		if err != nil {
			return nil, err
		}
		if len(vecs) == 0 || len(vecs[0]) == 0 {
			return nil, fmt.Errorf("empty embedding returned")
		}
		return vecs[0], nil
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return nil, res.Err
		}
		return res.Val.([]float32), nil
	}
}

// EmbedInteractiveMultimodal runs a P0 multimodal (image/audio/interleaved) query embedding.
func (s *Scheduler) EmbedInteractiveMultimodal(ctx context.Context, model, queryInstruct string, in EmbedInput) ([]float32, error) {
	if !in.IsMultimodal() {
		return s.EmbedInteractive(ctx, model, queryInstruct, in.Text)
	}
	if strings.TrimSpace(queryInstruct) != "" && strings.TrimSpace(in.Text) != "" {
		in.Text = fmt.Sprintf("Instruct: %s\nQuery: %s", strings.TrimSpace(queryInstruct), in.Text)
	}
	s.activeInteractive.Add(1)
	defer s.activeInteractive.Add(-1)

	select {
	case s.p0Sem <- struct{}{}:
		defer func() { <-s.p0Sem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	mme, ok := s.Embedder.(MultimodalEmbedder)
	if !ok {
		return nil, fmt.Errorf("embedder %T does not support multimodal inputs", s.Embedder)
	}
	vecs, err := mme.EmbedMultimodal(ctx, model, []EmbedInput{in})
	if err != nil {
		return nil, err
	}
	if len(vecs) == 0 || len(vecs[0]) == 0 {
		return nil, fmt.Errorf("empty multimodal embedding returned")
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
	EvalExec         EvalExecutor
	LTRExec          LTRExecutor
	FieldReindexExec   FieldReindexExecutor
	TaggerBackfillExec TaggerBackfillExecutor
	Enricher           Enricher
	MediaFetcher   *media.Fetcher
	EnrichSem      chan struct{}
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

	// Phase 1: Acquire CAS lease in a single autocommit statement so idle polls
	// never open a transaction or emit a ROLLBACK.
	err := w.Store.Pool.QueryRow(ctx, `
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
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		return false, err
	}
	job.leaseToken = leaseToken

	if job.jobKind == "eval" {
		return true, w.processEvalJob(ctx, job)
	}
	if job.jobKind == "tag" {
		return true, w.processTagJob(ctx, job)
	}
	if job.jobKind == "enrich" {
		return true, w.processEnrichJob(ctx, job)
	}
	if job.jobKind == "ltr_train" {
		return true, w.processLTRTrainJob(ctx, job)
	}
	if job.jobKind == "reindex_fields" {
		return true, w.processReindexFieldsJob(ctx, job)
	}
	if job.jobKind == "tagger_backfill" {
		return true, w.processTaggerBackfillJob(ctx, job)
	}
	if job.jobKind != "embed" {
		w.failJobTerminal(ctx, job.id, job.leaseToken, fmt.Sprintf("unknown job_kind %q", job.jobKind))
		w.Metrics.IncWorkerJob(job.jobKind, "error")
		return true, fmt.Errorf("unknown job_kind %q", job.jobKind)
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
		_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		return true, nil
	}
	genID := *job.generationID
	colID := job.collectionID

	// Phase 1b: Coalesce sibling embed jobs and read snapshot metadata inside a
	// brief DB transaction, released before any GPU/HTTP call.
	tx, err := w.Store.Pool.Begin(ctx)
	if err != nil {
		w.failJob(ctx, job.id, leaseToken, err.Error())
		return true, err
	}
	txCommitted := false
	defer func() {
		if !txCommitted {
			_ = tx.Rollback(ctx)
			if retErr != nil {
				w.failJob(ctx, job.id, leaseToken, retErr.Error())
			}
		}
	}()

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
			return true, err
		}
		for extraRows.Next() {
			var ej leasedJob
			if err := extraRows.Scan(&ej.id, &ej.jobKind, &ej.collectionID, &ej.generationID, &ej.recordID, &ej.epochSeq, &ej.recordVersion, &ej.payloadRaw); err != nil {
				extraRows.Close()
				return true, err
			}
			ej.leaseToken = leaseToken
			leased = append(leased, ej)
		}
		if err := extraRows.Err(); err != nil {
			extraRows.Close()
			return true, err
		}
		extraRows.Close()
	}

	// Read collection model once for the whole batch.
	var colName, litellmModel string
	if err := tx.QueryRow(ctx, `SELECT c.name, g.litellm_model FROM collections c JOIN embedding_generations g ON g.id = $2 WHERE c.id = $1`, colID, genID).
		Scan(&colName, &litellmModel); err != nil {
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
		return true, err
	}
	recordsByID := make(map[int64]*recordMeta, len(recIDs))
	for recRows.Next() {
		rm := &recordMeta{}
		if err := recRows.Scan(&rm.id, &rm.externalID, &rm.version, &rm.writeSeq, &rm.title, &rm.groupKey, &rm.occurredAt, &rm.validFrom, &rm.validUntil, &rm.k1, &rm.k2, &rm.b1, &rm.tags, &rm.deleted, &rm.curSetID); err != nil {
			recRows.Close()
			return true, err
		}
		if rm.tags == nil {
			rm.tags = []string{}
		}
		recordsByID[rm.id] = rm
	}
	if err := recRows.Err(); err != nil {
		recRows.Close()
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
			return true, err
		}
	}

	type pendingPassage struct {
		id        int64
		setID     int64
		inputHash string
		text      string
		modality  string
		mediaURI  string
		mediaMime string
		mediaSHA  string
	}
	passagesBySet := make(map[int64][]pendingPassage, len(setIDs))
	if len(setIDs) > 0 {
		rows, err := tx.Query(ctx, fmt.Sprintf(`
			SELECT p.id, p.set_id, p.chunk_input_hash, p.chunk_text,
			       COALESCE(p.modality, 'text'), COALESCE(p.media_uri, ''), COALESCE(p.media_mime, ''), COALESCE(p.media_sha256, '')
			FROM %s p
			LEFT JOIN %s v ON v.generation_id = $2 AND v.passage_id = p.id
			WHERE p.set_id = ANY($1) AND (v.passage_id IS NULL OR v.chunk_input_hash IS DISTINCT FROM p.chunk_input_hash)
			ORDER BY p.set_id, p.chunk_index`, pasTable, vecTable), setIDs, genID)
		if err != nil {
			return true, err
		}
		for rows.Next() {
			var pp pendingPassage
			if err := rows.Scan(&pp.id, &pp.setID, &pp.inputHash, &pp.text, &pp.modality, &pp.mediaURI, &pp.mediaMime, &pp.mediaSHA); err != nil {
				rows.Close()
				return true, err
			}
			passagesBySet[pp.setID] = append(passagesBySet[pp.setID], pp)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return true, err
		}
		rows.Close()
	}
	var hashes []string
	for _, pps := range passagesBySet {
		for _, pp := range pps {
			if pp.modality == "text" {
				hashes = append(hashes, pp.inputHash)
			}
		}
	}
	known, err := storedEmbeddings(ctx, tx, genID, hashes)
	if err != nil {
		return true, fmt.Errorf("look up stored embeddings (%s): %w", colName, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return true, err
	}
	txCommitted = true
	leasedCount = len(leased)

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

	// The model reads each new text once. sameAs points an item at the earlier one with the same text.
	vecs := make([][]float32, len(items))
	sameAs := map[int]int{}
	firstWith := map[string]int{}
	var toEmbed []int
	var embedInputs []EmbedInput
	hasMM := false
	for i, it := range items {
		if it.pp.modality == "text" {
			if vec, ok := known[it.pp.inputHash]; ok {
				vecs[i] = vec
				continue
			}
			if first, ok := firstWith[it.pp.inputHash]; ok {
				sameAs[i] = first
				continue
			}
			firstWith[it.pp.inputHash] = i
		}
		ei := EmbedInput{Text: ingest.FormatEmbedInput(it.title, it.pp.text)}
		if it.pp.modality != "" && it.pp.modality != "text" && it.pp.mediaURI != "" && w.MediaFetcher != nil {
			blob, ferr := w.MediaFetcher.Fetch(ctx, it.pp.mediaURI, it.pp.mediaMime, it.pp.mediaSHA)
			if ferr != nil {
				w.failJobs(ctx, liveJobIDs, leaseToken, ferr.Error())
				return true, fmt.Errorf("fetch media for embed (%s): %w", colName, ferr)
			}
			if media.IsVisualModality(it.pp.modality) {
				norm, mime, _, _, nerr := media.NormalizeImage(blob.Data, blob.MimeType, media.DefaultEmbedMaxEdge)
				if nerr != nil {
					w.failJobs(ctx, liveJobIDs, leaseToken, nerr.Error())
					return true, fmt.Errorf("normalize image (%s): %w", colName, nerr)
				}
				ei.ImageDataURI = media.ToDataURI(mime, norm)
				hasMM = true
			} else if it.pp.modality == "audio_segment" {
				ei.AudioDataURI = media.ToDataURI(blob.MimeType, blob.Data)
				hasMM = true
			} else if it.pp.modality == "video_segment" {
				ei.VideoDataURI = media.ToDataURI(blob.MimeType, blob.Data)
				hasMM = true
			}
		}
		toEmbed = append(toEmbed, i)
		embedInputs = append(embedInputs, ei)
	}
	var fresh [][]float32
	if len(toEmbed) == 0 {
		// Everything is known already.
	} else if hasMM {
		if mme, ok := w.Scheduler.Embedder.(MultimodalEmbedder); ok {
			fresh, err = mme.EmbedMultimodal(ctx, litellmModel, embedInputs)
		} else {
			plain := make([]string, len(embedInputs))
			for i, ei := range embedInputs {
				plain[i] = ei.Text
			}
			fresh, err = w.Scheduler.Embedder.Embed(ctx, litellmModel, plain)
		}
	} else {
		plain := make([]string, len(embedInputs))
		for i, ei := range embedInputs {
			plain[i] = ei.Text
		}
		fresh, err = w.Scheduler.Embedder.Embed(ctx, litellmModel, plain)
	}
	if err != nil {
		w.failJobs(ctx, liveJobIDs, leaseToken, err.Error())
		return true, fmt.Errorf("embed batch (%d jobs, %d passages, %s): %w", len(liveJobs), len(toEmbed), colName, err)
	}
	for n, i := range toEmbed {
		if n < len(fresh) {
			vecs[i] = fresh[n]
		}
	}
	for i, first := range sameAs {
		vecs[i] = vecs[first]
	}
	w.Metrics.AddEmbeddings(len(toEmbed), len(items)-len(toEmbed))

	// Phase 3: Final CAS-fenced publication transaction!
	pubTx, err := w.beginPublish(ctx, recTable, recIDs)
	if err != nil {
		return true, err
	}
	defer pubTx.Rollback(ctx)

	// The records may have been edited while the model ran. They cannot change any more, so read what goes beside
	// the vectors again.
	recRows, err = pubTx.Query(ctx, fmt.Sprintf(`
		SELECT id, group_key, occurred_at, valid_from, valid_until, slot_k1, slot_k2, slot_b1, tags
		FROM %s WHERE id = ANY($1)`, recTable), recIDs)
	if err != nil {
		return true, err
	}
	for recRows.Next() {
		var cur recordMeta
		if err := recRows.Scan(&cur.id, &cur.groupKey, &cur.occurredAt, &cur.validFrom, &cur.validUntil, &cur.k1, &cur.k2, &cur.b1, &cur.tags); err != nil {
			recRows.Close()
			return true, err
		}
		if rm := recordsByID[cur.id]; rm != nil {
			rm.groupKey, rm.occurredAt, rm.validFrom, rm.validUntil = cur.groupKey, cur.occurredAt, cur.validFrom, cur.validUntil
			rm.k1, rm.k2, rm.b1 = cur.k1, cur.k2, cur.b1
			if cur.tags != nil {
				rm.tags = cur.tags
			}
		}
	}
	if err := recRows.Err(); err != nil {
		return true, err
	}
	passageIDs := make([]int64, 0, len(items))
	for _, it := range items {
		passageIDs = append(passageIDs, it.pp.id)
	}
	tokenRows, err := pubTx.Query(ctx, fmt.Sprintf(`SELECT id, filter_tokens FROM %s WHERE id = ANY($1)`, pasTable), passageIDs)
	if err != nil {
		return true, err
	}
	filterTokens := make(map[int64][]int32, len(items))
	for tokenRows.Next() {
		var id int64
		var tokens string
		if err := tokenRows.Scan(&id, &tokens); err != nil {
			tokenRows.Close()
			return true, err
		}
		filterTokens[id] = filter.TokenIDs(tokens)
	}
	if err := tokenRows.Err(); err != nil {
		return true, err
	}

	validRows, err := pubTx.Query(ctx, fmt.Sprintf(`
		SELECT j.id, r.current_set_id, g.status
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
	genStatusByJob := make(map[int64]string, len(liveJobs))
	for validRows.Next() {
		var jid int64
		var cset *int64
		var gstatus string
		if err := validRows.Scan(&jid, &cset, &gstatus); err != nil {
			validRows.Close()
			return true, err
		}
		if cset != nil {
			validSetByJob[jid] = *cset
			genStatusByJob[jid] = gstatus
		}
	}
	if err := validRows.Err(); err != nil {
		validRows.Close()
		return true, err
	}
	validRows.Close()

	insertBitsSQL := fmt.Sprintf(`
		INSERT INTO %s (generation_id, passage_id, record_id, bits, group_key, occurred_at, valid_from, valid_until, slot_k1, slot_k2, slot_b1, tags, modality, filter_tokens)
		VALUES ($1,$2,$3,$4::bit(1024),$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
		ON CONFLICT (generation_id, passage_id) DO UPDATE SET
			bits = EXCLUDED.bits,
			group_key = EXCLUDED.group_key,
			occurred_at = EXCLUDED.occurred_at,
			valid_from = EXCLUDED.valid_from,
			valid_until = EXCLUDED.valid_until,
			slot_k1 = EXCLUDED.slot_k1,
			slot_k2 = EXCLUDED.slot_k2,
			slot_b1 = EXCLUDED.slot_b1,
			tags = EXCLUDED.tags,
			modality = EXCLUDED.modality,
			filter_tokens = EXCLUDED.filter_tokens`, bitsTable)
	insertVecSQL := fmt.Sprintf(`
		INSERT INTO %s (generation_id, passage_id, chunk_input_hash, embedding)
		VALUES ($1,$2,$3,$4)
		ON CONFLICT (generation_id, passage_id) DO UPDATE SET
			chunk_input_hash = EXCLUDED.chunk_input_hash,
			embedding = EXCLUDED.embedding`, vecTable)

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
			mod := pp.modality
			if mod == "" {
				mod = "text"
			}
			batch.Queue(insertBitsSQL, genID, pp.id, rm.id, bits, rm.groupKey, rm.occurredAt, rm.validFrom, rm.validUntil, rm.k1, rm.k2, rm.b1, rm.tags, mod, filterTokens[pp.id])
			batch.Queue(insertVecSQL, genID, pp.id, pp.inputHash, hv)
			publishedPassage[pp.id] = struct{}{}
		}
		if genStatusByJob[lj.job.id] == "active" {
			if _, seen := publishedRecSeen[rm.id]; !seen {
				publishedRecSeen[rm.id] = struct{}{}
				publishedRecs = append(publishedRecs, rm)
			}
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
	for _, rm := range publishedRecs {
		if _, err := db.AppendChangeEventTx(ctx, pubTx, db.ChangeEvent{
			CollectionID:   colID,
			ExternalID:     rm.externalID,
			EventKind:      db.ChangeEventSemanticReady,
			RecordVersion:  rm.version,
			RecordWriteSeq: rm.writeSeq,
		}); err != nil {
			return true, fmt.Errorf("append semantic_ready change event: %w", err)
		}
	}
	if err := pubTx.Commit(ctx); err != nil {
		return true, err
	}

	if w.Publisher != nil {
		for _, rm := range publishedRecs {
			w.Publisher.PublishRecordIndexed(events.RecordIndexedEvent{
				Collection:    colName,
				ExternalID:    rm.externalID,
				EventKind:     db.ChangeEventSemanticReady,
				Version:       rm.version,
				WriteSeq:      rm.writeSeq,
				Deleted:       false,
				SemanticReady: true,
			})
		}
	}
	return true, nil
}

const (
	publishLockTries = 50
	publishLockPause = 100 * time.Millisecond
)

// beginPublish starts the transaction that stores embeddings and locks their records against edits, so the vectors
// cannot miss a metadata change. It never waits while holding a lock, because a batch of edits that holds some of the
// same records in another order would then deadlock. Instead it lets go and tries again.
func (w *Worker) beginPublish(ctx context.Context, recTable string, recIDs []int64) (pgx.Tx, error) {
	for try := 1; ; try++ {
		tx, err := w.Store.Pool.Begin(ctx)
		if err != nil {
			return nil, err
		}
		_, err = tx.Exec(ctx, fmt.Sprintf(`SELECT 1 FROM %s WHERE id = ANY($1) FOR SHARE NOWAIT`, recTable), recIDs)
		if err == nil {
			return tx, nil
		}
		_ = tx.Rollback(ctx)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "55P03" || try == publishLockTries {
			return nil, fmt.Errorf("lock records to publish embeddings: %w", err)
		}
		select {
		case <-time.After(publishLockPause):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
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

func (w *Worker) processLTRTrainJob(ctx context.Context, job leasedJob) error {
	if w.LTRExec == nil {
		w.failJob(ctx, job.id, job.leaseToken, "ltr executor not configured")
		w.Metrics.IncWorkerJob("ltr_train", "error")
		return nil
	}
	var p struct {
		Profile string `json:"profile"`
	}
	_ = json.Unmarshal(job.payloadRaw, &p)
	if p.Profile == "" {
		p.Profile = "default"
	}
	if err := w.LTRExec.ExecuteLTRTrain(ctx, job.collectionID, p.Profile); err != nil {
		w.failJob(ctx, job.id, job.leaseToken, err.Error())
		w.Metrics.IncWorkerJob("ltr_train", "error")
		return err
	}
	_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
	w.Metrics.IncWorkerJob("ltr_train", "ok")
	return nil
}

func (w *Worker) processReindexFieldsJob(ctx context.Context, job leasedJob) error {
	if w.FieldReindexExec == nil {
		w.failJob(ctx, job.id, job.leaseToken, "field reindex executor not configured")
		w.Metrics.IncWorkerJob("reindex_fields", "error")
		return nil
	}
	var p struct {
		RunID     string   `json:"run_id"`
		Fields    []string `json:"fields"`
		BatchSize int      `json:"batch_size"`
	}
	_ = json.Unmarshal(job.payloadRaw, &p)
	runID, err := uuid.Parse(p.RunID)
	if err != nil {
		_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		w.Metrics.IncWorkerJob("reindex_fields", "error")
		return err
	}
	if err := w.FieldReindexExec.RunFieldReindex(ctx, job.collectionID, runID, p.Fields, p.BatchSize); err != nil {
		w.failJob(ctx, job.id, job.leaseToken, err.Error())
		w.Metrics.IncWorkerJob("reindex_fields", "error")
		return err
	}
	_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
	w.Metrics.IncWorkerJob("reindex_fields", "ok")
	return nil
}

func (w *Worker) processTaggerBackfillJob(ctx context.Context, job leasedJob) error {
	if w.TaggerBackfillExec == nil {
		w.failJob(ctx, job.id, job.leaseToken, "tagger backfill executor not configured")
		w.Metrics.IncWorkerJob("tagger_backfill", "error")
		return nil
	}
	var p struct {
		RunID     string `json:"run_id"`
		BatchSize int    `json:"batch_size"`
	}
	_ = json.Unmarshal(job.payloadRaw, &p)
	runID, err := uuid.Parse(p.RunID)
	if err != nil {
		_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		w.Metrics.IncWorkerJob("tagger_backfill", "error")
		return err
	}
	if err := w.TaggerBackfillExec.RunTaggerBackfill(ctx, job.collectionID, runID, p.BatchSize, job.id, job.leaseToken); err != nil {
		terminal := w.failJobTerminal(ctx, job.id, job.leaseToken, err.Error())
		if terminal {
			_, _ = w.Store.Pool.Exec(context.WithoutCancel(ctx), `
				UPDATE public.tagger_backfill_runs
				SET status = CASE WHEN status = 'cancelled' THEN 'cancelled' ELSE 'failed' END, error = $2, completed_at = now()
				WHERE id = $1`, runID, err.Error())
		} else {
			_, _ = w.Store.Pool.Exec(context.WithoutCancel(ctx), `
				UPDATE public.tagger_backfill_runs
				SET status = CASE WHEN cancel_requested THEN 'cancelled' ELSE 'retrying' END, error = $2
				WHERE id = $1 AND status NOT IN ('cancelled', 'completed', 'failed')`, runID, err.Error())
		}
		w.Metrics.IncWorkerJob("tagger_backfill", "error")
		return err
	}
	_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
	w.Metrics.IncWorkerJob("tagger_backfill", "ok")
	return nil
}

// processTagJob executes a declarative derived.* classifier (Choice/Noul) via an authorized Judge
// and stores provenance strictly inside records.derived[name] without mutating authoritative source fields
// or overwriting manual judgments (source == 'manual').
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
	var meta struct {
		BackfillRunID string `json:"backfill_run_id"`
	}
	_ = json.Unmarshal(job.payloadRaw, &meta)
	var backfillID *uuid.UUID
	if meta.BackfillRunID != "" {
		if parsed, perr := uuid.Parse(meta.BackfillRunID); perr == nil {
			backfillID = &parsed
		}
	}
	bumpBackfill := func(col string) {
		if backfillID == nil {
			return
		}
		_, _ = w.Store.Pool.Exec(ctx, fmt.Sprintf(`UPDATE public.tagger_backfill_runs SET %s = %s + 1 WHERE id = $1`, col, col), *backfillID)
	}
	failTagJob := func(msg string) {
		if w.failJobTerminal(ctx, job.id, job.leaseToken, msg) {
			bumpBackfill("records_failed")
		}
	}
	var egressAllowed bool
	if err := w.Store.Pool.QueryRow(ctx, `SELECT egress_allowed FROM collections WHERE id = $1`, job.collectionID).Scan(&egressAllowed); err != nil {
		return err
	}
	j := w.Judges[tg.Provider]
	if j == nil {
		failTagJob(fmt.Sprintf("unknown tagger provider %q", tg.Provider))
		failed = true
		return nil
	}
	if j.RequiresEgress() && !egressAllowed {
		failTagJob(fmt.Sprintf("provider %q blocked by egress_allowed=false", tg.Provider))
		failed = true
		return nil
	}
	cls, ok := j.(judge.Classifier)
	if !ok {
		failTagJob(fmt.Sprintf("provider %q does not implement Classifier", tg.Provider))
		failed = true
		return nil
	}

	recTable := fmt.Sprintf("records_c%d", job.collectionID)
	var title, body *string
	var deleted bool
	var recEpoch, recVer int64
	var existingSource string
	if err := w.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT title, body, deleted, epoch_seq, version, COALESCE(derived->$2->>'source', 'auto')
		FROM %s WHERE id = $1`, recTable), *job.recordID, tg.Name).
		Scan(&title, &body, &deleted, &recEpoch, &recVer, &existingSource); err != nil {
		return err
	}
	if deleted {
		_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		return nil
	}
	// Preserve manual human judgments without wasting model inference.
	if existingSource == "manual" {
		_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		bumpBackfill("records_skipped_manual")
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
		failTagJob(err.Error())
		return err
	}

	derivedEntry, _ := json.Marshal(map[string]any{
		tg.Name: map[string]any{
			"label":          res.Label,
			"confidence":     res.Confidence,
			"model_rev":      res.ModelRev,
			"rubric_rev":     tg.RubricRev,
			"source_epoch":   recEpoch,
			"source_version": recVer,
			"source":         "auto",
		},
	})
	pubTx, err := w.Store.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer pubTx.Rollback(ctx)

	// Match ingest's lock order (record -> job) to eliminate 40P01 deadlocks structurally!
	var colName, extID string
	var writeSeq, activeGen, lockEpoch, lockVer int64
	var curSource string
	var autoTaggersRaw []byte
	recLockErr := pubTx.QueryRow(ctx, fmt.Sprintf(`
		SELECT c.name, c.auto_taggers, r.external_id, r.write_seq, COALESCE(c.active_generation, 0), r.epoch_seq, r.version, COALESCE(r.derived->$2->>'source', 'auto')
		FROM %s r
		JOIN collections c ON c.id = r.collection_id
		WHERE r.id = $1 AND NOT r.deleted
		FOR UPDATE OF r`, recTable), *job.recordID, tg.Name).
		Scan(&colName, &autoTaggersRaw, &extID, &writeSeq, &activeGen, &lockEpoch, &lockVer, &curSource)
	if errors.Is(recLockErr, pgx.ErrNoRows) {
		_, _ = pubTx.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		return pubTx.Commit(ctx)
	}
	if recLockErr != nil {
		return recLockErr
	}
	var jobEpoch, jobVer int64
	jobLockErr := pubTx.QueryRow(ctx, `
		SELECT epoch_seq, record_version FROM jobs
		WHERE id = $1 AND lease_token = $2
		FOR UPDATE`, job.id, job.leaseToken).Scan(&jobEpoch, &jobVer)
	if errors.Is(jobLockErr, pgx.ErrNoRows) {
		return pubTx.Commit(ctx) // lease lost or superseded by newer rubric backfill
	}
	if jobLockErr != nil {
		return jobLockErr
	}
	// Verify record revision matches job AND tagger's rubric_rev is still active in collection config.
	if lockEpoch != jobEpoch || lockVer != jobVer {
		_, _ = pubTx.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		return pubTx.Commit(ctx)
	}
	var liveTaggers []db.AutoTaggerConfig
	_ = json.Unmarshal(autoTaggersRaw, &liveTaggers)
	rubricCurrent := false
	for _, lt := range liveTaggers {
		if lt.Name == tg.Name && lt.RubricRev == tg.RubricRev {
			rubricCurrent = true
			break
		}
	}
	if !rubricCurrent {
		_, _ = pubTx.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		return pubTx.Commit(ctx)
	}
	if curSource == "manual" {
		if _, err := pubTx.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken); err != nil {
			return err
		}
		if backfillID != nil {
			_, _ = pubTx.Exec(ctx, `UPDATE public.tagger_backfill_runs SET records_skipped_manual = records_skipped_manual + 1 WHERE id = $1`, *backfillID)
		}
		return pubTx.Commit(ctx)
	}
	if _, err := pubTx.Exec(ctx, fmt.Sprintf(`UPDATE %s SET derived = derived || $2::jsonb, updated_at = now() WHERE id = $1`, recTable), *job.recordID, derivedEntry); err != nil {
		return err
	}
	var semanticReady bool
	if activeGen > 0 {
		_ = pubTx.QueryRow(ctx, fmt.Sprintf(`SELECT EXISTS (SELECT 1 FROM passage_bits_g%d WHERE record_id = $1)`, activeGen), *job.recordID).Scan(&semanticReady)
	}
	if _, err := db.AppendChangeEventTx(ctx, pubTx, db.ChangeEvent{
		CollectionID:   job.collectionID,
		ExternalID:     extID,
		EventKind:      db.ChangeEventDerivedUpdated,
		RecordVersion:  recVer,
		RecordWriteSeq: writeSeq,
		DerivedKey:     tg.Name,
		RubricRev:      tg.RubricRev,
	}); err != nil {
		return fmt.Errorf("append derived_updated change event: %w", err)
	}
	if backfillID != nil {
		_, _ = pubTx.Exec(ctx, `UPDATE public.tagger_backfill_runs SET records_completed = records_completed + 1 WHERE id = $1`, *backfillID)
	}
	if _, err := pubTx.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken); err != nil {
		return err
	}
	if err := pubTx.Commit(ctx); err != nil {
		return err
	}
	if w.Publisher != nil {
		w.Publisher.PublishRecordIndexed(events.RecordIndexedEvent{
			Collection:    colName,
			ExternalID:    extID,
			EventKind:     db.ChangeEventDerivedUpdated,
			Version:       recVer,
			WriteSeq:      writeSeq,
			Deleted:       false,
			SemanticReady: semanticReady,
			DerivedKey:    tg.Name,
			RubricRev:     tg.RubricRev,
		})
	}
	return nil
}

func (w *Worker) failJob(ctx context.Context, id int64, leaseToken uuid.UUID, msg string) {
	w.failJobs(ctx, []int64{id}, leaseToken, msg)
}

// failJobTerminal updates the lease-fenced job and returns true ONLY if it transitioned to terminal 'failed'.
func (w *Worker) failJobTerminal(ctx context.Context, id int64, leaseToken uuid.UUID, msg string) bool {
	var newStatus string
	err := w.Store.Pool.QueryRow(ctx, `
		UPDATE jobs
		SET status = CASE WHEN attempts >= 5 THEN 'failed' ELSE 'pending' END,
		    last_error = $3,
		    lease_token = NULL,
		    lease_until = NULL,
		    available_at = now() + (attempts * interval '5 seconds')
		WHERE id = $1 AND lease_token = $2
		RETURNING status`,
		id, leaseToken, msg).Scan(&newStatus)
	return err == nil && newStatus == "failed"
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
