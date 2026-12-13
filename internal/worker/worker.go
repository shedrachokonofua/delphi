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
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	pgvector "github.com/pgvector/pgvector-go"
	"gitlab.home.shdr.ch/so/delphi/internal/db"
	"gitlab.home.shdr.ch/so/delphi/internal/ingest"
)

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

func (e *LiteLLMEmbedder) Embed(ctx context.Context, model string, inputs []string) ([][]float32, error) {
	if len(inputs) == 0 {
		return nil, nil
	}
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

// Worker processes CAS-leased async embedding jobs without holding DB connections across GPU calls.
type Worker struct {
	Store     *db.Store
	Scheduler *Scheduler
	PollEvery time.Duration
	Logger    *slog.Logger
}

func New(store *db.Store, sched *Scheduler, pollEvery time.Duration, logger *slog.Logger) *Worker {
	if pollEvery <= 0 {
		pollEvery = 500 * time.Millisecond
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Worker{Store: store, Scheduler: sched, PollEvery: pollEvery, Logger: logger}
}

func (w *Worker) Run(ctx context.Context) {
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
	collectionID  int
	generationID  int64
	recordID      int64
	epochSeq      int64
	recordVersion int64
	leaseToken    uuid.UUID
	setID         int64
}

// ProcessOne claims one pending/expired-lease embed job, calls LiteLLM outside any DB tx,
// and commits passage_bits + passage_vectors in a final CAS-fenced transaction.
func (w *Worker) ProcessOne(ctx context.Context) (bool, error) {
	leaseToken := uuid.New()
	var job leasedJob
	var payloadRaw []byte

	// Phase 1: Acquire CAS lease (brief DB tx, released before GPU call)
	tx, err := w.Store.Pool.Begin(ctx)
	if err != nil {
		return false, err
	}
	err = tx.QueryRow(ctx, `
		WITH next_job AS (
			SELECT id FROM jobs
			WHERE job_kind = 'embed'
			  AND (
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
		RETURNING j.id, j.collection_id, j.generation_id, j.record_id, j.epoch_seq, j.record_version, j.payload`,
		leaseToken,
	).Scan(&job.id, &job.collectionID, &job.generationID, &job.recordID, &job.epochSeq, &job.recordVersion, &payloadRaw)
	if err != nil {
		_ = tx.Rollback(ctx)
		if err == pgx.ErrNoRows {
			return false, nil
		}
		return false, err
	}
	job.leaseToken = leaseToken
	var payload struct {
		SetID int64 `json:"set_id"`
	}
	_ = json.Unmarshal(payloadRaw, &payload)
	job.setID = payload.SetID

	// Read collection model + unembedded passages for this set
	var colName, litellmModel string
	if err := tx.QueryRow(ctx, `SELECT c.name, g.litellm_model FROM collections c JOIN embedding_generations g ON g.id = $2 WHERE c.id = $1`, job.collectionID, job.generationID).
		Scan(&colName, &litellmModel); err != nil {
		_ = tx.Rollback(ctx)
		return true, err
	}

	recTable := fmt.Sprintf("records_c%d", job.collectionID)
	pasTable := fmt.Sprintf("passages_c%d", job.collectionID)
	bitsTable := fmt.Sprintf("passage_bits_g%d", job.generationID)
	vecTable := fmt.Sprintf("passage_vectors_g%d", job.generationID)

	var title *string
	var groupKey, k1, k2 *string
	var occurredAt, validFrom, validUntil *time.Time
	var b1 *bool
	var tags []string
	var recDeleted bool
	var curSetID *int64
	if err := tx.QueryRow(ctx, fmt.Sprintf(`
		SELECT title, group_key, occurred_at, valid_from, valid_until, slot_k1, slot_k2, slot_b1, tags, deleted, current_set_id
		FROM %s WHERE id = $1`, recTable), job.recordID,
	).Scan(&title, &groupKey, &occurredAt, &validFrom, &validUntil, &k1, &k2, &b1, &tags, &recDeleted, &curSetID); err != nil {
		_ = tx.Rollback(ctx)
		return true, err
	}

	if recDeleted || curSetID == nil || (job.setID > 0 && *curSetID != job.setID) {
		// Stale job — discard atomically with lease CAS
		_, _ = tx.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		_ = tx.Commit(ctx)
		return true, nil
	}
	targetSetID := *curSetID

	type pendingPassage struct {
		id        int64
		inputHash string
		text      string
	}
	rows, err := tx.Query(ctx, fmt.Sprintf(`
		SELECT p.id, p.chunk_input_hash, p.chunk_text
		FROM %s p
		LEFT JOIN %s v ON v.generation_id = $2 AND v.passage_id = p.id
		WHERE p.set_id = $1 AND v.passage_id IS NULL
		ORDER BY p.chunk_index`, pasTable, vecTable), targetSetID, job.generationID)
	if err != nil {
		_ = tx.Rollback(ctx)
		return true, err
	}
	var toEmbed []pendingPassage
	for rows.Next() {
		var pp pendingPassage
		if err := rows.Scan(&pp.id, &pp.inputHash, &pp.text); err != nil {
			rows.Close()
			_ = tx.Rollback(ctx)
			return true, err
		}
		toEmbed = append(toEmbed, pp)
	}
	rows.Close()
	if err := tx.Commit(ctx); err != nil {
		return true, err
	}

	// Phase 2: Call GPU / LiteLLM completely OUTSIDE any database transaction or connection!
	if len(toEmbed) > 0 {
		titleStr := ""
		if title != nil {
			titleStr = *title
		}
		inputs := make([]string, len(toEmbed))
		for i, pp := range toEmbed {
			inputs[i] = ingest.FormatEmbedInput(titleStr, pp.text)
		}
		vecs, err := w.Scheduler.Embedder.Embed(ctx, litellmModel, inputs)
		if err != nil {
			// Release back to pending with backoff ONLY if our lease is still active
			_, _ = w.Store.Pool.Exec(ctx, `
				UPDATE jobs
				SET status = CASE WHEN attempts >= 5 THEN 'failed' ELSE 'pending' END,
				    last_error = $3,
				    lease_token = NULL,
				    lease_until = NULL,
				    available_at = now() + (attempts * interval '5 seconds')
				WHERE id = $1 AND lease_token = $2`,
				job.id, job.leaseToken, err.Error())
			return true, fmt.Errorf("embed job %d (%s): %w", job.id, colName, err)
		}

		// Phase 3: Final CAS-fenced publication transaction!
		pubTx, err := w.Store.Pool.Begin(ctx)
		if err != nil {
			return true, err
		}
		defer pubTx.Rollback(ctx)

		// Verify lease still owned, record still at exact (epoch_seq, version, NOT deleted, current_set_id), and generation active/building!
		var stillValid bool
		if err := pubTx.QueryRow(ctx, fmt.Sprintf(`
			SELECT EXISTS (
				SELECT 1
				FROM jobs j
				JOIN %s r ON r.id = j.record_id
				JOIN embedding_generations g ON g.id = j.generation_id
				WHERE j.id = $1
				  AND j.lease_token = $2
				  AND r.epoch_seq = j.epoch_seq
				  AND r.version = j.record_version
				  AND NOT r.deleted
				  AND r.current_set_id = $3
				  AND g.status IN ('active', 'building', 'ready')
			)`, recTable), job.id, job.leaseToken, targetSetID,
		).Scan(&stillValid); err != nil {
			return true, err
		}
		if !stillValid {
			// Lost lease or superseded by newer write — silently discard obsolete embeddings!
			return true, nil
		}

		if tags == nil {
			tags = []string{}
		}
		for i, pp := range toEmbed {
			if i >= len(vecs) || len(vecs[i]) == 0 {
				continue
			}
			bits := ingest.BinaryQuantize(vecs[i])
			hv := pgvector.NewHalfVector(vecs[i])
			if _, err := pubTx.Exec(ctx, fmt.Sprintf(`
				INSERT INTO %s (generation_id, passage_id, record_id, bits, group_key, occurred_at, valid_from, valid_until, slot_k1, slot_k2, slot_b1, tags)
				VALUES ($1,$2,$3,$4::bit(1024),$5,$6,$7,$8,$9,$10,$11,$12)
				ON CONFLICT (generation_id, passage_id) DO NOTHING`, bitsTable),
				job.generationID, pp.id, job.recordID, bits, groupKey, occurredAt, validFrom, validUntil, k1, k2, b1, tags,
			); err != nil {
				return true, fmt.Errorf("publish passage_bits: %w", err)
			}
			if _, err := pubTx.Exec(ctx, fmt.Sprintf(`
				INSERT INTO %s (generation_id, passage_id, chunk_input_hash, embedding)
				VALUES ($1,$2,$3,$4)
				ON CONFLICT (generation_id, passage_id) DO NOTHING`, vecTable),
				job.generationID, pp.id, pp.inputHash, hv,
			); err != nil {
				return true, fmt.Errorf("publish passage_vectors: %w", err)
			}
		}

		if _, err := pubTx.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken); err != nil {
			return true, err
		}
		if err := pubTx.Commit(ctx); err != nil {
			return true, err
		}
		return true, nil
	}

	// Nothing left to embed — CAS-delete job
	_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
	return true, nil
}
