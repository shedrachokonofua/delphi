package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"strings"
	"time"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/media"
	"github.com/shedrachokonofua/delphi/internal/telemetry"
)

// Enricher generates structured captions/OCR for images and transcripts for audio/video
// through the single OpenAI/LiteLLM-compatible gateway.
type Enricher interface {
	CaptionImage(ctx context.Context, model, imageDataURI, prompt string) (string, error)
	TranscribeAudio(ctx context.Context, model, filename string, audioBytes []byte) (string, error)
}

// LiteLLMEnricher calls /v1/chat/completions (vision) and /v1/audio/transcriptions (ASR).
type LiteLLMEnricher struct {
	BaseURL     string
	APIKey      string
	VisionModel string
	ASRModel    string
	Client      *http.Client
}

func NewLiteLLMEnricher(baseURL, apiKey, visionModel, asrModel string) *LiteLLMEnricher {
	return &LiteLLMEnricher{
		BaseURL:     strings.TrimRight(baseURL, "/"),
		APIKey:      apiKey,
		VisionModel: visionModel,
		ASRModel:    asrModel,
		Client:      &http.Client{Timeout: 60 * time.Second, Transport: telemetry.Transport(http.DefaultTransport)},
	}
}

func (e *LiteLLMEnricher) CaptionImage(ctx context.Context, model, imageDataURI, prompt string) (string, error) {
	if strings.TrimSpace(model) == "" {
		model = e.VisionModel
	}
	if strings.TrimSpace(prompt) == "" {
		prompt = "Transcribe all visible text, chart labels, and key visual details concisely for search indexing."
	}
	payload := map[string]any{
		"model": model,
		"messages": []map[string]any{
			{
				"role": "user",
				"content": []map[string]any{
					{"type": "text", "text": prompt},
					{"type": "image_url", "image_url": map[string]string{"url": imageDataURI}},
				},
			},
		},
		"max_tokens":  512,
		"temperature": 0,
	}
	body, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.BaseURL+"/v1/chat/completions", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	if e.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+e.APIKey)
	}
	resp, err := e.Client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("vision enrich status %d: %s", resp.StatusCode, string(raw))
	}
	var parsed struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", fmt.Errorf("decode vision response: %w", err)
	}
	if len(parsed.Choices) == 0 {
		return "", fmt.Errorf("empty vision choices")
	}
	return strings.TrimSpace(parsed.Choices[0].Message.Content), nil
}

func (e *LiteLLMEnricher) TranscribeAudio(ctx context.Context, model, filename string, audioBytes []byte) (string, error) {
	if strings.TrimSpace(model) == "" {
		model = e.ASRModel
	}
	if strings.TrimSpace(filename) == "" {
		filename = "audio.wav"
	}
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("model", model)
	_ = mw.WriteField("response_format", "json")
	fw, err := mw.CreateFormFile("file", filename)
	if err != nil {
		return "", err
	}
	if _, err := fw.Write(audioBytes); err != nil {
		return "", err
	}
	_ = mw.Close()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.BaseURL+"/v1/audio/transcriptions", &buf)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if e.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+e.APIKey)
	}
	resp, err := e.Client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("asr enrich status %d: %s", resp.StatusCode, string(raw))
	}
	var parsed struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return "", fmt.Errorf("decode asr response: %w", err)
	}
	return strings.TrimSpace(parsed.Text), nil
}

// processEnrichJob runs async multimodal OCR/captioning/ASR completely outside DB transactions,
// CAS-updates passages.derived_text & passages.chunk_text without mutating authoritative record fields,
// and re-enqueues the embed job so vectors reflect the enriched passage text.
func (w *Worker) processEnrichJob(ctx context.Context, job leasedJob) (retErr error) {
	defer func() {
		status := "ok"
		if retErr != nil {
			status = "error"
		}
		w.Metrics.IncWorkerJob("enrich", status)
	}()
	if job.recordID == nil {
		_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		return nil
	}
	if w.Enricher == nil || w.MediaFetcher == nil {
		_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		return nil
	}
	if w.EnrichSem != nil {
		select {
		case w.EnrichSem <- struct{}{}:
			defer func() { <-w.EnrichSem }()
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	var enrichRaw []byte
	var activeGen int64
	if err := w.Store.Pool.QueryRow(ctx, `SELECT enrichment, active_generation FROM collections WHERE id = $1`, job.collectionID).
		Scan(&enrichRaw, &activeGen); err != nil {
		w.failJob(ctx, job.id, job.leaseToken, err.Error())
		return err
	}
	var ecfg db.EnrichmentConfig
	_ = json.Unmarshal(enrichRaw, &ecfg)
	var embedModel string
	_ = w.Store.Pool.QueryRow(ctx, `SELECT embed_model FROM embedding_generations WHERE id = $1`, activeGen).Scan(&embedModel)

	recTable := fmt.Sprintf("records_c%d", job.collectionID)
	pasTable := fmt.Sprintf("passages_c%d", job.collectionID)

	var title *string
	var curSetID *int64
	var deleted bool
	var recEpoch, recVer int64
	if err := w.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT title, current_set_id, deleted, epoch_seq, version
		FROM %s WHERE id = $1`, recTable), *job.recordID).
		Scan(&title, &curSetID, &deleted, &recEpoch, &recVer); err != nil {
		w.failJob(ctx, job.id, job.leaseToken, err.Error())
		return err
	}
	if deleted || curSetID == nil {
		_, _ = w.Store.Pool.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
		return nil
	}
	titleStr := ""
	if title != nil {
		titleStr = *title
	}

	type mediaPassage struct {
		id         int64
		modality   string
		chunkText  string
		derived    string
		mediaURI   string
		mediaMime  string
		mediaSHA   string
		locatorRaw []byte
	}
	rows, err := w.Store.Pool.Query(ctx, fmt.Sprintf(`
		SELECT id, modality, chunk_text, derived_text, COALESCE(media_uri,''), COALESCE(media_mime,''), COALESCE(media_sha256,''), locator
		FROM %s
		WHERE set_id = $1 AND modality != 'text' AND COALESCE(media_uri,'') != ''
		ORDER BY chunk_index`, pasTable), *curSetID)
	if err != nil {
		w.failJob(ctx, job.id, job.leaseToken, err.Error())
		return err
	}
	var mps []mediaPassage
	for rows.Next() {
		var mp mediaPassage
		if err := rows.Scan(&mp.id, &mp.modality, &mp.chunkText, &mp.derived, &mp.mediaURI, &mp.mediaMime, &mp.mediaSHA, &mp.locatorRaw); err != nil {
			rows.Close()
			w.failJob(ctx, job.id, job.leaseToken, err.Error())
			return err
		}
		mps = append(mps, mp)
	}
	rows.Close()

	// Phase 2: Perform SSRF-safe media fetch + model calls outside DB tx.
	type enrichUpdate struct {
		passageID int64
		derived   string
		merged    string
		newHash   string
		newTokens int
	}
	var updates []enrichUpdate
	for _, mp := range mps {
		if w.Scheduler != nil && w.Scheduler.InteractiveActive() {
			// Yield back to queue immediately if interactive P0 search is active
			_, _ = w.Store.Pool.Exec(ctx, `
				UPDATE jobs SET status='pending', lease_token=NULL, lease_until=NULL, available_at=now() + interval '1 second'
				WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken)
			return nil
		}
		blob, err := w.MediaFetcher.Fetch(ctx, mp.mediaURI, mp.mediaMime, mp.mediaSHA)
		if err != nil {
			w.failJob(ctx, job.id, job.leaseToken, err.Error())
			return err
		}
		var derived string
		if media.IsVisualModality(mp.modality) && ecfg.AutoCaptionImages {
			norm, mime, _, _, nerr := media.NormalizeImage(blob.Data, blob.MimeType, media.DefaultEmbedMaxEdge)
			if nerr != nil {
				w.failJob(ctx, job.id, job.leaseToken, nerr.Error())
				return nerr
			}
			derived, err = w.Enricher.CaptionImage(ctx, ecfg.VisionModel, media.ToDataURI(mime, norm), "")
			if err != nil {
				w.failJob(ctx, job.id, job.leaseToken, err.Error())
				return err
			}
		} else if (mp.modality == "audio_segment" || mp.modality == "video_segment") && ecfg.AutoTranscribeAudio {
			derived, err = w.Enricher.TranscribeAudio(ctx, ecfg.ASRModel, "audio.wav", blob.Data)
			if err != nil {
				w.failJob(ctx, job.id, job.leaseToken, err.Error())
				return err
			}
		} else {
			continue
		}
		if derived == "" {
			continue
		}
		baseText := strings.TrimSpace(mp.chunkText)
		if mp.derived != "" {
			baseText = strings.TrimSpace(strings.TrimSuffix(baseText, mp.derived))
		}
		merged := derived
		if baseText != "" && !strings.Contains(baseText, derived) {
			merged = baseText + "\n" + derived
		}
		newHash := ingest.ComputeMultimodalChunkInputHash(embedModel, mp.modality, titleStr, merged, mp.mediaSHA, mp.mediaURI, string(mp.locatorRaw))
		updates = append(updates, enrichUpdate{
			passageID: mp.id,
			derived:   derived,
			merged:    merged,
			newHash:   newHash,
			newTokens: ingest.EstimateTokens(merged),
		})
	}

	// Phase 3: CAS-fenced publication tx + re-enqueue embed job so vectors pick up enriched text.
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
		return pubTx.Commit(ctx)
	}

	for _, u := range updates {
		if _, err := pubTx.Exec(ctx, fmt.Sprintf(`
			UPDATE %s
			SET derived_text = $2, chunk_text = $3, chunk_input_hash = $4, token_count = $5
			WHERE id = $1`, pasTable),
			u.passageID, u.derived, u.merged, u.newHash, u.newTokens,
		); err != nil {
			return err
		}
	}

	if len(updates) > 0 && activeGen > 0 {
		dedupeKey := fmt.Sprintf("embed:g%d:r%d", activeGen, *job.recordID)
		payload, _ := json.Marshal(map[string]any{"set_id": *curSetID})
		if _, err := pubTx.Exec(ctx, `
			INSERT INTO jobs (priority, job_kind, dedupe_key, collection_id, generation_id, record_id, epoch_seq, record_version, payload, status)
			VALUES (1, 'embed', $1, $2, $3, $4, $5, $6, $7::jsonb, 'pending')
			ON CONFLICT (dedupe_key) DO UPDATE SET
				priority = 1,
				payload = EXCLUDED.payload,
				status = 'pending',
				lease_token = NULL,
				lease_until = NULL,
				attempts = 0,
				last_error = '',
				available_at = now()`,
			dedupeKey, job.collectionID, activeGen, *job.recordID, recEpoch, recVer, payload,
		); err != nil {
			return err
		}
	}

	if _, err := pubTx.Exec(ctx, `DELETE FROM jobs WHERE id = $1 AND lease_token = $2`, job.id, job.leaseToken); err != nil {
		return err
	}
	return pubTx.Commit(ctx)
}
