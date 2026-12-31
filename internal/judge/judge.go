package judge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/shedrachokonofua/delphi/internal/telemetry"
)

// Candidate is one passage/record submitted to a Judge.
type Candidate struct {
	Key          string
	Text         string
	TokenCount   int
	Modality     string
	ImageDataURI string
}

// ScoreRequest configures one Judge scoring call with hard resource budgets (first limit hit wins).
type ScoreRequest struct {
	Query             string
	QueryImageDataURI string
	Criteria          string
	Mode              string // relevance | answerability | rubric
	Candidates        []Candidate
	MaxCandidates     int
	MaxTokens         int
	MaxImages         int
	DeadlineMs        int
	CacheScope        string // scores are only reused between requests with the same scope
	NoCache           bool   // bypasses shared score LRU completely (required for transient/unindexed ranking)
}

// ScoreItem holds the honest judge output for one candidate.
type ScoreItem struct {
	Key          string
	RawScore     float64
	Prob         *float64 // nil unless calibrated or native calibrated Decision Model (Noul)
	DecisionType string   // local_rerank | noul | score | choice
}

// ScoreResponse reports scores alongside honest calibration and truncation metadata.
type ScoreResponse struct {
	Provider         string
	ModelRev         string
	CalibrationState string // none | calibrated
	CalibrationRev   *string
	JudgedCount      int
	BudgetedCount    int
	Scores           map[string]ScoreItem
	LatencyMs        int
}

// Judge is the pluggable post-retrieval scoring & decision-model interface.
// M1 ships LocalRerankJudge (zero egress); M1.5 plugs in GeminiDecisionJudge & TypeSafeJevJudge.
type Judge interface {
	Name() string
	RequiresEgress() bool
	Prewarm(ctx context.Context)
	Score(ctx context.Context, req ScoreRequest) (*ScoreResponse, error)
}

// ImageCapable is optionally implemented by judges that actually process image payloads.
type ImageCapable interface {
	SupportsImages() bool
}

// SupportsImages reports whether j natively inspects attached images.
// Fails closed to false when a judge does not explicitly declare image support.
func SupportsImages(j Judge) bool {
	if j == nil {
		return false
	}
	if ic, ok := j.(ImageCapable); ok {
		return ic.SupportsImages()
	}
	return false
}

// LocalRerankJudge calls LiteLLM /v1/rerank -> llama-swap qwen3-reranker-4b (zero external egress).
// Uses M0-verified query-embedded "Instruct: ...\nQuery: ..." steering since llama.cpp ignores a separate `instruction` field.
type LocalRerankJudge struct {
	BaseURL string
	APIKey  string
	Model   string
	Client  *http.Client
}

func NewLocalRerankJudge(baseURL, apiKey, model string) *LocalRerankJudge {
	if model == "" {
		model = "qwen3-reranker-4b"
	}
	return &LocalRerankJudge{
		BaseURL: strings.TrimRight(baseURL, "/"),
		APIKey:  apiKey,
		Model:   model,
		Client:  &http.Client{Timeout: 30 * time.Second, Transport: telemetry.Transport(http.DefaultTransport)},
	}
}

func (j *LocalRerankJudge) Name() string          { return "local_rerank" }
func (j *LocalRerankJudge) SupportsImages() bool  { return true }
func (j *LocalRerankJudge) RequiresEgress() bool { return false }

// Prewarm fires a tiny async 1-doc rerank request at search start to hide llama-swap's 120s TTL cold load.
func (j *LocalRerankJudge) Prewarm(ctx context.Context) {
	if j.BaseURL == "" {
		return
	}
	go func() {
		pctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		body, _ := json.Marshal(map[string]any{
			"model":     j.Model,
			"query":     "warm",
			"documents": []string{"warm"},
		})
		req, err := http.NewRequestWithContext(pctx, http.MethodPost, j.BaseURL+"/v1/rerank", bytes.NewReader(body))
		if err != nil {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		if j.APIKey != "" {
			req.Header.Set("Authorization", "Bearer "+j.APIKey)
		}
		resp, err := j.Client.Do(req)
		if err == nil && resp != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()
}

func (j *LocalRerankJudge) Score(ctx context.Context, req ScoreRequest) (*ScoreResponse, error) {
	if len(req.Candidates) == 0 {
		return &ScoreResponse{
			Provider:         j.Name(),
			ModelRev:         j.Model,
			CalibrationState: "none",
			Scores:           map[string]ScoreItem{},
		}, nil
	}
	maxCand := req.MaxCandidates
	if maxCand <= 0 {
		maxCand = 40
	}
	maxTok := req.MaxTokens
	if maxTok <= 0 {
		maxTok = 16000
	}
	deadlineMs := req.DeadlineMs
	if deadlineMs <= 0 {
		deadlineMs = 4000
	}

	// Enforce candidate and token budgets (first limit hit wins)
	queryStr := req.Query
	if strings.TrimSpace(req.Criteria) != "" {
		// M0 verified: llama-server /rerank ignores separate `instruction`, but query-embedded Instruct works!
		queryStr = fmt.Sprintf("Instruct: %s\nQuery: %s", strings.TrimSpace(req.Criteria), req.Query)
	}

	maxImages := req.MaxImages
	if maxImages <= 0 {
		maxImages = 8
	}

	budgeted := make([]Candidate, 0, min(len(req.Candidates), maxCand))
	docs := make([]any, 0, min(len(req.Candidates), maxCand))
	usedTokens := 0
	usedImages := 0
	hasMM := req.QueryImageDataURI != ""
	for _, c := range req.Candidates {
		if len(budgeted) >= maxCand {
			break
		}
		ct := c.TokenCount
		if ct <= 0 {
			ct = max(1, len(strings.Fields(c.Text))*13/10)
		}
		if len(budgeted) > 0 && usedTokens+ct > maxTok {
			break
		}
		usedTokens += ct
		budgeted = append(budgeted, c)
		if c.ImageDataURI != "" && usedImages < maxImages {
			hasMM = true
			usedImages++
			docObj := map[string]any{"image": c.ImageDataURI}
			if strings.TrimSpace(c.Text) != "" {
				docObj["text"] = c.Text
			}
			docs = append(docs, docObj)
		} else {
			docs = append(docs, c.Text)
		}
	}

	var queryPayload any = queryStr
	if hasMM && req.QueryImageDataURI != "" {
		qObj := map[string]any{"image": req.QueryImageDataURI}
		if strings.TrimSpace(queryStr) != "" {
			qObj["text"] = queryStr
		}
		queryPayload = qObj
	}

	jctx, cancel := context.WithTimeout(ctx, time.Duration(deadlineMs)*time.Millisecond)
	defer cancel()

	payload, _ := json.Marshal(map[string]any{
		"model":     j.Model,
		"query":     queryPayload,
		"documents": docs,
	})
	httpReq, err := http.NewRequestWithContext(jctx, http.MethodPost, j.BaseURL+"/v1/rerank", bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if j.APIKey != "" {
		httpReq.Header.Set("Authorization", "Bearer "+j.APIKey)
	}

	t0 := time.Now()
	resp, err := j.Client.Do(httpReq)
	lat := int(time.Since(t0).Milliseconds())
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("rerank status %d: %s", resp.StatusCode, string(raw))
	}

	var parsed struct {
		Results []struct {
			Index          int     `json:"index"`
			RelevanceScore float64 `json:"relevance_score"`
		} `json:"results"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("decode rerank: %w", err)
	}

	scores := make(map[string]ScoreItem, len(parsed.Results))
	for _, r := range parsed.Results {
		if r.Index < 0 || r.Index >= len(budgeted) {
			continue
		}
		key := budgeted[r.Index].Key
		scores[key] = ScoreItem{
			Key:          key,
			RawScore:     r.RelevanceScore,
			Prob:         nil, // honest M1: uncalibrated until calibrator fitted in M1.5 /eval
			DecisionType: "local_rerank",
		}
	}

	return &ScoreResponse{
		Provider:         j.Name(),
		ModelRev:         j.Model,
		CalibrationState: "none",
		JudgedCount:      len(scores),
		BudgetedCount:    len(budgeted),
		Scores:           scores,
		LatencyMs:        lat,
	}, nil
}
