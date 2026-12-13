package judge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// TypeSafeJevJudge calls TypeSafe AI's System One Decision Model (`POST /v1/systemone`),
// matching the direct HTTP pattern proven in `so/seshi/packages/ts/review/src/typesafe.ts`.
// Strictly requires admin `egress_allowed = true` on the collection.
type TypeSafeJevJudge struct {
	BaseURL string
	APIKey  string
	Version string
	Client  *http.Client
}

func NewTypeSafeJevJudge(baseURL, apiKey, version string) *TypeSafeJevJudge {
	if baseURL == "" {
		baseURL = "https://api.typesafe.ai"
	}
	if version == "" {
		version = "jev-1.14"
	}
	return &TypeSafeJevJudge{
		BaseURL: strings.TrimRight(baseURL, "/"),
		APIKey:  apiKey,
		Version: version,
		Client:  &http.Client{Timeout: 30 * time.Second},
	}
}

func (t *TypeSafeJevJudge) Name() string            { return "typesafe_jev" }
func (t *TypeSafeJevJudge) RequiresEgress() bool    { return true }
func (t *TypeSafeJevJudge) Prewarm(context.Context) {}

func (t *TypeSafeJevJudge) Score(ctx context.Context, req ScoreRequest) (*ScoreResponse, error) {
	if len(req.Candidates) == 0 {
		return &ScoreResponse{
			Provider:         t.Name(),
			ModelRev:         t.Version,
			CalibrationState: "calibrated",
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

	budgeted := make([]Candidate, 0, min(len(req.Candidates), maxCand))
	usedTokens := 0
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
	}

	jctx, cancel := context.WithTimeout(ctx, time.Duration(deadlineMs)*time.Millisecond)
	defer cancel()

	t0 := time.Now()
	scores := make(map[string]ScoreItem, len(budgeted))
	var mu sync.Mutex
	var firstErr error
	sem := make(chan struct{}, 8)
	var wg sync.WaitGroup

	for _, cand := range budgeted {
		wg.Add(1)
		go func(c Candidate) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-jctx.Done():
				return
			}
			item, err := t.scoreOne(jctx, req.Query, req.Criteria, req.Mode, c)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				return
			}
			scores[c.Key] = item
		}(cand)
	}
	wg.Wait()
	lat := int(time.Since(t0).Milliseconds())

	if len(scores) == 0 && firstErr != nil {
		return nil, firstErr
	}

	calRev := t.Version + ":noul"
	calState := "calibrated"
	if req.Mode == "rubric" {
		calState = "none"
	}
	return &ScoreResponse{
		Provider:         t.Name(),
		ModelRev:         t.Version,
		CalibrationState: calState,
		CalibrationRev:   &calRev,
		JudgedCount:      len(scores),
		BudgetedCount:    len(budgeted),
		Scores:           scores,
		LatencyMs:        lat,
	}, nil
}

func (t *TypeSafeJevJudge) scoreOne(ctx context.Context, query, criteria, mode string, c Candidate) (ScoreItem, error) {
	primitive := "noul"
	question := fmt.Sprintf("Does this passage contain concrete evidence relevant to answering: %s", query)
	if strings.TrimSpace(criteria) != "" {
		question += " Criteria: " + strings.TrimSpace(criteria)
	}
	payload := map[string]any{
		"model":    t.Version,
		"input":    c.Text,
		"question": question,
		"type":     primitive,
	}
	if mode == "rubric" {
		primitive = "score"
		payload["type"] = "score"
		payload["scale"] = []string{"1", "2", "3", "4", "5"}
	}

	raw, err := t.postSystemOne(ctx, payload)
	if err != nil {
		return ScoreItem{}, err
	}
	var parsed struct {
		Probability float64            `json:"probability"`
		Score       float64            `json:"score"`
		Probs       map[string]float64 `json:"probabilities"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return ScoreItem{}, err
	}

	if primitive == "score" {
		return ScoreItem{
			Key:          c.Key,
			RawScore:     parsed.Score / 5.0,
			Prob:         nil, // ordinal score != answerability prob
			DecisionType: "score",
		}, nil
	}
	p := parsed.Probability
	if p == 0 && parsed.Probs["yes"] > 0 {
		p = parsed.Probs["yes"]
	}
	return ScoreItem{
		Key:          c.Key,
		RawScore:     p,
		Prob:         &p,
		DecisionType: "noul",
	}, nil
}

func (t *TypeSafeJevJudge) Classify(ctx context.Context, req ClassifyRequest) (*ClassifyResult, error) {
	payload := map[string]any{
		"model":    t.Version,
		"input":    req.Text,
		"question": req.Question,
	}
	if len(req.Options) == 0 {
		payload["type"] = "noul"
	} else {
		payload["type"] = "choice"
		payload["options"] = req.Options
	}
	raw, err := t.postSystemOne(ctx, payload)
	if err != nil {
		return nil, err
	}
	var parsed struct {
		Choice      string             `json:"choice"`
		Probability float64            `json:"probability"`
		Probs       map[string]float64 `json:"probabilities"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, err
	}
	label := parsed.Choice
	conf := parsed.Probability
	if label == "" && len(req.Options) == 0 {
		if conf >= 0.5 {
			label = "true"
		} else {
			label = "false"
			conf = 1.0 - conf
		}
	}
	return &ClassifyResult{Label: label, Confidence: conf, Probs: parsed.Probs, ModelRev: t.Version}, nil
}

func (t *TypeSafeJevJudge) postSystemOne(ctx context.Context, payload map[string]any) ([]byte, error) {
	b, _ := json.Marshal(payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.BaseURL+"/v1/systemone", bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if t.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+t.APIKey)
	}
	resp, err := t.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("typesafe systemone status %d: %s", resp.StatusCode, string(raw))
	}
	return raw, nil
}
