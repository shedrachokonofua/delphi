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
)

// ClassifyRequest runs a single-pass Choice/Noul classification for async derived.* auto-tagging.
type ClassifyRequest struct {
	Text     string
	Question string
	Options  []string // empty => binary yes/no (Noul); non-empty => Choice
}

// ClassifyResult returns the predicted label, calibrated confidence, and model revision.
type ClassifyResult struct {
	Label      string
	Confidence float64
	Probs      map[string]float64
	ModelRev   string
}

// Classifier is an optional capability implemented by Decision-Model judges (gemini-decision-1, typesafe_jev)
// and local rerankers for declarative async derived.* auto-tagging.
type Classifier interface {
	Classify(ctx context.Context, req ClassifyRequest) (*ClassifyResult, error)
}

// GeminiDecisionJudge calls Google's Gemini Decisions API (`gemini-decision-1`) on Gemini API / Vertex AI.
// Evaluates up to 1,000 structured binary/choice/rubric questions in a single forward pass (zero generated tokens).
// Strictly requires admin `egress_allowed = true` on the collection.
type GeminiDecisionJudge struct {
	BaseURL string // e.g. https://generativelanguage.googleapis.com/v1beta or Vertex AI regional URL
	APIKey  string // Gemini API key or OAuth2 Bearer token (GCP WIF)
	UseBear bool   // true for Vertex AI OAuth2 Bearer; false for ?key= header
	Model   string // default gemini-decision-1
	Client  *http.Client
}

func NewGeminiDecisionJudge(baseURL, apiKey, model string, useBearer bool) *GeminiDecisionJudge {
	if baseURL == "" {
		baseURL = "https://generativelanguage.googleapis.com/v1beta"
	}
	if model == "" {
		model = "gemini-decision-1"
	}
	return &GeminiDecisionJudge{
		BaseURL: strings.TrimRight(baseURL, "/"),
		APIKey:  apiKey,
		UseBear: useBearer,
		Model:   model,
		Client:  &http.Client{Timeout: 30 * time.Second},
	}
}

func (g *GeminiDecisionJudge) Name() string          { return "gemini_decision" }
func (g *GeminiDecisionJudge) RequiresEgress() bool  { return true }
func (g *GeminiDecisionJudge) Prewarm(context.Context) {}

func (g *GeminiDecisionJudge) Score(ctx context.Context, req ScoreRequest) (*ScoreResponse, error) {
	if len(req.Candidates) == 0 {
		return &ScoreResponse{
			Provider:         g.Name(),
			ModelRev:         g.Model,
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
		maxTok = 32000
	}
	deadlineMs := req.DeadlineMs
	if deadlineMs <= 0 {
		deadlineMs = 4000
	}

	budgeted := make([]Candidate, 0, min(len(req.Candidates), maxCand))
	usedTokens := 0
	var contextBuf strings.Builder
	contextBuf.WriteString("Query: ")
	contextBuf.WriteString(req.Query)
	if strings.TrimSpace(req.Criteria) != "" {
		contextBuf.WriteString("\nCriteria: ")
		contextBuf.WriteString(strings.TrimSpace(req.Criteria))
	}
	contextBuf.WriteString("\n\nCandidate Passages:\n")

	questions := make([]map[string]any, 0, min(len(req.Candidates), maxCand))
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
		idx := len(budgeted)
		budgeted = append(budgeted, c)
		fmt.Fprintf(&contextBuf, "[P%d]\n%s\n\n", idx, c.Text)

		qText := fmt.Sprintf("Does passage [P%d] contain concrete evidence relevant to answering the query under the stated criteria?", idx)
		if req.Mode == "rubric" {
			qText = fmt.Sprintf("Rate passage [P%d] on how strongly it matches the query and taste criteria.", idx)
			questions = append(questions, map[string]any{
				"id":       c.Key,
				"type":     "score",
				"question": qText,
				"scale":    map[string]int{"min": 1, "max": 5},
			})
		} else {
			questions = append(questions, map[string]any{
				"id":       c.Key,
				"type":     "boolean",
				"question": qText,
			})
		}
	}

	jctx, cancel := context.WithTimeout(ctx, time.Duration(deadlineMs)*time.Millisecond)
	defer cancel()

	payload := map[string]any{
		"contents": []map[string]any{
			{"parts": []map[string]any{{"text": contextBuf.String()}}},
		},
		"questions": questions,
	}
	t0 := time.Now()
	raw, err := g.doPost(jctx, payload)
	lat := int(time.Since(t0).Milliseconds())
	if err != nil {
		return nil, err
	}

	var parsed struct {
		Decisions []struct {
			ID          string             `json:"id"`
			Probability float64            `json:"probability"`
			Score       float64            `json:"score"`
			Probs       map[string]float64 `json:"probabilities"`
		} `json:"decisions"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("decode gemini decision response: %w", err)
	}

	scores := make(map[string]ScoreItem, len(parsed.Decisions))
	for _, d := range parsed.Decisions {
		if req.Mode == "rubric" {
			norm := d.Score / 5.0
			scores[d.ID] = ScoreItem{
				Key:          d.ID,
				RawScore:     norm,
				Prob:         nil, // honest: ordinal score != answerability probability
				DecisionType: "score",
			}
		} else {
			p := d.Probability
			if p == 0 && d.Probs["true"] > 0 {
				p = d.Probs["true"]
			}
			scores[d.ID] = ScoreItem{
				Key:          d.ID,
				RawScore:     p,
				Prob:         &p,
				DecisionType: "noul",
			}
		}
	}

	calRev := g.Model + ":native"
	calState := "calibrated"
	if req.Mode == "rubric" {
		calState = "none"
	}
	return &ScoreResponse{
		Provider:         g.Name(),
		ModelRev:         g.Model,
		CalibrationState: calState,
		CalibrationRev:   &calRev,
		JudgedCount:      len(scores),
		BudgetedCount:    len(budgeted),
		Scores:           scores,
		LatencyMs:        lat,
	}, nil
}

func (g *GeminiDecisionJudge) Classify(ctx context.Context, req ClassifyRequest) (*ClassifyResult, error) {
	q := map[string]any{
		"id":       "cls",
		"question": req.Question,
	}
	if len(req.Options) == 0 {
		q["type"] = "boolean"
	} else {
		q["type"] = "choice"
		q["options"] = req.Options
	}
	payload := map[string]any{
		"contents":  []map[string]any{{"parts": []map[string]any{{"text": req.Text}}}},
		"questions": []map[string]any{q},
	}
	raw, err := g.doPost(ctx, payload)
	if err != nil {
		return nil, err
	}
	var parsed struct {
		Decisions []struct {
			Label       string             `json:"label"`
			Probability float64            `json:"probability"`
			Probs       map[string]float64 `json:"probabilities"`
		} `json:"decisions"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil || len(parsed.Decisions) == 0 {
		return nil, fmt.Errorf("decode gemini classify response: %w", err)
	}
	d := parsed.Decisions[0]
	label := d.Label
	conf := d.Probability
	if label == "" && len(req.Options) == 0 {
		if conf >= 0.5 {
			label = "true"
		} else {
			label = "false"
			conf = 1.0 - conf
		}
	}
	return &ClassifyResult{Label: label, Confidence: conf, Probs: d.Probs, ModelRev: g.Model}, nil
}

func (g *GeminiDecisionJudge) doPost(ctx context.Context, payload map[string]any) ([]byte, error) {
	b, _ := json.Marshal(payload)
	url := fmt.Sprintf("%s/models/%s:decide", g.BaseURL, g.Model)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if g.APIKey != "" {
		if g.UseBear {
			req.Header.Set("Authorization", "Bearer "+g.APIKey)
		} else {
			req.Header.Set("x-goog-api-key", g.APIKey)
		}
	}
	resp, err := g.Client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("gemini decision status %d: %s", resp.StatusCode, string(raw))
	}
	return raw, nil
}
