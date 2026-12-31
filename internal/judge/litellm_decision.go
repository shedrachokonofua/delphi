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

	"github.com/shedrachokonofua/delphi/internal/lru"
	"github.com/shedrachokonofua/delphi/internal/telemetry"
)

// ClassifyRequest runs a single-pass predicate/choice classification for async derived.* auto-tagging.
type ClassifyRequest struct {
	Text     string
	Question string
	Options  []string // empty => binary predicate; non-empty => choice
}

// ClassifyResult returns the predicted label, calibrated confidence, and model revision.
type ClassifyResult struct {
	Label      string
	Confidence float64
	Probs      map[string]float64
	ModelRev   string
}

// Classifier is implemented by decision-model judges for declarative async derived.* auto-tagging.
type Classifier interface {
	Classify(ctx context.Context, req ClassifyRequest) (*ClassifyResult, error)
}

// RouteRequest drives single-pass pre-retrieval query intent routing (0 output tokens).
type RouteRequest struct {
	CollectionName        string
	CollectionDescription string
	Query                 string
	DeadlineMs            int
}

// RouteDecision captures calibrated pre-retrieval routing signals from a Decision Model.
type RouteDecision struct {
	Provider           string
	ModelRev           string
	Strategy           string  // lexical | hybrid | semantic
	StrategyConfidence float64 // 0..1 calibrated confidence of chosen strategy
	NeedsRecencyProb   float64 // 0..1 calibrated probability query wants recent info
	NeedsGraphProb     float64 // 0..1 calibrated probability associative graph expansion helps
	NeedsJudgeProb     float64 // 0..1 calibrated probability post-retrieval judge helps
	LatencyMs          int
}

// Router is implemented by decision-model judges for pre-retrieval query routing.
type Router interface {
	Name() string
	RequiresEgress() bool
	Route(ctx context.Context, req RouteRequest) (*RouteDecision, error)
}

// LiteLLMDecisionJudge calls LiteLLM's unified native POST /v1/decisions endpoint.
// LiteLLM translates /v1/decisions across every configured decision model (Google gemini/gemini-decision-1,
// TypeSafe typesafe/jev-latest, OpenAI luna, Bespoke, Laya, Cloudflare clef-omni) using one scoped virtual key.
// Strictly requires admin `egress_allowed = true` on the collection unless Egress is explicitly false (local model).
type LiteLLMDecisionJudge struct {
	ProviderName string // e.g. "decision", "gemini_decision", "typesafe_jev"
	BaseURL      string // LiteLLM proxy root, e.g. http://litellm.litellm.svc.cluster.local:4000
	APIKey       string // Scoped LiteLLM virtual key
	Model        string // LiteLLM model_name, e.g. "gemini/gemini-decision-1"
	Egress       bool   // true for external cloud decision models
	Client       *http.Client

	scores *lru.Cache[scoreKey, cachedScore]
}

func NewLiteLLMDecisionJudge(providerName, baseURL, apiKey, model string, requiresEgress bool) *LiteLLMDecisionJudge {
	if providerName == "" {
		providerName = "decision"
	}
	if model == "" {
		model = "gemini/gemini-decision-1"
	}
	return &LiteLLMDecisionJudge{
		ProviderName: providerName,
		BaseURL:      strings.TrimRight(baseURL, "/"),
		APIKey:       apiKey,
		Model:        model,
		Egress:       requiresEgress,
		Client:       &http.Client{Timeout: 30 * time.Second, Transport: telemetry.Transport(decisionTransport())},
		scores:       lru.New[scoreKey, cachedScore](scoreCacheSize, scoreCacheTTL),
	}
}

func (j *LiteLLMDecisionJudge) Name() string         { return j.ProviderName }
func (j *LiteLLMDecisionJudge) RequiresEgress() bool { return j.Egress }
func (j *LiteLLMDecisionJudge) SupportsImages() bool { return false }
func (j *LiteLLMDecisionJudge) Prewarm(context.Context) {}

func (j *LiteLLMDecisionJudge) endpoint() string {
	if strings.HasSuffix(j.BaseURL, "/v1") {
		return j.BaseURL + "/decisions"
	}
	return j.BaseURL + "/v1/decisions"
}

type decisionResponse struct {
	Model   string `json:"model"`
	Answers []struct {
		Type          string  `json:"type"`
		Name          string  `json:"name"`
		Probability   float64 `json:"probability"`
		Choice        any     `json:"choice"`
		Score         float64 `json:"score"`
		Confidence    float64 `json:"confidence"`
		Probabilities []struct {
			Value       any     `json:"value"`
			Label       string  `json:"label"`
			Probability float64 `json:"probability"`
		} `json:"probabilities"`
	} `json:"answers"`
}

func (j *LiteLLMDecisionJudge) call(ctx context.Context, input string, questions []map[string]any) (*decisionResponse, int64, error) {
	if j.BaseURL == "" || j.APIKey == "" {
		return nil, 0, fmt.Errorf("%s: LiteLLM base URL and API key are required", j.ProviderName)
	}
	payload := map[string]any{
		"model":     j.Model,
		"input":     input,
		"questions": questions,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, j.endpoint(), bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+j.APIKey)

	start := time.Now()
	resp, err := j.Client.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	lat := time.Since(start).Milliseconds()
	if resp.StatusCode >= 300 {
		return nil, lat, &statusError{provider: j.ProviderName, code: resp.StatusCode, body: strings.TrimSpace(string(raw))}
	}
	var parsed decisionResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, lat, fmt.Errorf("parse /v1/decisions response: %w", err)
	}
	return &parsed, lat, nil
}

// Classify executes a single predicate or choice question via LiteLLM POST /v1/decisions.
func (j *LiteLLMDecisionJudge) Classify(ctx context.Context, req ClassifyRequest) (*ClassifyResult, error) {
	var q map[string]any
	if len(req.Options) == 0 {
		q = map[string]any{
			"type":         "predicate",
			"name":         "cls",
			"instructions": req.Question,
		}
	} else {
		choices := make([]map[string]any, 0, len(req.Options))
		for _, opt := range req.Options {
			choices = append(choices, map[string]any{"value": opt})
		}
		q = map[string]any{
			"type":         "choice",
			"name":         "cls",
			"instructions": req.Question,
			"choices":      choices,
		}
	}
	parsed, _, err := j.call(ctx, req.Text, []map[string]any{q})
	if err != nil {
		return nil, err
	}
	if len(parsed.Answers) == 0 {
		return nil, fmt.Errorf("%s: empty /v1/decisions answers", j.ProviderName)
	}
	a := parsed.Answers[0]
	modelRev := parsed.Model
	if modelRev == "" {
		modelRev = j.Model
	}
	res := &ClassifyResult{
		ModelRev: modelRev,
		Probs:    map[string]float64{},
	}
	if a.Type == "choice" || a.Choice != nil {
		res.Label = fmt.Sprint(a.Choice)
		res.Confidence = a.Confidence
		for _, item := range a.Probabilities {
			k := item.Label
			if item.Value != nil {
				k = fmt.Sprint(item.Value)
			}
			res.Probs[k] = item.Probability
			if res.Confidence == 0 && k == res.Label {
				res.Confidence = item.Probability
			}
		}
	} else {
		if a.Probability >= 0.5 {
			res.Label = "true"
			res.Confidence = a.Probability
		} else {
			res.Label = "false"
			res.Confidence = 1.0 - a.Probability
		}
		res.Probs["true"] = a.Probability
		res.Probs["false"] = 1.0 - a.Probability
	}
	return res, nil
}

// Route classifies query intent across retrieval strategy, recency sensitivity,
// associative graph utility, and post-retrieval judge need in one 0-output-token forward pass.
func (j *LiteLLMDecisionJudge) Route(ctx context.Context, req RouteRequest) (*RouteDecision, error) {
	deadlineMs := req.DeadlineMs
	if deadlineMs <= 0 {
		deadlineMs = 1500
	}
	var inputBuf strings.Builder
	inputBuf.WriteString("Collection: ")
	inputBuf.WriteString(req.CollectionName)
	if desc := strings.TrimSpace(req.CollectionDescription); desc != "" {
		inputBuf.WriteString(" — ")
		inputBuf.WriteString(desc)
	}
	inputBuf.WriteString("\nQuery: ")
	inputBuf.WriteString(strings.TrimSpace(req.Query))

	questions := []map[string]any{
		{
			"type":         "choice",
			"name":         "strategy",
			"instructions": "Choose the optimal retrieval strategy: 'lexical' for exact identifiers, codes, error strings, URLs, filenames, or literal keyword lookups; 'semantic' for abstract conceptual questions with few exact keywords; 'hybrid' for general questions benefiting from both keyword and semantic recall.",
			"choices": []map[string]string{
				{"value": "lexical"},
				{"value": "hybrid"},
				{"value": "semantic"},
			},
		},
		{
			"type":         "predicate",
			"name":         "needs_recency",
			"instructions": "Does the query ask for recent, latest, current, or time-sensitive information rather than evergreen knowledge?",
		},
		{
			"type":         "predicate",
			"name":         "needs_graph",
			"instructions": "Would expanding linked or related records via an associative graph (wikilinks, citations, references, connected notes) improve recall for this query?",
		},
		{
			"type":         "predicate",
			"name":         "needs_judge",
			"instructions": "Does this query have ambiguity, nuance, or multi-constraint intent that benefits from post-retrieval reranking/judging rather than fast RRF?",
		},
	}

	callCtx, cancel := context.WithTimeout(ctx, time.Duration(deadlineMs)*time.Millisecond)
	defer cancel()

	parsed, lat, err := j.call(callCtx, inputBuf.String(), questions)
	if err != nil {
		return nil, err
	}
	if len(parsed.Answers) == 0 {
		return nil, fmt.Errorf("%s: empty /v1/decisions routing answers", j.ProviderName)
	}

	modelRev := parsed.Model
	if modelRev == "" {
		modelRev = j.Model
	}
	dec := &RouteDecision{
		Provider:  j.Name(),
		ModelRev:  modelRev,
		Strategy:  "hybrid",
		LatencyMs: int(lat),
	}

	for _, a := range parsed.Answers {
		switch a.Name {
		case "strategy":
			if a.Choice != nil {
				s := strings.ToLower(strings.TrimSpace(fmt.Sprint(a.Choice)))
				if s == "lexical" || s == "hybrid" || s == "semantic" {
					dec.Strategy = s
				}
			}
			dec.StrategyConfidence = a.Confidence
			if dec.StrategyConfidence == 0 {
				for _, item := range a.Probabilities {
					k := item.Label
					if item.Value != nil {
						k = fmt.Sprint(item.Value)
					}
					if strings.EqualFold(k, dec.Strategy) {
						dec.StrategyConfidence = item.Probability
						break
					}
				}
			}
		case "needs_recency":
			dec.NeedsRecencyProb = a.Probability
		case "needs_graph":
			dec.NeedsGraphProb = a.Probability
		case "needs_judge":
			dec.NeedsJudgeProb = a.Probability
		}
	}
	return dec, nil
}
