package judge

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

const (
	// scoreRequestTokens is the size aimed for in one scoring request. The model reads about 70 tokens per
	// millisecond on top of a fixed 170 ms, so ten thousand tokens cost less than twice the fixed part, and
	// sending the parts side by side takes about as long as the slowest one.
	scoreRequestTokens = 10000
	maxScoreRequests   = 12
	scoreRetryDelay    = 150 * time.Millisecond

	scoreCacheSize = 20000
	scoreCacheTTL  = time.Hour
)

// scoreKey identifies everything a score depends on.
type scoreKey [sha256.Size]byte

type cachedScore struct {
	item     ScoreItem // without Key, which belongs to a request
	modelRev string
}

// passage is one distinct text+media item to score. Candidates that share an identical text+media payload share its score within one request.
type passage struct {
	key          scoreKey
	text         string
	imageDataURI string
	tokens       int
	cands        []string
}

type statusError struct {
	provider string
	code     int
	body     string
}

func (e *statusError) Error() string {
	return fmt.Sprintf("%s HTTP %d: %s", e.provider, e.code, e.body)
}

func (e *statusError) temporary() bool {
	return e.code == http.StatusTooManyRequests || e.code >= http.StatusInternalServerError
}

// decisionTransport keeps enough idle connections for the parallel requests of several searches.
func decisionTransport() http.RoundTripper {
	t, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return http.DefaultTransport
	}
	t = t.Clone()
	t.MaxIdleConnsPerHost = 4 * maxScoreRequests
	return t
}

// Score rates up to 128 candidates through LiteLLM POST /v1/decisions. It sends each distinct text once, reuses recent
// scores, and splits the rest into parallel requests. Either every request succeeds or Score fails: a ranking that
// mixes scored and unscored candidates would bury the unscored ones.
func (j *LiteLLMDecisionJudge) Score(ctx context.Context, req ScoreRequest) (*ScoreResponse, error) {
	if req.QueryImageDataURI != "" {
		return nil, fmt.Errorf("%s: multimodal image query scoring is not supported on text-only /v1/decisions endpoint", j.ProviderName)
	}
	for _, c := range req.Candidates {
		if c.ImageDataURI != "" {
			return nil, fmt.Errorf("%s: multimodal image scoring is not supported on text-only /v1/decisions endpoint", j.ProviderName)
		}
	}
	start := time.Now()
	budgeted := j.withinBudget(req)
	scores := make(map[string]ScoreItem, len(budgeted))
	modelRev := ""

	var missing []*passage
	seen := map[scoreKey]*passage{}
	for _, c := range budgeted {
		key := j.scoreKey(req, c.Text, c.ImageDataURI)
		if !req.NoCache {
			if hit, ok := j.scores.Get(key); ok {
				scores[c.Key] = hit.item.withKey(c.Key)
				modelRev = hit.modelRev
				continue
			}
		}
		p := seen[key]
		if p == nil {
			p = &passage{key: key, text: c.Text, imageDataURI: c.ImageDataURI, tokens: max(c.TokenCount, len(c.Text)/4)}
			seen[key] = p
			missing = append(missing, p)
		}
		p.cands = append(p.cands, c.Key)
	}

	deadlineMs := req.DeadlineMs
	if deadlineMs <= 0 {
		deadlineMs = 4000
	}
	callCtx, cancel := context.WithTimeout(ctx, time.Duration(deadlineMs)*time.Millisecond)
	defer cancel()
	g, gctx := errgroup.WithContext(callCtx)
	var mu sync.Mutex
	for _, part := range splitPassages(missing) {
		g.Go(func() error {
			items, rev, err := j.scorePassages(gctx, req, part)
			if err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			modelRev = rev
			for i, p := range part {
				item, ok := items[i]
				if !ok {
					continue // the model left this passage out
				}
				if !req.NoCache {
					j.scores.Set(p.key, cachedScore{item: item, modelRev: rev})
				}
				for _, k := range p.cands {
					scores[k] = item.withKey(k)
				}
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}

	if modelRev == "" {
		modelRev = j.Model
	}
	resp := &ScoreResponse{
		Provider:         j.Name(),
		ModelRev:         modelRev,
		CalibrationState: "calibrated",
		JudgedCount:      len(scores),
		BudgetedCount:    len(budgeted),
		Scores:           scores,
		LatencyMs:        int(time.Since(start).Milliseconds()),
	}
	if len(budgeted) > 0 {
		calRev := modelRev + ":decisions"
		resp.CalibrationRev = &calRev
	}
	if req.Mode == "rubric" {
		resp.CalibrationState = "none"
	}
	return resp, nil
}

// withinBudget returns the leading candidates that fit the request's candidate and token limits.
func (j *LiteLLMDecisionJudge) withinBudget(req ScoreRequest) []Candidate {
	maxCand := req.MaxCandidates
	if maxCand <= 0 || maxCand > 128 {
		maxCand = 40
	}
	maxTok := req.MaxTokens
	if maxTok <= 0 {
		maxTok = 32000
	}
	used := 0
	for i, c := range req.Candidates {
		ct := c.TokenCount
		if ct <= 0 {
			ct = max(1, len(strings.Fields(c.Text))*13/10)
		}
		if i >= maxCand || (i > 0 && used+ct > maxTok) {
			return req.Candidates[:i]
		}
		used += ct
	}
	return req.Candidates
}

func (j *LiteLLMDecisionJudge) scoreKey(req ScoreRequest, text, imageDataURI string) scoreKey {
	mode := "predicate"
	if req.Mode == "rubric" {
		mode = "rubric"
	}
	h := sha256.New()
	for _, part := range []string{req.CacheScope, j.Model, mode, req.Query, strings.TrimSpace(req.Criteria), text, imageDataURI} {
		fmt.Fprintf(h, "%d:%s", len(part), part) // lengths keep neighbouring parts apart
	}
	return scoreKey(h.Sum(nil))
}

// splitPassages deals passages into requests in turn, so that every request holds the same mix of likely and unlikely
// ones and the model compares each passage with a similar set.
func splitPassages(ps []*passage) [][]*passage {
	if len(ps) == 0 {
		return nil
	}
	total := 0
	for _, p := range ps {
		total += p.tokens
	}
	n := min(maxScoreRequests, len(ps), 1+(total-1)/scoreRequestTokens)
	parts := make([][]*passage, max(1, n))
	for i, p := range ps {
		parts[i%len(parts)] = append(parts[i%len(parts)], p)
	}
	return parts
}

// scorePassages scores one part in one request and returns the scores by position. It tries again once after a failure
// that may pass, because a search now depends on several requests instead of one.
func (j *LiteLLMDecisionJudge) scorePassages(ctx context.Context, req ScoreRequest, ps []*passage) (map[int]ScoreItem, string, error) {
	var input strings.Builder
	input.WriteString("Query: ")
	input.WriteString(req.Query)
	if criteria := strings.TrimSpace(req.Criteria); criteria != "" {
		input.WriteString("\nCriteria: ")
		input.WriteString(criteria)
	}
	input.WriteString("\n\nCandidate Passages:\n")
	questions := make([]map[string]any, len(ps))
	position := make(map[string]int, len(ps))
	for i, p := range ps {
		if p.imageDataURI != "" {
			return nil, "", fmt.Errorf("%s: multimodal image scoring is not supported on text-only /v1/decisions endpoint", j.ProviderName)
		}
		fmt.Fprintf(&input, "[P%d]\n%s\n\n", i, p.text)
		name := fmt.Sprintf("p_%d", i)
		position[name] = i
		if req.Mode == "rubric" {
			questions[i] = map[string]any{
				"type":         "score",
				"name":         name,
				"instructions": fmt.Sprintf("Rate how strongly passage [P%d] matches the query and criteria.", i),
				"levels": []map[string]string{
					{"label": "irrelevant"},
					{"label": "weak"},
					{"label": "partial"},
					{"label": "good"},
					{"label": "strong"},
					{"label": "exact"},
				},
			}
		} else {
			questions[i] = map[string]any{
				"type":         "predicate",
				"name":         name,
				"instructions": fmt.Sprintf("Does passage [P%d] contain concrete evidence relevant to the query and criteria?", i),
			}
		}
	}

	parsed, _, err := j.call(ctx, input.String(), questions)
	if err != nil && ctx.Err() == nil && mayPass(err) {
		select {
		case <-time.After(scoreRetryDelay):
			parsed, _, err = j.call(ctx, input.String(), questions)
		case <-ctx.Done():
		}
	}
	if err != nil {
		return nil, "", err
	}

	items := make(map[int]ScoreItem, len(ps))
	for i, a := range parsed.Answers {
		pos, ok := position[a.Name]
		if !ok {
			if a.Name != "" || i >= len(ps) {
				continue
			}
			pos = i // unnamed answers come in the order of the questions
		}
		if req.Mode == "rubric" || a.Type == "score" {
			// An ordinal score is not a calibrated probability.
			items[pos] = ScoreItem{RawScore: a.Score / 5.0, DecisionType: "score"}
		} else {
			prob := a.Probability
			items[pos] = ScoreItem{RawScore: prob, Prob: &prob, DecisionType: "predicate"}
		}
	}
	rev := parsed.Model
	if rev == "" {
		rev = j.Model
	}
	return items, rev, nil
}

func mayPass(err error) bool {
	var se *statusError
	if errors.As(err, &se) {
		return se.temporary()
	}
	return true
}

func (s ScoreItem) withKey(key string) ScoreItem {
	s.Key = key
	return s
}
