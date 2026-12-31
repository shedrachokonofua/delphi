package rank

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/judge"
	"github.com/shedrachokonofua/delphi/internal/media"
)

var (
	ErrBadRequest      = errors.New("bad rank request")
	ErrEgressForbidden = errors.New("model egress forbidden")
)

const (
	MaxCandidates      = 128
	MaxCriteria        = 12
	MaxDealbreakers    = 16
	MaxImagesPerReq    = 16
	DefaultDeadlineMs  = 5000
	MaxDeadlineMs      = 30000
	EgressLocalOnly    = "local_only"
	EgressAllowExtern  = "allow_external"
	OutcomeOK          = "ok"
	OutcomeAbstain     = "abstain"
	OutcomeDegraded    = "degraded"
	OnFailureAbstain   = "abstain"
	OnFailureError     = "error"
)

// Candidate is an arbitrary, unindexed item submitted strictly for one transient ranking request.
// Candidates are never written to PostgreSQL, feature logs, feedback tables, or shared judge caches.
type Candidate struct {
	ID          string            `json:"id" minLength:"1" maxLength:"256"`
	Title       string            `json:"title,omitempty"`
	Text        string            `json:"text,omitempty"`
	ImageURI    string            `json:"image_uri,omitempty"`
	ImageBase64 string            `json:"image_base64,omitempty"`
	ImageMime   string            `json:"image_mime,omitempty"`
	Attributes  map[string]string `json:"attributes,omitempty"`
}

// Preferences encodes caller-supplied personal preference context for transient ranking.
type Preferences struct {
	Summary          string   `json:"summary,omitempty"`
	PositiveExamples []string `json:"positive_examples,omitempty" maxItems:"12"`
	NegativeExamples []string `json:"negative_examples,omitempty" maxItems:"12"`
	ContextTags      []string `json:"context_tags,omitempty" maxItems:"16"`
}

// Criterion defines one weighted rubric dimension.
type Criterion struct {
	Name        string  `json:"name" minLength:"1" maxLength:"64"`
	Description string  `json:"description,omitempty"`
	Weight      float64 `json:"weight,omitempty"`
	Required    bool    `json:"required,omitempty"`
}

// Dealbreaker defines a deterministic structured-attribute elimination rule.
type Dealbreaker struct {
	Field string `json:"field" minLength:"1" maxLength:"64"`
	Op    string `json:"op" enum:"eq,neq,gt,gte,lt,lte,in,exists"`
	Value string `json:"value,omitempty"`
}

// Rubric configures ranking criteria, weights, and deterministic dealbreakers.
type Rubric struct {
	Instructions string        `json:"instructions,omitempty"`
	Criteria     []Criterion   `json:"criteria,omitempty" maxItems:"12"`
	Dealbreakers []Dealbreaker `json:"dealbreakers,omitempty" maxItems:"16"`
}

// Request configures one stateless, zero-persistence transient candidate ranking call.
type Request struct {
	Query           string       `json:"query,omitempty"`
	Candidates      []Candidate  `json:"candidates" minItems:"1" maxItems:"128"`
	Preferences     *Preferences `json:"preferences,omitempty"`
	Rubric          *Rubric      `json:"rubric,omitempty"`
	Provider        string       `json:"provider,omitempty"`
	EgressPolicy    string       `json:"egress_policy,omitempty" enum:"local_only,allow_external"`
	CallerCanEgress bool         `json:"-"` // set strictly from authenticated principal/grants, never from request JSON
	Limit           int          `json:"limit,omitempty" minimum:"1" maximum:"128"`
	DeadlineMs      int          `json:"deadline_ms,omitempty" minimum:"100" maximum:"30000"`
	MaxTokens       int          `json:"max_tokens,omitempty" minimum:"256" maximum:"65536"`
	AbstainBelow    *float64     `json:"abstain_below,omitempty" minimum:"0" maximum:"1"`
	MinMargin       *float64     `json:"min_margin,omitempty" minimum:"0" maximum:"1"`
	OnFailure       string       `json:"on_failure,omitempty" enum:"abstain,error"`
}

// CriterionScore explains how one rubric criterion contributed to a candidate's score.
type CriterionScore struct {
	Name         string  `json:"name"`
	Weight       float64 `json:"weight"`
	RawScore     float64 `json:"raw_score"`
	Contribution float64 `json:"contribution"`
	Source       string  `json:"source"` // model | heuristic
}

// RankedItem contains the per-item ranking, score, uncertainty, dealbreakers, and explanation.
type RankedItem struct {
	Rank             int              `json:"rank"`
	ID               string           `json:"id"`
	Score            float64          `json:"score"`
	Confidence       float64          `json:"confidence"`
	Uncertainty      float64          `json:"uncertainty"`
	CalibrationState string           `json:"calibration_state"`
	Abstained        bool             `json:"abstained"`
	DealbreakersHit  []string         `json:"dealbreakers_hit,omitempty"`
	CriterionScores  []CriterionScore `json:"criterion_scores,omitempty"`
	Explanation      string           `json:"explanation"`
}

// Result is the complete stateless ranking response with honest coverage and abstention metadata.
type Result struct {
	Outcome          string              `json:"outcome" enum:"ok,abstain,degraded"`
	AbstainReason    string              `json:"abstain_reason,omitempty"`
	Provider         string              `json:"provider"`
	ModelRev         string              `json:"model_rev,omitempty"`
	EgressUsed       bool                `json:"egress_used"`
	CalibrationState string              `json:"calibration_state"`
	Persisted        bool                `json:"persisted"`
	Items            []RankedItem        `json:"items" nullable:"false"`
	Coverage         db.SemanticCoverage `json:"coverage"`
	TimingMs         int                 `json:"timing_ms"`
}

// Engine executes stateless, zero-persistence, egress-controlled transient ranking.
type Engine struct {
	Judges       map[string]judge.Judge
	MediaFetcher *media.Fetcher
}

func NewEngine(fetcher *media.Fetcher, judges ...judge.Judge) *Engine {
	jm := make(map[string]judge.Judge, len(judges))
	for _, j := range judges {
		if j != nil {
			jm[j.Name()] = j
		}
	}
	return &Engine{Judges: jm, MediaFetcher: fetcher}
}

type candWork struct {
	cand            Candidate
	text            string
	imageDataURI    string
	dealbreakersHit []string
	score           float64
	confidence      float64
	uncertainty     float64
	calState        string
	abstained       bool
	critScores      []CriterionScore
	explanation     string
}

// Rank evaluates arbitrary unindexed candidates against personal preferences and a typed rubric.
// Guarantees: zero DB writes, NoCache=true on every model call, strict egress enforcement,
// deterministic dealbreakers, per-item scores/uncertainty/explanations, and graceful abstention.
func (e *Engine) Rank(ctx context.Context, req Request) (*Result, error) {
	t0 := time.Now()
	if len(req.Candidates) == 0 || len(req.Candidates) > MaxCandidates {
		return nil, fmt.Errorf("%w: candidates must contain 1..%d items", ErrBadRequest, MaxCandidates)
	}
	seenIDs := make(map[string]struct{}, len(req.Candidates))
	for _, c := range req.Candidates {
		id := strings.TrimSpace(c.ID)
		if id == "" {
			return nil, fmt.Errorf("%w: candidate id is required", ErrBadRequest)
		}
		if _, dup := seenIDs[id]; dup {
			return nil, fmt.Errorf("%w: duplicate candidate id %q", ErrBadRequest, id)
		}
		seenIDs[id] = struct{}{}
	}

	egressPolicy := strings.ToLower(strings.TrimSpace(req.EgressPolicy))
	if egressPolicy == "" {
		egressPolicy = EgressLocalOnly
	}
	if egressPolicy != EgressLocalOnly && egressPolicy != EgressAllowExtern {
		return nil, fmt.Errorf("%w: invalid egress_policy %q", ErrBadRequest, egressPolicy)
	}
	onFailure := strings.ToLower(strings.TrimSpace(req.OnFailure))
	if onFailure == "" {
		onFailure = OnFailureAbstain
	}
	if onFailure != OnFailureAbstain && onFailure != OnFailureError {
		return nil, fmt.Errorf("%w: invalid on_failure %q", ErrBadRequest, onFailure)
	}

	limit := req.Limit
	if limit <= 0 || limit > len(req.Candidates) {
		limit = len(req.Candidates)
	}
	deadlineMs := req.DeadlineMs
	if deadlineMs <= 0 {
		deadlineMs = DefaultDeadlineMs
	}
	if deadlineMs > MaxDeadlineMs {
		deadlineMs = MaxDeadlineMs
	}
	ctx, cancel := context.WithTimeout(ctx, time.Duration(deadlineMs)*time.Millisecond)
	defer cancel()
	maxTokens := req.MaxTokens
	if maxTokens <= 0 {
		maxTokens = 32000
	}

	// Resolve requested provider strictly against explicit egress controls.
	prov := strings.TrimSpace(req.Provider)
	if prov == "" {
		if _, ok := e.Judges["local_rerank"]; ok {
			prov = "local_rerank"
		} else if egressPolicy == EgressAllowExtern && req.CallerCanEgress {
			for name, j := range e.Judges {
				if j != nil {
					prov = name
					break
				}
			}
		}
	}
	activeJudge := e.Judges[prov]
	if activeJudge == nil && prov != "" && prov != "none" {
		if onFailure == OnFailureError {
			return nil, fmt.Errorf("%w: unknown ranking provider %q", ErrBadRequest, prov)
		}
	}
	if activeJudge != nil && activeJudge.RequiresEgress() {
		if egressPolicy != EgressAllowExtern {
			return nil, fmt.Errorf("%w: provider %q requires egress_policy=allow_external", ErrEgressForbidden, activeJudge.Name())
		}
		if !req.CallerCanEgress {
			return nil, fmt.Errorf("%w: caller is not authorized for external model egress (%s)", ErrEgressForbidden, activeJudge.Name())
		}
	}

	cov := db.SemanticCoverage{
		Eligible: int64(len(req.Candidates)),
		Limit:    limit,
	}

	if req.Rubric != nil {
		if len(req.Rubric.Criteria) > MaxCriteria {
			return nil, fmt.Errorf("%w: criteria count %d exceeds max %d", ErrBadRequest, len(req.Rubric.Criteria), MaxCriteria)
		}
		if len(req.Rubric.Dealbreakers) > MaxDealbreakers {
			return nil, fmt.Errorf("%w: dealbreakers count %d exceeds max %d", ErrBadRequest, len(req.Rubric.Dealbreakers), MaxDealbreakers)
		}
		for _, cr := range req.Rubric.Criteria {
			if cr.Required {
				return nil, fmt.Errorf("%w: rubric criterion %q has required=true which is not supported by single-score judges; use dealbreakers for mandatory constraints", ErrBadRequest, cr.Name)
			}
		}
		for _, dbk := range req.Rubric.Dealbreakers {
			if err := validateDealbreaker(dbk); err != nil {
				return nil, err
			}
		}
	}
	for _, c := range req.Candidates {
		if strings.TrimSpace(c.ImageURI) != "" {
			return nil, fmt.Errorf("%w: image_uri is not permitted on transient /v1/rank (prevents credentialed cross-tenant fetches); pass inline image_base64 instead", ErrBadRequest)
		}
	}

	// Phase 1: Deterministic structured-attribute dealbreaker checks (no model call required).
	works := make([]candWork, len(req.Candidates))
	var eligibleIdxs []int
	imagesUsed := 0

	for i, c := range req.Candidates {
		w := candWork{
			cand:        c,
			text:        formatCandidateText(c),
			calState:    "none",
			uncertainty: 1.0,
		}
		if req.Rubric != nil {
			for _, dbk := range req.Rubric.Dealbreakers {
				hit, unparseable := evalDealbreakerStrict(c.Attributes, dbk)
				if hit {
					w.dealbreakersHit = append(w.dealbreakersHit, fmt.Sprintf("%s %s %s", dbk.Field, dbk.Op, dbk.Value))
				} else if unparseable {
					w.dealbreakersHit = append(w.dealbreakersHit, fmt.Sprintf("%s %s %s (unparseable)", dbk.Field, dbk.Op, dbk.Value))
				}
			}
		}
		if len(w.dealbreakersHit) > 0 {
			w.explanation = "eliminated by dealbreaker: " + strings.Join(w.dealbreakersHit, "; ")
			cov.Excluded++
			works[i] = w
			continue
		}
		// Prepare bounded inline image attachment if supplied (pixel-bomb guarded; URI rejected above).
		if c.ImageBase64 != "" {
			if activeJudge != nil && !judge.SupportsImages(activeJudge) {
				cov.AddDegradedLeg("provider_no_image_support")
			} else if ctx.Err() != nil {
				cov.AddDegradedLeg("image_fetch_timeout")
			} else if imagesUsed >= MaxImagesPerReq {
				cov.AddDegradedLeg("image_budget_exceeded")
			} else {
				imagesUsed++
				if imgURI, err := e.loadCandidateImage(ctx, c, egressPolicy); err == nil && imgURI != "" {
					w.imageDataURI = imgURI
				} else if err != nil {
					cov.AddDegradedLeg("image_load_failed")
				}
			}
		}
		// Never score a candidate with zero usable text and zero usable image.
		if strings.TrimSpace(w.text) == "" && w.imageDataURI == "" {
			w.abstained = true
			w.explanation = "candidate has no usable text or image content; abstained"
			cov.Excluded++
			works[i] = w
			continue
		}
		eligibleIdxs = append(eligibleIdxs, i)
		works[i] = w
	}

	res := &Result{
		Outcome:          OutcomeOK,
		Provider:         prov,
		EgressUsed:       activeJudge != nil && activeJudge.RequiresEgress(),
		CalibrationState: "none",
		Persisted:        false,
	}

	if len(eligibleIdxs) == 0 {
		res.Outcome = OutcomeAbstain
		res.AbstainReason = "all_candidates_excluded_by_dealbreakers"
		cov.Finalize()
		res.Coverage = cov
		res.Items = finalizeRankedItems(works, limit)
		res.TimingMs = int(time.Since(t0).Milliseconds())
		return res, nil
	}

	// Phase 2: Model scoring (strictly NoCache=true, zero persistence).
	criteriaPrompt := buildRubricPrompt(req.Preferences, req.Rubric)
	queryText := strings.TrimSpace(req.Query)
	if queryText == "" {
		queryText = "Rank candidates according to the user's preferences and rubric."
	}

	if activeJudge == nil || prov == "none" {
		if onFailure == OnFailureError {
			return nil, fmt.Errorf("%w: no ranking provider available", ErrBadRequest)
		}
		for _, idx := range eligibleIdxs {
			works[idx].abstained = true
			works[idx].explanation = "no ranking model configured; abstained instead of fabricating scores"
		}
		cov.AddDegradedLeg("provider_unavailable")
		cov.Finalize()
		res.Outcome = OutcomeAbstain
		res.AbstainReason = "provider_unavailable"
		res.Coverage = cov
		res.Items = finalizeRankedItems(works, limit)
		res.TimingMs = int(time.Since(t0).Milliseconds())
		return res, nil
	}

	jCands := make([]judge.Candidate, 0, len(eligibleIdxs))
	for _, idx := range eligibleIdxs {
		w := works[idx]
		jCands = append(jCands, judge.Candidate{
			Key:          w.cand.ID,
			Text:         w.text,
			ImageDataURI: w.imageDataURI,
			TokenCount:   max(1, len(strings.Fields(w.text))*13/10),
		})
	}

	jMode := "rubric"
	if req.Rubric == nil || (len(req.Rubric.Criteria) == 0 && strings.TrimSpace(req.Rubric.Instructions) == "") {
		jMode = "relevance"
	}

	jResp, err := activeJudge.Score(ctx, judge.ScoreRequest{
		Query:         queryText,
		Criteria:      criteriaPrompt,
		Mode:          jMode,
		Candidates:    jCands,
		MaxCandidates: len(jCands),
		MaxTokens:     maxTokens,
		MaxImages:     MaxImagesPerReq,
		DeadlineMs:    deadlineMs,
		NoCache:       true, // strict zero-cache invariant for transient candidates
	})
	if err != nil {
		if onFailure == OnFailureError {
			return nil, fmt.Errorf("ranking provider %q failed: %w", activeJudge.Name(), err)
		}
		reason := "provider_failed"
		if errors.Is(err, context.DeadlineExceeded) {
			reason = "provider_timeout"
		}
		for _, idx := range eligibleIdxs {
			works[idx].abstained = true
			works[idx].explanation = fmt.Sprintf("model %s unavailable (%s); abstained", activeJudge.Name(), reason)
		}
		cov.AddDegradedLeg(reason)
		cov.Finalize()
		res.Outcome = OutcomeDegraded
		res.AbstainReason = reason
		res.Coverage = cov
		res.Items = finalizeRankedItems(works, limit)
		res.TimingMs = int(time.Since(t0).Milliseconds())
		return res, nil
	}

	res.ModelRev = jResp.ModelRev
	res.CalibrationState = jResp.CalibrationState

	// Collect rubric criterion names purely for grounded attribute explanations (never fabricate per-criterion model scores).
	normCriteria := normalizeCriteria(req.Rubric)
	var topScore, secondScore float64 = -1, -1
	var scoredCount int64

	for _, idx := range eligibleIdxs {
		w := &works[idx]
		sc, ok := jResp.Scores[w.cand.ID]
		if !ok {
			w.abstained = true
			w.explanation = "model omitted candidate from response; abstained"
			cov.AddDegradedLeg("partial_model_response")
			continue
		}
		scoredCount++
		raw := clamp01(sc.RawScore)
		w.score = raw
		w.calState = jResp.CalibrationState
		if sc.Prob != nil {
			p := clamp01(*sc.Prob)
			w.confidence = max(p, 1.0-p)
			w.uncertainty = binaryEntropy(p)
		} else {
			w.confidence = raw
			w.uncertainty = 1.0 - math.Abs(2.0*raw-1.0)
			if jResp.CalibrationState == "none" {
				// Honest uncalibrated floor so callers never mistake ordinal/rerank scores for certainty.
				w.uncertainty = max(w.uncertainty, 0.25)
			}
		}

		// Record only aggregate-score grounded explanations; do NOT duplicate the aggregate score
		// across criteria as fake Source="model" per-criterion scores.
		var reasons []string
		for _, cr := range normCriteria {
			if attrVal, hasAttr := w.cand.Attributes[cr.Name]; hasAttr && strings.TrimSpace(attrVal) != "" {
				reasons = append(reasons, fmt.Sprintf("%s=%s", cr.Name, attrVal))
			}
		}
		if len(reasons) > 0 {
			w.explanation = fmt.Sprintf("aggregate score=%.3f (%s, %s; %s)", w.score, activeJudge.Name(), sc.DecisionType, strings.Join(reasons, ", "))
		} else {
			w.explanation = fmt.Sprintf("aggregate score=%.3f (%s, %s; calibration=%s)", w.score, activeJudge.Name(), sc.DecisionType, w.calState)
		}

		if w.score > topScore {
			secondScore = topScore
			topScore = w.score
		} else if w.score > secondScore {
			secondScore = w.score
		}
	}

	cov.Processed = scoredCount
	if scoredCount < int64(len(eligibleIdxs)) {
		cov.Excluded += int64(len(eligibleIdxs)) - scoredCount
	}
	cov.Finalize()
	res.Coverage = cov

	// Phase 3: Graceful abstention gates (low confidence or ambiguous margin).
	if scoredCount == 0 {
		res.Outcome = OutcomeAbstain
		res.AbstainReason = "no_candidates_scored"
	} else if req.AbstainBelow != nil && topScore < *req.AbstainBelow {
		res.Outcome = OutcomeAbstain
		res.AbstainReason = fmt.Sprintf("top_score_below_threshold (%.3f < %.3f)", topScore, *req.AbstainBelow)
	} else if req.MinMargin != nil && scoredCount >= 2 && (topScore-secondScore) < *req.MinMargin {
		res.Outcome = OutcomeAbstain
		res.AbstainReason = fmt.Sprintf("margin_below_threshold (%.3f < %.3f)", topScore-secondScore, *req.MinMargin)
	} else if len(cov.DegradedLegs) > 0 {
		res.Outcome = OutcomeDegraded
	}

	res.Items = finalizeRankedItems(works, limit)
	res.TimingMs = int(time.Since(t0).Milliseconds())
	return res, nil
}

func (e *Engine) loadCandidateImage(ctx context.Context, c Candidate, _ string) (string, error) {
	var data []byte
	mime := strings.TrimSpace(c.ImageMime)
	if c.ImageBase64 != "" {
		raw := c.ImageBase64
		if strings.HasPrefix(raw, "data:") {
			if idx := strings.Index(raw, ","); idx > 0 {
				meta := raw[5:idx]
				if semi := strings.Index(meta, ";"); semi > 0 && mime == "" {
					mime = meta[:semi]
				}
				raw = raw[idx+1:]
			}
		}
		var err error
		data, err = base64.StdEncoding.DecodeString(strings.TrimSpace(raw))
		if err != nil {
			return "", err
		}
	} else if c.ImageURI != "" {
		if e.MediaFetcher == nil || !e.MediaFetcher.IsAllowed(c.ImageURI) {
			return "", media.ErrDisallowedOrigin
		}
		blob, err := e.MediaFetcher.Fetch(ctx, c.ImageURI, mime, "")
		if err != nil {
			return "", err
		}
		data = blob.Data
		if mime == "" {
			mime = blob.MimeType
		}
	}
	if len(data) == 0 {
		return "", nil
	}
	norm, nmime, _, _, err := media.NormalizeImage(data, mime, 768)
	if err != nil {
		return "", err
	}
	return media.ToDataURI(nmime, norm), nil
}

func formatCandidateText(c Candidate) string {
	var sb strings.Builder
	if strings.TrimSpace(c.Title) != "" {
		sb.WriteString(strings.TrimSpace(c.Title))
		sb.WriteByte('\n')
	}
	if strings.TrimSpace(c.Text) != "" {
		sb.WriteString(strings.TrimSpace(c.Text))
		sb.WriteByte('\n')
	}
	if len(c.Attributes) > 0 {
		keys := make([]string, 0, len(c.Attributes))
		for k := range c.Attributes {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		sb.WriteString("Attributes:\n")
		for _, k := range keys {
			sb.WriteString(k)
			sb.WriteString(": ")
			sb.WriteString(c.Attributes[k])
			sb.WriteByte('\n')
		}
	}
	return strings.TrimSpace(sb.String())
}

func buildRubricPrompt(prefs *Preferences, rubric *Rubric) string {
	var sb strings.Builder
	if prefs != nil {
		if s := strings.TrimSpace(prefs.Summary); s != "" {
			sb.WriteString("User preferences: ")
			sb.WriteString(s)
			sb.WriteByte('\n')
		}
		if len(prefs.ContextTags) > 0 {
			sb.WriteString("Context: ")
			sb.WriteString(strings.Join(prefs.ContextTags, ", "))
			sb.WriteByte('\n')
		}
		if len(prefs.PositiveExamples) > 0 {
			sb.WriteString("Liked examples: ")
			sb.WriteString(strings.Join(prefs.PositiveExamples, " | "))
			sb.WriteByte('\n')
		}
		if len(prefs.NegativeExamples) > 0 {
			sb.WriteString("Disliked examples: ")
			sb.WriteString(strings.Join(prefs.NegativeExamples, " | "))
			sb.WriteByte('\n')
		}
	}
	if rubric != nil {
		if inst := strings.TrimSpace(rubric.Instructions); inst != "" {
			sb.WriteString("Rubric: ")
			sb.WriteString(inst)
			sb.WriteByte('\n')
		}
		for _, cr := range rubric.Criteria {
			w := cr.Weight
			if w <= 0 {
				w = 1.0
			}
			fmt.Fprintf(&sb, "- %s (weight=%.2f): %s\n", cr.Name, w, strings.TrimSpace(cr.Description))
		}
	}
	return strings.TrimSpace(sb.String())
}

func normalizeCriteria(r *Rubric) []Criterion {
	if r == nil || len(r.Criteria) == 0 {
		return nil
	}
	out := make([]Criterion, len(r.Criteria))
	sum := 0.0
	for i, c := range r.Criteria {
		w := c.Weight
		if w <= 0 {
			w = 1.0
		}
		out[i] = Criterion{Name: c.Name, Description: c.Description, Weight: w, Required: c.Required}
		sum += w
	}
	if sum > 0 {
		for i := range out {
			out[i].Weight /= sum
		}
	}
	return out
}

func validateDealbreaker(d Dealbreaker) error {
	if strings.TrimSpace(d.Field) == "" {
		return fmt.Errorf("%w: dealbreaker field is required", ErrBadRequest)
	}
	switch d.Op {
	case "exists", "eq", "neq", "in":
		return nil
	case "gt", "gte", "lt", "lte":
		if _, err := parseDealbreakerFloat(d.Value); err != nil {
			return fmt.Errorf("%w: dealbreaker %s %s requires numeric value, got %q", ErrBadRequest, d.Field, d.Op, d.Value)
		}
		return nil
	default:
		return fmt.Errorf("%w: invalid dealbreaker op %q", ErrBadRequest, d.Op)
	}
}

func parseDealbreakerFloat(raw string) (float64, error) {
	s := strings.TrimSpace(raw)
	s = strings.TrimLeft(s, "$€£¥")
	s = strings.ReplaceAll(s, ",", "")
	v, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, fmt.Errorf("invalid number %q", raw)
	}
	return v, nil
}

// evalDealbreakerStrict returns (hit, unparseable). Numeric dealbreakers fail closed when a
// present attribute value cannot be parsed so malformed strings like "$abc" cannot bypass caps.
func evalDealbreakerStrict(attrs map[string]string, d Dealbreaker) (bool, bool) {
	val, exists := attrs[d.Field]
	switch d.Op {
	case "exists":
		want := !strings.EqualFold(d.Value, "false")
		if want {
			return !exists || strings.TrimSpace(val) == "", false
		}
		return exists && strings.TrimSpace(val) != "", false
	case "eq":
		return exists && strings.EqualFold(strings.TrimSpace(val), strings.TrimSpace(d.Value)), false
	case "neq":
		return !exists || !strings.EqualFold(strings.TrimSpace(val), strings.TrimSpace(d.Value)), false
	case "in":
		if !exists {
			return false, false
		}
		for _, part := range strings.Split(d.Value, ",") {
			if strings.EqualFold(strings.TrimSpace(val), strings.TrimSpace(part)) {
				return true, false
			}
		}
		return false, false
	case "gt", "gte", "lt", "lte":
		if !exists || strings.TrimSpace(val) == "" {
			return false, false
		}
		av, errA := parseDealbreakerFloat(val)
		tv, errT := parseDealbreakerFloat(d.Value)
		if errA != nil || errT != nil {
			return false, true
		}
		switch d.Op {
		case "gt":
			return av > tv, false
		case "gte":
			return av >= tv, false
		case "lt":
			return av < tv, false
		case "lte":
			return av <= tv, false
		}
	}
	return false, true
}

func binaryEntropy(p float64) float64 {
	if p <= 0 || p >= 1 {
		return 0
	}
	return -(p*math.Log2(p) + (1-p)*math.Log2(1-p))
}

func clamp01(v float64) float64 {
	if math.IsNaN(v) {
		return 0
	}
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}

func finalizeRankedItems(works []candWork, limit int) []RankedItem {
	items := make([]RankedItem, len(works))
	for i, w := range works {
		items[i] = RankedItem{
			ID:               w.cand.ID,
			Score:            w.score,
			Confidence:       w.confidence,
			Uncertainty:      w.uncertainty,
			CalibrationState: w.calState,
			Abstained:        w.abstained,
			DealbreakersHit:  w.dealbreakersHit,
			CriterionScores:  w.critScores,
			Explanation:      w.explanation,
		}
	}
	sort.SliceStable(items, func(i, j int) bool {
		// Eligible non-abstained items first; dealbreaker/abstained items trail with Rank=0.
		ei := !items[i].Abstained && len(items[i].DealbreakersHit) == 0
		ej := !items[j].Abstained && len(items[j].DealbreakersHit) == 0
		if ei != ej {
			return ei
		}
		// Among trailing items, abstained items precede eliminated dealbreakers.
		if !ei {
			di := len(items[i].DealbreakersHit) > 0
			dj := len(items[j].DealbreakersHit) > 0
			if di != dj {
				return !di
			}
		}
		if items[i].Score != items[j].Score {
			return items[i].Score > items[j].Score
		}
		return items[i].ID < items[j].ID
	})
	rankNum := 1
	for i := range items {
		if !items[i].Abstained && len(items[i].DealbreakersHit) == 0 {
			items[i].Rank = rankNum
			rankNum++
		}
	}
	if limit > 0 && limit < len(items) {
		return items[:limit]
	}
	return items
}
