package search

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/judge"
)

// FederatedTarget specifies one collection slice inside a federated multi-collection search.
type FederatedTarget struct {
	Collection      *db.Collection
	Profile         string
	Weight          float64
	Reserve         int // per-collection candidate reserve so huge corpora can't starve small ones
	FilterExpr      *string
	Where           *filter.Node
	MandatoryFilter *filter.Node
	ScopeHash       string
}

type FederatedRequest struct {
	Query            string
	Targets          []FederatedTarget
	Limit            int
	MaxPerCollection int
	View             string // compact | full | ids_only
	GlobalJudge      bool
	JudgeProvider    string // must be permitted by EVERY contributing collection's egress_allowed!
	JudgeCriteria    string
	PartialFailure   string // allow | error
	Explain          bool
	CallerIssuer     string
	CallerSubject    string
}

type FederatedHit struct {
	Collection string
	Hit
}

type CollectionStatus struct {
	Collection string
	Status     string // ok | degraded | error
	HitCount   int
	Error      *string
	LatencyMs  int
}

type FederatedResponse struct {
	SearchID         string
	Hits             []FederatedHit
	CollectionStatus []CollectionStatus
	EgressPermitted  bool
	Judged           bool
	TimingTotalMs    int
}

// SearchFederated searches across multiple independently-authorized collections without mixing raw BM25 IDF scales,
// enforcing per-collection candidate reserves, max_per_collection diversity, and strict egress_allowed intersection.
func (e *Engine) SearchFederated(ctx context.Context, req FederatedRequest) (*FederatedResponse, error) {
	t0 := time.Now()
	limit := req.Limit
	if limit <= 0 {
		limit = 15
	}
	if limit > 100 {
		limit = 100
	}
	maxPerCol := req.MaxPerCollection
	if maxPerCol <= 0 {
		maxPerCol = limit
	}
	view := req.View
	if view == "" {
		view = "compact"
	}

	// Strict egress intersection: an external judge may run ONLY if EVERY contributing collection allows egress!
	allAllowEgress := len(req.Targets) > 0
	for _, tgt := range req.Targets {
		if !tgt.Collection.EgressAllowed {
			allAllowEgress = false
			break
		}
	}

	type colOut struct {
		idx    int
		status CollectionStatus
		hits   []FederatedHit
	}
	results := make([]colOut, len(req.Targets))
	var wg sync.WaitGroup

	for i, tgt := range req.Targets {
		wg.Add(1)
		go func(idx int, t FederatedTarget) {
			defer wg.Done()
			tc := time.Now()
			reserve := t.Reserve
			if reserve <= 0 {
				reserve = 30
			}
			w := t.Weight
			if w <= 0 {
				w = 1.0
			}
			q := req.Query
			resp, err := e.Search(ctx, t.Collection, Request{
				Profile:         t.Profile,
				Query:           &q,
				Limit:           reserve,
				View:            view,
				FilterExpr:      t.FilterExpr,
				Where:           t.Where,
				MandatoryFilter: t.MandatoryFilter,
				ScopeHash:       t.ScopeHash,
				CallerIssuer:    req.CallerIssuer,
				CallerSubject:   req.CallerSubject,
				Explain:         req.Explain,
			})
			lat := int(time.Since(tc).Milliseconds())
			if err != nil {
				emsg := err.Error()
				results[idx] = colOut{
					idx: idx,
					status: CollectionStatus{
						Collection: t.Collection.Name,
						Status:     "error",
						Error:      &emsg,
						LatencyMs:  lat,
					},
				}
				return
			}
			st := "ok"
			if resp.Execution.Degraded {
				st = "degraded"
			}
			fh := make([]FederatedHit, 0, len(resp.Hits))
			// Fuse across collections via rank-normalized weighted RRF (never mixing raw BM25 IDF scales!)
			for rank, h := range resp.Hits {
				h.Score = w / (60.0 + float64(rank+1))
				fh = append(fh, FederatedHit{Collection: t.Collection.Name, Hit: h})
			}
			results[idx] = colOut{
				idx: idx,
				status: CollectionStatus{
					Collection: t.Collection.Name,
					Status:     st,
					HitCount:   len(fh),
					LatencyMs:  lat,
				},
				hits: fh,
			}
		}(i, tgt)
	}
	wg.Wait()

	var statuses []CollectionStatus
	var merged []FederatedHit
	for _, r := range results {
		statuses = append(statuses, r.status)
		if r.status.Status == "error" && req.PartialFailure == "error" {
			return nil, fmt.Errorf("collection %s failed: %s", r.status.Collection, *r.status.Error)
		}
		merged = append(merged, r.hits...)
	}

	sort.Slice(merged, func(i, j int) bool {
		if merged[i].Score != merged[j].Score {
			return merged[i].Score > merged[j].Score
		}
		return merged[i].RecordExternalID < merged[j].RecordExternalID
	})

	// Optional global Judge pass (strictly checking egress intersection across ALL collections!)
	judged := false
	if req.GlobalJudge && len(merged) > 0 && view != "ids_only" {
		prov := req.JudgeProvider
		if prov == "" {
			prov = "local_rerank"
		}
		j := e.Judges[prov]
		if j != nil {
			if j.RequiresEgress() && !allAllowEgress {
				return nil, fmt.Errorf("%w: federated global judge %q blocked because at least one collection has egress_allowed=false", ErrBadRequest, prov)
			}
			cands := make([]judge.Candidate, 0, min(len(merged), 40))
			for i, h := range merged {
				if i >= 40 {
					break
				}
				txt := ""
				if h.Title != nil {
					txt = *h.Title + "\n"
				}
				if h.Text != nil {
					txt += *h.Text
				} else if h.Snippet != nil {
					txt += *h.Snippet
				}
				cands = append(cands, judge.Candidate{
					Key:  fmt.Sprintf("%d", i),
					Text: txt,
				})
			}
			// Derive a deterministic cross-collection CacheScope so judge scores never leak across authz scopes.
			scopeParts := make([]string, 0, len(req.Targets))
			for _, tgt := range req.Targets {
				sh := tgt.ScopeHash
				if sh == "" {
					sh = "unscoped"
				}
				scopeParts = append(scopeParts, tgt.Collection.Name+"="+sh)
			}
			sort.Strings(scopeParts)
			fedCacheScope := HashCacheKey(ScopedCacheKey("federated", scopeParts...))

			tJudge := time.Now()
			jResp, err := j.Score(ctx, judge.ScoreRequest{
				Query:         req.Query,
				Criteria:      req.JudgeCriteria,
				Candidates:    cands,
				MaxCandidates: 40,
				MaxTokens:     16000,
				DeadlineMs:    4000,
				CacheScope:    fedCacheScope,
			})
			if err != nil {
				st := "error"
				if errors.Is(err, context.DeadlineExceeded) {
					st = "timeout"
				}
				e.Metrics.ObserveJudge(j.Name(), st, time.Since(tJudge))
			} else {
				e.Metrics.ObserveJudge(j.Name(), "ok", time.Since(tJudge))
				judged = true
				for i := range merged {
					if sc, ok := jResp.Scores[fmt.Sprintf("%d", i)]; ok {
						merged[i].Score = sc.RawScore
						merged[i].JudgeProb = sc.Prob
					}
				}
				sort.Slice(merged, func(i, j int) bool { return merged[i].Score > merged[j].Score })
			}
		}
	}

	// Enforce max_per_collection diversity cap
	perCol := map[string]int{}
	finalHits := make([]FederatedHit, 0, min(limit, len(merged)))
	for _, h := range merged {
		if perCol[h.Collection] >= maxPerCol {
			continue
		}
		perCol[h.Collection]++
		finalHits = append(finalHits, h)
		if len(finalHits) >= limit {
			break
		}
	}

	return &FederatedResponse{
		SearchID:         uuid.NewString(),
		Hits:             finalHits,
		CollectionStatus: statuses,
		EgressPermitted:  allAllowEgress,
		Judged:           judged,
		TimingTotalMs:    int(time.Since(t0).Milliseconds()),
	}, nil
}
