// Package feedbackprofile loads a caller's active, scoped, visibility-checked
// feedback profile from PostgreSQL so both `recommend` and `rank` share one
// consistent contract: server-side caller identity, expiry, retraction,
// supersession, row-level visibility before aggregation/evidence/revision,
// explicit truncation/error reporting, and deterministic profile revisions.
package feedbackprofile

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

const (
	// DefaultLimit caps how many active feedback rows are read per profile request.
	DefaultLimit = 50
	// MaxLimit bounds caller-requested feedback profile scan size.
	MaxLimit = 200
)

// Request scopes a caller's feedback profile query to one authorized collection.
type Request struct {
	Issuer          string
	Subject         string
	Dimensions      []string
	ContextKey      string
	ContextTags     []string
	MandatoryFilter *filter.Node
	Limit           int
}

// Evidence identifies one active, visible feedback event applied to a profile.
type Evidence struct {
	InteractionID string   `json:"interaction_id"`
	Collection    string   `json:"collection"`
	ExternalID    string   `json:"external_id"`
	Dimension     string   `json:"dimension"`
	Action        string   `json:"action"`
	Weight        float64  `json:"weight"`
	ContextKey    string   `json:"context_key,omitempty"`
	ContextTags   []string `json:"context_tags,omitempty"`
}

// RecordSummary holds bounded, visibility-checked text, attributes, and
// optional server-stored image URI for a referenced record so ranking can
// ground preference examples without leaking hidden items.
type RecordSummary struct {
	ExternalID string            `json:"external_id"`
	Title      string            `json:"title,omitempty"`
	Text       string            `json:"text,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
	ImageURI   string            `json:"-"`
}

// Coverage discloses how much of a caller's active feedback profile was applied.
type Coverage struct {
	AppliedCount       int    `json:"applied_count"`
	PositiveCount      int    `json:"positive_count"`
	NegativeCount      int    `json:"negative_count"`
	ExcludedVisibility int    `json:"excluded_visibility"`
	Truncated          bool   `json:"truncated"`
	Limit              int    `json:"limit"`
	MissingReason      string `json:"missing_reason,omitempty"`
}

// Profile holds aggregated visible feedback signals, bounded evidence, and a
// deterministic revision hash suitable for cache invalidation.
type Profile struct {
	PositiveIDs []string
	NegativeIDs []string
	Weights     map[string]float64
	Summaries   map[string]RecordSummary
	Evidence    []Evidence
	Revision    string
	Coverage    Coverage
}

// Load fetches and visibility-filters the caller's active feedback events in col.
// DB errors are always returned (never silently swallowed).
func Load(ctx context.Context, store *db.Store, col *db.Collection, req Request) (*Profile, error) {
	lim := req.Limit
	if lim <= 0 {
		lim = DefaultLimit
	}
	if lim > MaxLimit {
		lim = MaxLimit
	}
	dims := cleanStrings(req.Dimensions)
	if len(dims) == 0 {
		dims = []string{"taste"}
	}
	allowRelevance := false
	for _, d := range dims {
		if d == "relevance" {
			allowRelevance = true
		}
	}
	tags := cleanStrings(req.ContextTags)
	ctxKey := strings.TrimSpace(req.ContextKey)

	args := []any{req.Issuer, req.Subject, col.ID, dims}
	where := `
		f.issuer = $1 AND f.subject = $2 AND f.collection_id = $3
		AND f.retracted_at IS NULL
		AND (f.expires_at IS NULL OR f.expires_at > now())
		AND f.dimension = ANY($4)
		AND NOT EXISTS (
			SELECT 1 FROM feedback_events f2
			WHERE f2.issuer = f.issuer
			  AND f2.subject = f.subject
			  AND f2.supersedes_id = f.interaction_id
			  AND f2.retracted_at IS NULL
		)`
	if !allowRelevance {
		where += ` AND f.action <> 'context_open'`
	}
	if len(tags) > 0 {
		args = append(args, tags)
		where += fmt.Sprintf(` AND f.context_tags && $%d::text[]`, len(args))
	}
	if ctxKey != "" {
		args = append(args, ctxKey)
		where += fmt.Sprintf(` AND f.context_key = $%d`, len(args))
	}
	args = append(args, lim+1)

	rows, err := store.Pool.Query(ctx, fmt.Sprintf(`
		SELECT f.interaction_id, f.record_external_id, f.dimension, f.action, f.weight,
		       COALESCE(f.context_key, ''), COALESCE(f.context_tags, '{}'::text[])
		FROM feedback_events f
		WHERE %s
		ORDER BY f.created_at DESC, f.interaction_id ASC
		LIMIT $%d`, where, len(args)), args...)
	if err != nil {
		return nil, fmt.Errorf("load feedback profile: %w", err)
	}
	defer rows.Close()

	var raw []Evidence
	seenExt := make(map[string]struct{})
	var extIDs []string
	for rows.Next() {
		var ev Evidence
		var w float64
		if err := rows.Scan(&ev.InteractionID, &ev.ExternalID, &ev.Dimension, &ev.Action, &w, &ev.ContextKey, &ev.ContextTags); err != nil {
			return nil, fmt.Errorf("scan feedback profile: %w", err)
		}
		ev.Collection = col.Name
		ev.Weight = w
		raw = append(raw, ev)
		if _, ok := seenExt[ev.ExternalID]; !ok {
			seenExt[ev.ExternalID] = struct{}{}
			extIDs = append(extIDs, ev.ExternalID)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read feedback profile: %w", err)
	}

	cov := Coverage{Limit: lim}
	if len(raw) > lim {
		cov.Truncated = true
		raw = raw[:lim]
		seenExt = make(map[string]struct{}, len(raw))
		extIDs = extIDs[:0]
		for _, ev := range raw {
			if _, ok := seenExt[ev.ExternalID]; !ok {
				seenExt[ev.ExternalID] = struct{}{}
				extIDs = append(extIDs, ev.ExternalID)
			}
		}
	}

	// Enforce row-level visibility BEFORE aggregating weights, returning evidence,
	// or hashing profile_revision so unauthorized/deleted items never leak.
	summaries, err := LoadRecordsScoped(ctx, store, col, extIDs, req.MandatoryFilter)
	if err != nil {
		return nil, err
	}

	weights := make(map[string]float64, len(summaries))
	var visible []Evidence
	for _, ev := range raw {
		if _, ok := summaries[ev.ExternalID]; !ok {
			cov.ExcludedVisibility++
			continue
		}
		visible = append(visible, ev)
		weights[ev.ExternalID] += ev.Weight
	}

	var posIDs, negIDs []string
	ids := make([]string, 0, len(weights))
	for id := range weights {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		if weights[id] > 0 {
			posIDs = append(posIDs, id)
		} else if weights[id] < 0 {
			negIDs = append(negIDs, id)
		}
	}
	cov.AppliedCount = len(visible)
	cov.PositiveCount = len(posIDs)
	cov.NegativeCount = len(negIDs)

	return &Profile{
		PositiveIDs: posIDs,
		NegativeIDs: negIDs,
		Weights:     weights,
		Summaries:   summaries,
		Evidence:    visible,
		Revision:    revisionHash(visible),
		Coverage:    cov,
	}, nil
}

// LoadRecordsScoped returns bounded summaries for non-deleted records visible
// under mandatory in col. Missing or disallowed IDs are silently omitted.
func LoadRecordsScoped(ctx context.Context, store *db.Store, col *db.Collection, extIDs []string, mandatory *filter.Node) (map[string]RecordSummary, error) {
	out := make(map[string]RecordSummary, len(extIDs))
	if len(extIDs) == 0 {
		return out, nil
	}
	compiled, err := filter.CompilePredicateOnly(col, mandatory, "r", "r", 2)
	if err != nil {
		return nil, fmt.Errorf("compile visibility filter: %w", err)
	}
	args := append([]any{extIDs}, compiled.Args...)
	rows, err := store.Pool.Query(ctx, fmt.Sprintf(`
		SELECT r.external_id, COALESCE(r.title, ''), COALESCE(r.body, ''), r.fields,
		       COALESCE((SELECT p.media_uri FROM %s p
		                 WHERE p.set_id = r.current_set_id AND p.modality = 'image' AND p.media_uri IS NOT NULL AND p.media_uri <> ''
		                 ORDER BY p.chunk_index ASC LIMIT 1), '')
		FROM %s r
		WHERE r.collection_id = %d AND r.external_id = ANY($1) AND NOT r.deleted AND (%s)`,
		col.PassagesTable(), col.RecordsTable(), col.ID, compiled.SQL), args...)
	if err != nil {
		return nil, fmt.Errorf("load scoped profile records: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var ext, title, body, imgURI string
		var fieldsRaw []byte
		if err := rows.Scan(&ext, &title, &body, &fieldsRaw, &imgURI); err != nil {
			return nil, fmt.Errorf("scan scoped profile record: %w", err)
		}
		attrs := map[string]string{}
		if len(fieldsRaw) > 0 {
			var rawMap map[string]any
			if err := json.Unmarshal(fieldsRaw, &rawMap); err == nil {
				for k, v := range rawMap {
					switch x := v.(type) {
					case string:
						if strings.TrimSpace(x) != "" {
							attrs[k] = clip(x, 120)
						}
					case float64, bool:
						attrs[k] = fmt.Sprint(x)
					}
				}
			}
		}
		out[ext] = RecordSummary{
			ExternalID: ext,
			Title:      clip(title, 160),
			Text:       clip(body, 280),
			Attributes: attrs,
			ImageURI:   strings.TrimSpace(imgURI),
		}
	}
	return out, rows.Err()
}

func revisionHash(ev []Evidence) string {
	if len(ev) == 0 {
		return ""
	}
	sorted := make([]Evidence, len(ev))
	copy(sorted, ev)
	for i := range sorted {
		sorted[i].ContextTags = cleanStrings(sorted[i].ContextTags)
		sort.Strings(sorted[i].ContextTags)
	}
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].InteractionID < sorted[j].InteractionID
	})
	raw, _ := json.Marshal(sorted)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:8])
}

func cleanStrings(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		t := strings.TrimSpace(s)
		if t == "" {
			continue
		}
		if _, ok := seen[t]; ok {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	return out
}

func clip(s string, maxLen int) string {
	s = strings.TrimSpace(s)
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen]
}
