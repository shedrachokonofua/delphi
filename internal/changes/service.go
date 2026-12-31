package changes

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

var ErrBadRequest = errors.New("bad change feed request")

const (
	DefaultLimit = 100
	MaxLimit     = 500
)

var validEventKinds = map[string]bool{
	db.ChangeEventUpsert:            true,
	db.ChangeEventDelete:            true,
	db.ChangeEventSemanticReady:     true,
	db.ChangeEventDerivedUpdated:    true,
	db.ChangeEventRubricInvalidated: true,
}

// EventDTO is an OpenAPI 3.0.3-safe change event (64-bit seq/version/write_seq encoded as decimal strings).
type EventDTO struct {
	Cursor         string    `json:"cursor"`
	Seq            string    `json:"seq"`
	EventKind      string    `json:"event_kind" enum:"upsert,delete,semantic_ready,derived_updated,rubric_invalidated"`
	ExternalID     string    `json:"external_id,omitempty"`
	RecordVersion  string    `json:"record_version,omitempty"`
	RecordWriteSeq string    `json:"record_write_seq,omitempty"`
	DerivedKey     string    `json:"derived_key,omitempty"`
	RubricRev      string    `json:"rubric_rev,omitempty"`
	Redacted       bool      `json:"redacted,omitempty"`
	OccurredAt     time.Time `json:"occurred_at"`
}

// FeedResult is the cursor-resumable page returned by ListChanges.
// NextCursor uses commit-safe "<txid>:<seq>" encoding so concurrent writers can never be skipped.
type FeedResult struct {
	Collection string     `json:"collection"`
	AfterSeq   string     `json:"after_seq"`
	NextCursor string     `json:"next_cursor"`
	HasMore    bool       `json:"has_more"`
	Events     []EventDTO `json:"events" nullable:"false"`
}

// Request configures one cursor-resumable change feed read.
type Request struct {
	AfterSeq        int64
	AfterCursor     string // optional "<txid>:<seq>" composite cursor (takes precedence over AfterSeq)
	EventKinds      []string
	Limit           int
	MandatoryFilter *filter.Node
}

// ParseCursor parses "", "0", "<seq>", or "<txid>:<seq>".
func ParseCursor(raw string) (txid string, seq int64, isLegacySeq bool, err error) {
	s := strings.TrimSpace(raw)
	if s == "" || s == "0" {
		return "0", 0, false, nil
	}
	if left, right, ok := strings.Cut(s, ":"); ok {
		txVal, err1 := strconv.ParseUint(left, 10, 64)
		seqVal, err2 := strconv.ParseInt(right, 10, 64)
		if err1 != nil || err2 != nil || seqVal < 0 {
			return "", 0, false, fmt.Errorf("%w: invalid cursor %q", ErrBadRequest, raw)
		}
		return strconv.FormatUint(txVal, 10), seqVal, false, nil
	}
	seqVal, serr := strconv.ParseInt(s, 10, 64)
	if serr != nil || seqVal < 0 {
		return "", 0, false, fmt.Errorf("%w: invalid cursor %q", ErrBadRequest, raw)
	}
	return "0", seqVal, true, nil
}

// Service serves permission-aware, cursor-resumable collection change feeds.
type Service struct {
	Store *db.Store
}

func NewService(store *db.Store) *Service {
	return &Service{Store: store}
}

// ValidateEventKinds validates and normalizes optional event kind filters.
func ValidateEventKinds(kinds []string) ([]string, error) {
	if len(kinds) == 0 {
		return nil, nil
	}
	seen := make(map[string]bool, len(kinds))
	out := make([]string, 0, len(kinds))
	for _, k := range kinds {
		k = strings.ToLower(strings.TrimSpace(k))
		if k == "" {
			continue
		}
		if !validEventKinds[k] {
			return nil, fmt.Errorf("%w: unknown event_kind %q", ErrBadRequest, k)
		}
		if !seen[k] {
			seen[k] = true
			out = append(out, k)
		}
	}
	return out, nil
}

// ListChanges reads committed change events strictly after the caller's cursor for col.
// Concurrency invariant: queries filter txid < pg_snapshot_xmin(pg_current_snapshot()) and order
// by (txid ASC, seq ASC). Because pg_snapshot_xmin strictly precedes every uncommitted writer's
// xid8, no concurrent commit can ever land behind the returned NextCursor.
func (s *Service) ListChanges(ctx context.Context, col *db.Collection, req Request) (*FeedResult, error) {
	if req.AfterSeq < 0 {
		return nil, fmt.Errorf("%w: after_seq must be >= 0", ErrBadRequest)
	}
	afterTxid := "0"
	afterSeq := req.AfterSeq
	legacySeq := false
	if req.AfterCursor != "" {
		var perr error
		afterTxid, afterSeq, legacySeq, perr = ParseCursor(req.AfterCursor)
		if perr != nil {
			return nil, perr
		}
	} else if afterSeq > 0 {
		legacySeq = true
	}

	kinds, err := ValidateEventKinds(req.EventKinds)
	if err != nil {
		return nil, err
	}
	limit := req.Limit
	if limit <= 0 {
		limit = DefaultLimit
	}
	if limit > MaxLimit {
		limit = MaxLimit
	}

	fetchLimit := limit + 1
	var q string
	var args []any
	if legacySeq {
		args = []any{col.ID, afterSeq, fetchLimit}
		if len(kinds) > 0 {
			q = `
				SELECT txid::text AS txid_text, seq, external_id, event_kind, record_version, record_write_seq, derived_key, rubric_rev, occurred_at
				FROM public.change_events
				WHERE collection_id = $1 AND seq > $2 AND txid < pg_snapshot_xmin(pg_current_snapshot()) AND event_kind = ANY($4)
				ORDER BY txid ASC, seq ASC
				LIMIT $3`
			args = append(args, kinds)
		} else {
			q = `
				SELECT txid::text AS txid_text, seq, external_id, event_kind, record_version, record_write_seq, derived_key, rubric_rev, occurred_at
				FROM public.change_events
				WHERE collection_id = $1 AND seq > $2 AND txid < pg_snapshot_xmin(pg_current_snapshot())
				ORDER BY txid ASC, seq ASC
				LIMIT $3`
		}
	} else {
		args = []any{col.ID, afterTxid, afterSeq, fetchLimit}
		if len(kinds) > 0 {
			q = `
				SELECT txid::text AS txid_text, seq, external_id, event_kind, record_version, record_write_seq, derived_key, rubric_rev, occurred_at
				FROM public.change_events
				WHERE collection_id = $1 AND (txid, seq) > ($2::xid8, $3::bigint)
				  AND txid < pg_snapshot_xmin(pg_current_snapshot()) AND event_kind = ANY($5)
				ORDER BY txid ASC, seq ASC
				LIMIT $4`
			args = append(args, kinds)
		} else {
			q = `
				SELECT txid::text AS txid_text, seq, external_id, event_kind, record_version, record_write_seq, derived_key, rubric_rev, occurred_at
				FROM public.change_events
				WHERE collection_id = $1 AND (txid, seq) > ($2::xid8, $3::bigint)
				  AND txid < pg_snapshot_xmin(pg_current_snapshot())
				ORDER BY txid ASC, seq ASC
				LIMIT $4`
		}
	}

	rows, err := s.Store.Pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	type evRow struct {
		txid string
		ev   db.ChangeEvent
	}
	raw := make([]evRow, 0, min(fetchLimit, 64))
	for rows.Next() {
		var r evRow
		r.ev.CollectionID = col.ID
		if err := rows.Scan(&r.txid, &r.ev.Seq, &r.ev.ExternalID, &r.ev.EventKind, &r.ev.RecordVersion, &r.ev.RecordWriteSeq, &r.ev.DerivedKey, &r.ev.RubricRev, &r.ev.OccurredAt); err != nil {
			return nil, err
		}
		raw = append(raw, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	hasMore := len(raw) > limit
	if hasMore {
		raw = raw[:limit]
	}

	afterDisplay := strconv.FormatInt(afterSeq, 10)
	if req.AfterCursor != "" {
		afterDisplay = req.AfterCursor
	}
	nextCursor := afterDisplay
	if len(raw) > 0 {
		last := raw[len(raw)-1]
		nextCursor = last.txid + ":" + strconv.FormatInt(last.ev.Seq, 10)
	}

	type revKey struct {
		extID string
		ver   int64
	}
	var allowedRev map[revKey]bool
	if req.MandatoryFilter != nil && len(raw) > 0 {
		revSet := make(map[revKey]struct{}, len(raw))
		extIDs := make([]string, 0, len(raw))
		vers := make([]int64, 0, len(raw))
		for _, r := range raw {
			if r.ev.EventKind == db.ChangeEventDelete || r.ev.ExternalID == "" {
				continue
			}
			rk := revKey{extID: r.ev.ExternalID, ver: r.ev.RecordVersion}
			if _, ok := revSet[rk]; !ok {
				revSet[rk] = struct{}{}
				extIDs = append(extIDs, rk.extID)
				vers = append(vers, rk.ver)
			}
		}
		allowedRev = make(map[revKey]bool, len(extIDs))
		if len(extIDs) > 0 {
			compiled, cerr := filter.CompilePredicateOnly(col, req.MandatoryFilter, "r", "r", 3)
			if cerr != nil {
				return nil, cerr
			}
			qArgs := append([]any{extIDs, vers}, compiled.Args...)
			arows, aerr := s.Store.Pool.Query(ctx, fmt.Sprintf(`
				SELECT r.external_id, r.version
				FROM %s r
				WHERE (r.external_id, r.version) IN (SELECT * FROM unnest($1::text[], $2::bigint[]))
				  AND NOT r.deleted AND %s`,
				col.RecordsTable(), compiled.SQL,
			), qArgs...)
			if aerr != nil {
				return nil, aerr
			}
			for arows.Next() {
				var eid string
				var ver int64
				if err := arows.Scan(&eid, &ver); err != nil {
					arows.Close()
					return nil, err
				}
				allowedRev[revKey{extID: eid, ver: ver}] = true
			}
			arows.Close()
			if err := arows.Err(); err != nil {
				return nil, err
			}
		}
	}

	eventsOut := make([]EventDTO, 0, len(raw))
	for _, r := range raw {
		ev := r.ev
		evCursor := r.txid + ":" + strconv.FormatInt(ev.Seq, 10)
		if req.MandatoryFilter != nil {
			if ev.EventKind == db.ChangeEventDelete {
				eventsOut = append(eventsOut, EventDTO{
					Cursor:     evCursor,
					Seq:        strconv.FormatInt(ev.Seq, 10),
					EventKind:  ev.EventKind,
					Redacted:   true,
					OccurredAt: ev.OccurredAt,
				})
				continue
			}
			// Require BOTH current scope match AND exact record_version match so a tenant taking over
			// an external_id never observes a previous tenant's historical upserts or derived updates.
			if !allowedRev[revKey{extID: ev.ExternalID, ver: ev.RecordVersion}] {
				continue
			}
		}
		eventsOut = append(eventsOut, EventDTO{
			Cursor:         evCursor,
			Seq:            strconv.FormatInt(ev.Seq, 10),
			EventKind:      ev.EventKind,
			ExternalID:     ev.ExternalID,
			RecordVersion:  strconv.FormatInt(ev.RecordVersion, 10),
			RecordWriteSeq: strconv.FormatInt(ev.RecordWriteSeq, 10),
			DerivedKey:     ev.DerivedKey,
			RubricRev:      ev.RubricRev,
			OccurredAt:     ev.OccurredAt,
		})
	}

	return &FeedResult{
		Collection: col.Name,
		AfterSeq:   afterDisplay,
		NextCursor: nextCursor,
		HasMore:    hasMore,
		Events:     eventsOut,
	}, nil
}
