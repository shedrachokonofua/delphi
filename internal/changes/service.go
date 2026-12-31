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
	EventKinds      []string
	Limit           int
	MandatoryFilter *filter.Node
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

// ListChanges reads change events strictly after req.AfterSeq for col.
// Security invariant: when req.MandatoryFilter != nil, live record events (upsert, semantic_ready,
// derived_updated, rubric_invalidated) are checked against the caller's row-level scope filter;
// out-of-scope live records are omitted while still advancing NextCursor. For delete events (whose
// fields have already been cleared by tombstoneRecordTx), an opaque redacted=true marker is emitted
// without leaking the foreign external_id so scoped caches can invalidate safely without existence leaks.
func (s *Service) ListChanges(ctx context.Context, col *db.Collection, req Request) (*FeedResult, error) {
	if req.AfterSeq < 0 {
		return nil, fmt.Errorf("%w: after_seq must be >= 0", ErrBadRequest)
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

	// Fetch limit+1 rows so HasMore is exact without a separate COUNT(*).
	fetchLimit := limit + 1
	var q string
	args := []any{col.ID, req.AfterSeq, fetchLimit}
	if len(kinds) > 0 {
		q = `
			SELECT seq, external_id, event_kind, record_version, record_write_seq, derived_key, rubric_rev, occurred_at
			FROM public.change_events
			WHERE collection_id = $1 AND seq > $2 AND event_kind = ANY($4)
			ORDER BY seq ASC
			LIMIT $3`
		args = append(args, kinds)
	} else {
		q = `
			SELECT seq, external_id, event_kind, record_version, record_write_seq, derived_key, rubric_rev, occurred_at
			FROM public.change_events
			WHERE collection_id = $1 AND seq > $2
			ORDER BY seq ASC
			LIMIT $3`
	}

	rows, err := s.Store.Pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	raw := make([]db.ChangeEvent, 0, min(fetchLimit, 64))
	for rows.Next() {
		var ev db.ChangeEvent
		ev.CollectionID = col.ID
		if err := rows.Scan(&ev.Seq, &ev.ExternalID, &ev.EventKind, &ev.RecordVersion, &ev.RecordWriteSeq, &ev.DerivedKey, &ev.RubricRev, &ev.OccurredAt); err != nil {
			return nil, err
		}
		raw = append(raw, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	hasMore := len(raw) > limit
	if hasMore {
		raw = raw[:limit]
	}

	nextCursor := req.AfterSeq
	if len(raw) > 0 {
		nextCursor = raw[len(raw)-1].Seq
	}

	// Batch-authorize live external IDs under mandatory row-level scope filter (single query per page).
	var allowedExt map[string]bool
	if req.MandatoryFilter != nil && len(raw) > 0 {
		extSet := make(map[string]struct{}, len(raw))
		extIDs := make([]string, 0, len(raw))
		for _, ev := range raw {
			if ev.EventKind == db.ChangeEventDelete || ev.ExternalID == "" {
				continue
			}
			if _, ok := extSet[ev.ExternalID]; !ok {
				extSet[ev.ExternalID] = struct{}{}
				extIDs = append(extIDs, ev.ExternalID)
			}
		}
		allowedExt = make(map[string]bool, len(extIDs))
		if len(extIDs) > 0 {
			compiled, cerr := filter.CompilePredicateOnly(col, req.MandatoryFilter, "r", "r", 2)
			if cerr != nil {
				return nil, cerr
			}
			qArgs := append([]any{extIDs}, compiled.Args...)
			arows, aerr := s.Store.Pool.Query(ctx, fmt.Sprintf(`
				SELECT r.external_id
				FROM %s r
				WHERE r.external_id = ANY($1) AND NOT r.deleted AND %s`,
				col.RecordsTable(), compiled.SQL,
			), qArgs...)
			if aerr != nil {
				return nil, aerr
			}
			for arows.Next() {
				var eid string
				if err := arows.Scan(&eid); err != nil {
					arows.Close()
					return nil, err
				}
				allowedExt[eid] = true
			}
			arows.Close()
			if err := arows.Err(); err != nil {
				return nil, err
			}
		}
	}

	eventsOut := make([]EventDTO, 0, len(raw))
	for _, ev := range raw {
		if req.MandatoryFilter != nil {
			if ev.EventKind == db.ChangeEventDelete {
				eventsOut = append(eventsOut, EventDTO{
					Seq:        strconv.FormatInt(ev.Seq, 10),
					EventKind:  ev.EventKind,
					Redacted:   true,
					OccurredAt: ev.OccurredAt,
				})
				continue
			}
			if !allowedExt[ev.ExternalID] {
				// Skip unauthorized live record while still advancing NextCursor.
				continue
			}
		}
		eventsOut = append(eventsOut, EventDTO{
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
		AfterSeq:   strconv.FormatInt(req.AfterSeq, 10),
		NextCursor: strconv.FormatInt(nextCursor, 10),
		HasMore:    hasMore,
		Events:     eventsOut,
	}, nil
}
