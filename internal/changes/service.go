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

var (
	ErrBadRequest     = errors.New("bad change feed request")
	ErrResyncRequired = errors.New("change feed epoch mismatch; resync from cursor 0")
)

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

// EventDTO is an OpenAPI 3.0.3-safe change event with restore-safe composite cursor "<epoch>:<txid>:<seq>".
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
	AfterCursor     string // "", "0", or "<epoch>:<txid>:<seq>" (bare non-zero seq rejected to prevent skipping commits)
	EventKinds      []string
	Limit           int
	MandatoryFilter *filter.Node
}

// ParseCursor parses "", "0", "<txid>:<seq>", or "<epoch>:<txid>:<seq>".
// Bare non-zero numeric sequences are rejected because allocation order differs from commit order.
func ParseCursor(raw string) (epoch, txid string, seq int64, err error) {
	s := strings.TrimSpace(raw)
	if s == "" || s == "0" {
		return "", "0", 0, nil
	}
	parts := strings.Split(s, ":")
	switch len(parts) {
	case 2:
		txVal, err1 := strconv.ParseUint(parts[0], 10, 64)
		seqVal, err2 := strconv.ParseInt(parts[1], 10, 64)
		if err1 != nil || err2 != nil || seqVal < 0 {
			return "", "", 0, fmt.Errorf("%w: invalid cursor %q", ErrBadRequest, raw)
		}
		return "", strconv.FormatUint(txVal, 10), seqVal, nil
	case 3:
		ep := strings.TrimSpace(parts[0])
		if ep == "" {
			return "", "", 0, fmt.Errorf("%w: invalid cursor epoch in %q", ErrBadRequest, raw)
		}
		txVal, err1 := strconv.ParseUint(parts[1], 10, 64)
		seqVal, err2 := strconv.ParseInt(parts[2], 10, 64)
		if err1 != nil || err2 != nil || seqVal < 0 {
			return "", "", 0, fmt.Errorf("%w: invalid cursor %q", ErrBadRequest, raw)
		}
		return ep, strconv.FormatUint(txVal, 10), seqVal, nil
	default:
		return "", "", 0, fmt.Errorf("%w: cursor must be '0' or '<epoch>:<txid>:<seq>' (got %q)", ErrBadRequest, raw)
	}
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

// ListChanges reads committed change events strictly after the caller's composite cursor.
// Guarantees:
//   - Feed epoch fence rejects stale cursors after a logical restore (ErrResyncRequired -> 409).
//   - txid < pg_snapshot_xmin(pg_current_snapshot()) ordered by numeric (txid ASC, seq ASC) prevents skipping concurrent commits.
//   - Scoped live events require exact (external_id, version) + MandatoryFilter match.
//   - Scoped delete events are evaluated against pre_row via jsonb_populate_record: owners receive full tombstones; foreign tenants receive zero signal.
func (s *Service) ListChanges(ctx context.Context, col *db.Collection, req Request) (*FeedResult, error) {
	if req.AfterSeq > 0 && req.AfterCursor == "" {
		return nil, fmt.Errorf("%w: bare non-zero after_seq is unsupported; pass '0' or '<epoch>:<txid>:<seq>'", ErrBadRequest)
	}
	if req.AfterSeq < 0 {
		return nil, fmt.Errorf("%w: after_seq must be >= 0", ErrBadRequest)
	}
	cursorEpoch, afterTxid, afterSeq, err := ParseCursor(req.AfterCursor)
	if err != nil {
		return nil, err
	}

	var feedEpoch string
	if err := s.Store.Pool.QueryRow(ctx, `SELECT change_feed_epoch FROM public.collections WHERE id = $1`, col.ID).Scan(&feedEpoch); err != nil {
		return nil, err
	}
	if cursorEpoch != "" && cursorEpoch != feedEpoch {
		return nil, fmt.Errorf("%w: cursor epoch %q does not match collection epoch %q", ErrResyncRequired, cursorEpoch, feedEpoch)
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
	args := []any{col.ID, afterTxid, afterSeq, fetchLimit}
	var q string
	if len(kinds) > 0 {
		q = `
			SELECT txid::text AS txid_text, seq, external_id, event_kind, record_version, record_write_seq, derived_key, rubric_rev, pre_row, occurred_at
			FROM public.change_events
			WHERE collection_id = $1 AND (txid, seq) > ($2::xid8, $3::bigint)
			  AND txid < pg_snapshot_xmin(pg_current_snapshot()) AND event_kind = ANY($5)
			ORDER BY txid ASC, seq ASC
			LIMIT $4`
		args = append(args, kinds)
	} else {
		q = `
			SELECT txid::text AS txid_text, seq, external_id, event_kind, record_version, record_write_seq, derived_key, rubric_rev, pre_row, occurred_at
			FROM public.change_events
			WHERE collection_id = $1 AND (txid, seq) > ($2::xid8, $3::bigint)
			  AND txid < pg_snapshot_xmin(pg_current_snapshot())
			ORDER BY txid ASC, seq ASC
			LIMIT $4`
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
		if err := rows.Scan(&r.txid, &r.ev.Seq, &r.ev.ExternalID, &r.ev.EventKind, &r.ev.RecordVersion, &r.ev.RecordWriteSeq, &r.ev.DerivedKey, &r.ev.RubricRev, &r.ev.PreRow, &r.ev.OccurredAt); err != nil {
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

	afterDisplay := "0"
	if req.AfterCursor != "" {
		afterDisplay = req.AfterCursor
	}
	nextCursor := afterDisplay
	if len(raw) > 0 {
		last := raw[len(raw)-1]
		nextCursor = feedEpoch + ":" + last.txid + ":" + strconv.FormatInt(last.ev.Seq, 10)
	}

	type revKey struct {
		extID string
		ver   int64
	}
	var allowedRev map[revKey]bool
	var allowedDeleteSeq map[int64]bool
	if req.MandatoryFilter != nil && len(raw) > 0 {
		revSet := make(map[revKey]struct{}, len(raw))
		extIDs := make([]string, 0, len(raw))
		vers := make([]int64, 0, len(raw))
		var delSeqs []int64
		var delRows [][]byte
		for _, r := range raw {
			if r.ev.EventKind == db.ChangeEventDelete {
				if len(r.ev.PreRow) > 0 {
					delSeqs = append(delSeqs, r.ev.Seq)
					delRows = append(delRows, r.ev.PreRow)
				}
				continue
			}
			if r.ev.ExternalID == "" {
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
		allowedDeleteSeq = make(map[int64]bool, len(delSeqs))
		if len(delSeqs) > 0 {
			compiled, cerr := filter.CompilePredicateOnly(col, req.MandatoryFilter, "r", "r", 3)
			if cerr != nil {
				return nil, cerr
			}
			dArgs := append([]any{delSeqs, delRows}, compiled.Args...)
			drows, derr := s.Store.Pool.Query(ctx, fmt.Sprintf(`
				SELECT t.seq
				FROM unnest($1::bigint[], $2::jsonb[]) AS t(seq, pre_row)
				CROSS JOIN LATERAL jsonb_populate_record(NULL::public.%s, t.pre_row) AS r
				WHERE %s`,
				col.RecordsTable(), compiled.SQL,
			), dArgs...)
			if derr != nil {
				return nil, derr
			}
			for drows.Next() {
				var seq int64
				if err := drows.Scan(&seq); err != nil {
					drows.Close()
					return nil, err
				}
				allowedDeleteSeq[seq] = true
			}
			drows.Close()
			if err := drows.Err(); err != nil {
				return nil, err
			}
		}
	}

	eventsOut := make([]EventDTO, 0, len(raw))
	for _, r := range raw {
		ev := r.ev
		evCursor := feedEpoch + ":" + r.txid + ":" + strconv.FormatInt(ev.Seq, 10)
		if req.MandatoryFilter != nil {
			if ev.EventKind == db.ChangeEventDelete {
				if !allowedDeleteSeq[ev.Seq] {
					continue // foreign delete: emit zero timing/volume signal
				}
			} else if !allowedRev[revKey{extID: ev.ExternalID, ver: ev.RecordVersion}] {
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
