package contextasm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

var ErrNotFound = errors.New("record not found")

// Explicit resolution statuses for strict, version-aware citation checks.
const (
	StatusResolved       = "resolved"
	StatusMissingPassage = "missing_passage"
	StatusStaleVersion   = "stale_version"
	StatusNotFound       = "not_found"
	StatusBudgetExceeded = "budget_exceeded"
)

// Request controls tree-aware, strict version-aware context assembly around a record or chunk.
type Request struct {
	RecordExternalID    string
	ChunkID             *string      // nil or "" => document-level context starting at chunk 0; non-empty => exact resolution required
	ExpectedVersion     *int64       // optional record version fence; mismatch returns status="stale_version"
	ExpectedContentHash *string      // optional record content_hash fence; mismatch returns status="stale_version"
	ExpandNeighbors     int          // adjacent chunks ±k (0..5)
	IncludeParent       bool         // walk parent_external_id ancestors (cycle-safe, max depth 4)
	MaxParentDepth      int          // default 2, max 4
	MaxTokens           int          // token budget fitted using persisted passages.token_count (default 2000)
	MandatoryFilter     *filter.Node // Authz row-level scope filter enforced on target & expanded parents
}

type AncestorItem struct {
	ExternalID string  `json:"external_id"`
	Title      *string `json:"title,omitempty"`
	Excerpt    string  `json:"excerpt"`
	TokenCount int     `json:"token_count"`
}

type ChunkItem struct {
	ChunkID    string            `json:"chunk_id"`
	ChunkIndex int               `json:"chunk_index"`
	Modality   string            `json:"modality,omitempty"`
	Text       string            `json:"text"`
	MediaURI   *string           `json:"media_uri,omitempty"`
	MediaMime  *string           `json:"media_mime,omitempty"`
	Locator    map[string]any    `json:"locator,omitempty"`
	TokenCount int               `json:"token_count"`
	Provenance map[string]string `json:"provenance,omitempty"`
	IsCenter   bool              `json:"is_center"`
}

type ContextResult struct {
	Collection          string         `json:"collection"`
	RecordExternalID    string         `json:"record_external_id"`
	Status              string         `json:"status"`
	Version             int64          `json:"version"`
	ContentHash         string         `json:"content_hash"`
	ExpectedVersion     *int64         `json:"expected_version,omitempty"`
	ExpectedContentHash *string        `json:"expected_content_hash,omitempty"`
	RequestedChunkID    *string        `json:"requested_chunk_id,omitempty"`
	MissingChunkID      *string        `json:"missing_chunk_id,omitempty"`
	Title               *string        `json:"title,omitempty"`
	Ancestors           []AncestorItem `json:"ancestors" nullable:"false"`
	Chunks              []ChunkItem    `json:"chunks" nullable:"false"`
	TotalTokens         int            `json:"total_tokens"`
	Truncated           bool           `json:"truncated"`
}

type Assembler struct {
	Store *db.Store
}

func New(store *db.Store) *Assembler {
	return &Assembler{Store: store}
}

func normalizeChunkID(cid *string) string {
	if cid == nil {
		return ""
	}
	return strings.TrimSpace(*cid)
}

func checkVersionFence(actualVer int64, actualHash string, expVer *int64, expHash *string) bool {
	if expVer != nil && actualVer != *expVer {
		return false
	}
	if expHash != nil && strings.TrimSpace(*expHash) != "" && actualHash != strings.TrimSpace(*expHash) {
		return false
	}
	return true
}

// Assemble expands neighboring chunks and walks parent_external_id with cycle detection,
// strictly enforcing exact chunk_id resolution and optional expected_version / expected_content_hash fences.
// Omitted chunk_id requests document-level context starting at chunk 0; supplied-but-missing chunk_id
// returns status="missing_passage" with empty Chunks and Ancestors (never silently falling back to chunk 0).
func (a *Assembler) Assemble(ctx context.Context, col *db.Collection, req Request) (*ContextResult, error) {
	neighbors := req.ExpandNeighbors
	if neighbors < 0 {
		neighbors = 0
	}
	if neighbors > 5 {
		neighbors = 5
	}
	maxDepth := req.MaxParentDepth
	if maxDepth <= 0 {
		maxDepth = 2
	}
	if maxDepth > 4 {
		maxDepth = 4
	}
	maxTokens := req.MaxTokens
	if maxTokens <= 0 {
		maxTokens = 2000
	}

	compiledScope, err := filter.CompilePredicateOnly(col, req.MandatoryFilter, "r", "r", 5)
	if err != nil {
		return nil, err
	}
	chunkID := normalizeChunkID(req.ChunkID)
	var expHashPtr *string
	if req.ExpectedContentHash != nil {
		if trimmed := strings.TrimSpace(*req.ExpectedContentHash); trimmed != "" {
			expHashPtr = &trimmed
		}
	}

	// Single-statement MVCC snapshot: zero BEGIN/ROLLBACK overhead and strict snapshot consistency
	// across record, version fence, exact center chunk, neighbor window, and recursive ancestors.
	var q string
	if col.HasPassages() {
		ancCTE := `, anc_out AS (SELECT '[]'::jsonb AS items)`
		if req.IncludeParent {
			ancScopeP, errP := filter.CompilePredicateOnly(col, req.MandatoryFilter, "p", "p", 5)
			if errP != nil {
				return nil, errP
			}
			ancCTE = fmt.Sprintf(`,
			anc AS (
				SELECT r.external_id, r.title, left(r.body, 401) AS body, r.parent_external_id, 1 AS depth, ARRAY[rec.external_id, r.external_id] AS visited
				FROM rec
				JOIN %s r ON rec.version_ok AND rec.parent_external_id IS NOT NULL AND rec.parent_external_id <> ''
				 AND ($2::text = '' OR EXISTS (SELECT 1 FROM center c WHERE c.center_idx IS NOT NULL))
				 AND r.collection_id = %d AND r.external_id = rec.parent_external_id AND r.external_id <> rec.external_id AND NOT r.deleted AND (%s)
				UNION ALL
				SELECT p.external_id, p.title, left(p.body, 401) AS body, p.parent_external_id, a.depth + 1, a.visited || p.external_id
				FROM anc a
				JOIN %s p ON p.collection_id = %d AND p.external_id = a.parent_external_id AND NOT p.deleted AND (%s)
				WHERE a.parent_external_id IS NOT NULL AND a.depth < %d AND NOT (p.external_id = ANY(a.visited))
			),
			anc_out AS (
				SELECT COALESCE(jsonb_agg(
					jsonb_build_object(
						'external_id', external_id,
						'title', title,
						'body', body
					) ORDER BY depth ASC
				), '[]'::jsonb) AS items
				FROM anc
			)`, col.RecordsTable(), col.ID, compiledScope.SQL, col.RecordsTable(), col.ID, ancScopeP.SQL, maxDepth)
		}
		q = fmt.Sprintf(`
			WITH RECURSIVE
			rec AS (
				SELECT
					r.external_id, r.current_set_id, r.version, r.content_hash, r.title, r.parent_external_id,
					(($3::bigint IS NULL OR r.version = $3::bigint) AND ($4::text IS NULL OR r.content_hash = $4::text)) AS version_ok
				FROM %s r
				WHERE r.collection_id = %d AND r.external_id = $1 AND NOT r.deleted AND (%s)
				LIMIT 1
			),
			center AS (
				SELECT
					rec.current_set_id AS set_id,
					CASE
						WHEN NOT rec.version_ok THEN NULL
						WHEN $2::text = '' AND rec.current_set_id IS NOT NULL THEN 0
						WHEN $2::text <> '' AND rec.current_set_id IS NOT NULL THEN (
							SELECT p.chunk_index FROM %s p
							WHERE p.set_id = rec.current_set_id AND p.chunk_id = $2::text
							LIMIT 1
						)
						ELSE NULL
					END AS center_idx
				FROM rec
			),
			win_out AS (
				SELECT COALESCE(jsonb_agg(
					jsonb_build_object(
						'chunk_id', p.chunk_id,
						'chunk_index', p.chunk_index,
						'modality', COALESCE(p.modality, 'text'),
						'text', p.chunk_text,
						'media_uri', p.media_uri,
						'media_mime', p.media_mime,
						'locator', p.locator,
						'token_count', p.token_count,
						'provenance', p.provenance,
						'is_center', (p.chunk_index = c.center_idx)
					) ORDER BY p.chunk_index ASC
				), '[]'::jsonb) AS items
				FROM center c
				JOIN %s p
				  ON c.center_idx IS NOT NULL
				 AND p.set_id = c.set_id
				 AND p.chunk_index >= GREATEST(0, c.center_idx - %d)
				 AND p.chunk_index <= c.center_idx + %d
			)%s
			SELECT
				rec.version, rec.content_hash, rec.title, rec.version_ok,
				(c.center_idx IS NOT NULL) AS has_center,
				w.items, a.items
			FROM rec
			CROSS JOIN center c
			CROSS JOIN win_out w
			CROSS JOIN anc_out a`,
			col.RecordsTable(), col.ID, compiledScope.SQL, col.PassagesTable(), col.PassagesTable(), neighbors, neighbors, ancCTE,
		)
	} else {
		ancCTE := `, anc_out AS (SELECT '[]'::jsonb AS items)`
		if req.IncludeParent {
			ancScopeP, errP := filter.CompilePredicateOnly(col, req.MandatoryFilter, "p", "p", 5)
			if errP != nil {
				return nil, errP
			}
			ancCTE = fmt.Sprintf(`,
			anc AS (
				SELECT r.external_id, r.title, left(r.body, 401) AS body, r.parent_external_id, 1 AS depth, ARRAY[rec.external_id, r.external_id] AS visited
				FROM rec
				JOIN %s r ON rec.version_ok AND $2::text = '' AND rec.parent_external_id IS NOT NULL AND rec.parent_external_id <> ''
				 AND r.collection_id = %d AND r.external_id = rec.parent_external_id AND r.external_id <> rec.external_id AND NOT r.deleted AND (%s)
				UNION ALL
				SELECT p.external_id, p.title, left(p.body, 401) AS body, p.parent_external_id, a.depth + 1, a.visited || p.external_id
				FROM anc a
				JOIN %s p ON p.collection_id = %d AND p.external_id = a.parent_external_id AND NOT p.deleted AND (%s)
				WHERE a.parent_external_id IS NOT NULL AND a.depth < %d AND NOT (p.external_id = ANY(a.visited))
			),
			anc_out AS (
				SELECT COALESCE(jsonb_agg(
					jsonb_build_object(
						'external_id', external_id,
						'title', title,
						'body', body
					) ORDER BY depth ASC
				), '[]'::jsonb) AS items
				FROM anc
			)`, col.RecordsTable(), col.ID, compiledScope.SQL, col.RecordsTable(), col.ID, ancScopeP.SQL, maxDepth)
		}
		// Always reference $2::text so metadata collections without include_parent prepare cleanly (avoiding SQLSTATE 42P18).
		q = fmt.Sprintf(`
			WITH RECURSIVE
			rec AS (
				SELECT
					r.external_id, r.version, r.content_hash, r.title, r.parent_external_id,
					(($3::bigint IS NULL OR r.version = $3::bigint) AND ($4::text IS NULL OR r.content_hash = $4::text)) AS version_ok,
					($2::text <> '') AS chunk_requested
				FROM %s r
				WHERE r.collection_id = %d AND r.external_id = $1 AND NOT r.deleted AND (%s)
				LIMIT 1
			)%s
			SELECT rec.version, rec.content_hash, rec.title, rec.version_ok, false AS has_center, '[]'::jsonb, a.items
			FROM rec
			CROSS JOIN anc_out a`,
			col.RecordsTable(), col.ID, compiledScope.SQL, ancCTE,
		)
	}

	args := append([]any{req.RecordExternalID, chunkID, req.ExpectedVersion, expHashPtr}, compiledScope.Args...)
	var recVer int64
	var contentHash string
	var title *string
	var versionOK, hasCenter bool
	var chunksRaw, ancRaw []byte
	err = a.Store.Pool.QueryRow(ctx, q, args...).Scan(&recVer, &contentHash, &title, &versionOK, &hasCenter, &chunksRaw, &ancRaw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	var reqChunkPtr *string
	if chunkID != "" {
		c := chunkID
		reqChunkPtr = &c
	}

	baseRes := &ContextResult{
		Collection:          col.Name,
		RecordExternalID:    req.RecordExternalID,
		Version:             recVer,
		ContentHash:         contentHash,
		ExpectedVersion:     req.ExpectedVersion,
		ExpectedContentHash: req.ExpectedContentHash,
		RequestedChunkID:    reqChunkPtr,
		Title:               title,
		Ancestors:           []AncestorItem{},
		Chunks:              []ChunkItem{},
	}

	// 1. Version / content_hash fence.
	if !versionOK {
		baseRes.Status = StatusStaleVersion
		return baseRes, nil
	}

	// 2. Exact center chunk resolution (never silently fall back to chunk 0).
	if chunkID != "" && !hasCenter {
		miss := chunkID
		baseRes.Status = StatusMissingPassage
		baseRes.MissingChunkID = &miss
		return baseRes, nil
	}

	var allChunks []ChunkItem
	if len(chunksRaw) > 2 {
		if err := json.Unmarshal(chunksRaw, &allChunks); err != nil {
			return nil, fmt.Errorf("decode context chunks: %w", err)
		}
	}
	chunks, usedTokens, truncated := selectContextChunks(allChunks, maxTokens, 0)

	// 3. Ancestors packed strictly after reserving the cited passage window.
	type rawAnc struct {
		ExternalID string  `json:"external_id"`
		Title      *string `json:"title"`
		Body       *string `json:"body"`
	}
	ancestors := []AncestorItem{}
	if req.IncludeParent && len(ancRaw) > 2 {
		var raws []rawAnc
		if err := json.Unmarshal(ancRaw, &raws); err != nil {
			return nil, fmt.Errorf("decode context ancestors: %w", err)
		}
		for _, ra := range raws {
			excerpt := truncateExcerpt(ra.Body)
			tok := max(1, len(excerpt)/4)
			if usedTokens+tok > maxTokens {
				truncated = true
				break
			}
			usedTokens += tok
			ancestors = append(ancestors, AncestorItem{
				ExternalID: ra.ExternalID,
				Title:      ra.Title,
				Excerpt:    excerpt,
				TokenCount: tok,
			})
		}
		for i, j := 0, len(ancestors)-1; i < j; i, j = i+1, j-1 {
			ancestors[i], ancestors[j] = ancestors[j], ancestors[i]
		}
	}

	baseRes.Status = StatusResolved
	baseRes.Ancestors = ancestors
	baseRes.Chunks = chunks
	baseRes.TotalTokens = usedTokens
	baseRes.Truncated = truncated
	return baseRes, nil
}

func truncateExcerpt(body *string) string {
	if body == nil || *body == "" {
		return ""
	}
	runes := []rune(*body)
	if len(runes) > 400 {
		return string(runes[:400]) + "..."
	}
	return *body
}

func selectContextChunks(all []ChunkItem, maxTokens, usedTokens int) ([]ChunkItem, int, bool) {
	if len(all) == 0 {
		return []ChunkItem{}, usedTokens, false
	}
	centerIdx := -1
	for i := range all {
		if all[i].TokenCount <= 0 {
			all[i].TokenCount = max(1, len(all[i].Text)/4)
		}
		if all[i].IsCenter {
			centerIdx = all[i].ChunkIndex
		}
	}

	// Reserve the requested center chunk first, then fit nearest neighbors, then restore document order.
	sort.SliceStable(all, func(i, j int) bool {
		if all[i].IsCenter != all[j].IsCenter {
			return all[i].IsCenter
		}
		if centerIdx >= 0 {
			di := all[i].ChunkIndex - centerIdx
			if di < 0 {
				di = -di
			}
			dj := all[j].ChunkIndex - centerIdx
			if dj < 0 {
				dj = -dj
			}
			if di != dj {
				return di < dj
			}
		}
		return all[i].ChunkIndex < all[j].ChunkIndex
	})

	chunks := make([]ChunkItem, 0, len(all))
	truncated := false
	for _, item := range all {
		if len(chunks) > 0 && usedTokens+item.TokenCount > maxTokens {
			truncated = true
			continue
		}
		usedTokens += item.TokenCount
		chunks = append(chunks, item)
	}
	sort.SliceStable(chunks, func(i, j int) bool {
		return chunks[i].ChunkIndex < chunks[j].ChunkIndex
	})
	return chunks, usedTokens, truncated
}
