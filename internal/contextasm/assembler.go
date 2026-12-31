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

	compiledScope, err := filter.CompilePredicateOnly(col, req.MandatoryFilter, "r", "r", 2)
	if err != nil {
		return nil, err
	}

	var recID, recVer int64
	var setID *int64
	var contentHash string
	var title, parentExt *string
	targetArgs := append([]any{req.RecordExternalID}, compiledScope.Args...)
	err = a.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT r.id, r.current_set_id, r.version, r.content_hash, r.title, r.parent_external_id
		FROM %s r WHERE r.external_id = $1 AND NOT r.deleted AND (%s)`, col.RecordsTable(), compiledScope.SQL),
		targetArgs...,
	).Scan(&recID, &setID, &recVer, &contentHash, &title, &parentExt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	chunkID := normalizeChunkID(req.ChunkID)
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

	// 1. Version / content_hash fence: never serve mismatched text as if it matched.
	if !checkVersionFence(recVer, contentHash, req.ExpectedVersion, req.ExpectedContentHash) {
		baseRes.Status = StatusStaleVersion
		return baseRes, nil
	}

	// 2. Exact center chunk resolution BEFORE loading neighbors or ancestors.
	//    - omitted chunk_id => document-level context starting at chunk_index 0.
	//    - supplied chunk_id => exact match required; never fall back to chunk 0.
	chunks := []ChunkItem{}
	usedTokens := 0
	truncated := false
	if chunkID != "" {
		if setID == nil || !col.HasPassages() {
			miss := chunkID
			baseRes.Status = StatusMissingPassage
			baseRes.MissingChunkID = &miss
			return baseRes, nil
		}
		var centerIdx int
		err := a.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
			SELECT chunk_index FROM %s WHERE set_id = $1 AND chunk_id = $2 LIMIT 1`,
			col.PassagesTable()), *setID, chunkID,
		).Scan(&centerIdx)
		if errors.Is(err, pgx.ErrNoRows) {
			miss := chunkID
			baseRes.Status = StatusMissingPassage
			baseRes.MissingChunkID = &miss
			return baseRes, nil
		}
		if err != nil {
			return nil, err
		}
		rows, err := a.Store.Pool.Query(ctx, fmt.Sprintf(`
			SELECT p.chunk_id, p.chunk_index, COALESCE(p.modality,'text'), p.chunk_text, p.media_uri, p.media_mime, p.locator, p.token_count, p.provenance, (p.chunk_index = $2) AS is_center
			FROM %s p
			WHERE p.set_id = $1 AND p.chunk_index >= GREATEST(0, $2 - $3) AND p.chunk_index <= $2 + $3
			ORDER BY p.chunk_index ASC`, col.PassagesTable()),
			*setID, centerIdx, neighbors)
		if err != nil {
			return nil, err
		}
		chunks, usedTokens, truncated, err = scanContextChunks(rows, maxTokens, 0)
		rows.Close()
		if err != nil {
			return nil, err
		}
		// Guard against concurrent passage-set replacement between center lookup and window query.
		hasCenter := false
		for _, ch := range chunks {
			if ch.IsCenter {
				hasCenter = true
				break
			}
		}
		if !hasCenter {
			miss := chunkID
			baseRes.Status = StatusMissingPassage
			baseRes.MissingChunkID = &miss
			return baseRes, nil
		}
	}

	// 3. Cycle-safe parent chain traversal via single WITH RECURSIVE query (nearest parent first, reversed to root->parent)
	ancestors := []AncestorItem{}
	if req.IncludeParent && parentExt != nil && *parentExt != "" {
		ancScopeR, errR := filter.CompilePredicateOnly(col, req.MandatoryFilter, "r", "r", 4)
		ancScopeP, errP := filter.CompilePredicateOnly(col, req.MandatoryFilter, "p", "p", 4)
		if errR == nil && errP == nil {
			ancArgs := append([]any{req.RecordExternalID, *parentExt, maxDepth}, ancScopeR.Args...)
			ancRows, err := a.Store.Pool.Query(ctx, fmt.Sprintf(`
				WITH RECURSIVE anc AS (
					SELECT r.external_id, r.title, r.body, r.parent_external_id, 1 AS depth, ARRAY[$1::text, r.external_id] AS visited
					FROM %s r
					WHERE r.external_id = $2 AND NOT r.deleted AND (%s)
					UNION ALL
					SELECT p.external_id, p.title, p.body, p.parent_external_id, a.depth + 1, a.visited || p.external_id
					FROM anc a
					JOIN %s p ON p.external_id = a.parent_external_id AND NOT p.deleted AND (%s)
					WHERE a.parent_external_id IS NOT NULL AND a.depth < $3 AND NOT (p.external_id = ANY(a.visited))
				)
				SELECT external_id, title, body
				FROM anc
				ORDER BY depth ASC`, col.RecordsTable(), ancScopeR.SQL, col.RecordsTable(), ancScopeP.SQL), ancArgs...)
			if err == nil {
				for ancRows.Next() {
					var cur string
					var pTitle, pBody *string
					if serr := ancRows.Scan(&cur, &pTitle, &pBody); serr != nil {
						break
					}
					excerpt := ""
					if pBody != nil {
						excerpt = *pBody
						if len(excerpt) > 400 {
							excerpt = excerpt[:400] + "..."
						}
					}
					tok := max(1, len(excerpt)/4)
					if usedTokens+tok > maxTokens {
						truncated = true
						break
					}
					usedTokens += tok
					ancestors = append(ancestors, AncestorItem{
						ExternalID: cur,
						Title:      pTitle,
						Excerpt:    excerpt,
						TokenCount: tok,
					})
				}
				ancRows.Close()
			}
			// Reverse so root comes first
			for i, j := 0, len(ancestors)-1; i < j; i, j = i+1, j-1 {
				ancestors[i], ancestors[j] = ancestors[j], ancestors[i]
			}
		}
	}

	// 4. Document-level context (omitted chunk_id) intentionally starts at chunk_index 0.
	if chunkID == "" && setID != nil && col.HasPassages() {
		rows, err := a.Store.Pool.Query(ctx, fmt.Sprintf(`
			SELECT p.chunk_id, p.chunk_index, COALESCE(p.modality,'text'), p.chunk_text, p.media_uri, p.media_mime, p.locator, p.token_count, p.provenance, (p.chunk_index = 0) AS is_center
			FROM %s p
			WHERE p.set_id = $1 AND p.chunk_index >= 0 AND p.chunk_index <= $2
			ORDER BY p.chunk_index ASC`, col.PassagesTable()),
			*setID, neighbors)
		if err != nil {
			return nil, err
		}
		var chunkUsed int
		var chunkTrunc bool
		chunks, chunkUsed, chunkTrunc, err = scanContextChunks(rows, maxTokens, usedTokens)
		rows.Close()
		if err != nil {
			return nil, err
		}
		usedTokens = chunkUsed
		truncated = truncated || chunkTrunc
	}

	baseRes.Status = StatusResolved
	baseRes.Ancestors = ancestors
	baseRes.Chunks = chunks
	baseRes.TotalTokens = usedTokens
	baseRes.Truncated = truncated
	return baseRes, nil
}

func scanContextChunks(rows pgx.Rows, maxTokens, usedTokens int) ([]ChunkItem, int, bool, error) {
	var all []ChunkItem
	centerIdx := -1
	for rows.Next() {
		var cid, mod, txt string
		var cidx, tok int
		var mURI, mMime *string
		var locRaw, provRaw []byte
		var isCenter bool
		if err := rows.Scan(&cid, &cidx, &mod, &txt, &mURI, &mMime, &locRaw, &tok, &provRaw, &isCenter); err != nil {
			return nil, usedTokens, false, err
		}
		prov := map[string]string{}
		_ = json.Unmarshal(provRaw, &prov)
		var loc map[string]any
		if len(locRaw) > 2 {
			_ = json.Unmarshal(locRaw, &loc)
		}
		if isCenter {
			centerIdx = cidx
		}
		all = append(all, ChunkItem{
			ChunkID:    cid,
			ChunkIndex: cidx,
			Modality:   mod,
			Text:       txt,
			MediaURI:   mURI,
			MediaMime:  mMime,
			Locator:    loc,
			TokenCount: tok,
			Provenance: prov,
			IsCenter:   isCenter,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, usedTokens, false, err
	}
	if len(all) == 0 {
		return []ChunkItem{}, usedTokens, false, nil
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
	return chunks, usedTokens, truncated, nil
}
