package contextasm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

var ErrNotFound = errors.New("record not found")

// Request controls tree-aware context assembly around a record or chunk.
type Request struct {
	RecordExternalID string
	ChunkID          *string
	ExpandNeighbors  int          // adjacent chunks ±k (0..5)
	IncludeParent    bool         // walk parent_external_id ancestors (cycle-safe, max depth 4)
	MaxParentDepth   int          // default 2, max 4
	MaxTokens        int          // token budget fitted using persisted passages.token_count (default 2000)
	MandatoryFilter  *filter.Node // Authz row-level scope filter enforced on target & expanded parents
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
	Collection       string         `json:"collection"`
	RecordExternalID string         `json:"record_external_id"`
	Title            *string        `json:"title,omitempty"`
	Ancestors        []AncestorItem `json:"ancestors" nullable:"false"`
	Chunks           []ChunkItem    `json:"chunks" nullable:"false"`
	TotalTokens      int            `json:"total_tokens"`
	Truncated        bool           `json:"truncated"`
}

type Assembler struct {
	Store *db.Store
}

func New(store *db.Store) *Assembler {
	return &Assembler{Store: store}
}

// Assemble expands neighboring chunks and walks parent_external_id with cycle detection,
// packing everything cleanly into MaxTokens.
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

	var recID int64
	var setID *int64
	var title, parentExt *string
	targetArgs := append([]any{req.RecordExternalID}, compiledScope.Args...)
	err = a.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT r.id, r.current_set_id, r.title, r.parent_external_id
		FROM %s r WHERE r.external_id = $1 AND NOT r.deleted AND (%s)`, col.RecordsTable(), compiledScope.SQL),
		targetArgs...,
	).Scan(&recID, &setID, &title, &parentExt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}

	usedTokens := 0
	truncated := false
	ancestors := []AncestorItem{}

	// 1. Cycle-safe parent chain traversal via single WITH RECURSIVE query (nearest parent first, reversed to root->parent)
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

	// 2. Load center chunk + ±expand_neighbors from the authoritative active passage_set in one CTE query
	chunks := []ChunkItem{}
	if setID != nil && col.HasPassages() {
		chunkID := ""
		if req.ChunkID != nil {
			chunkID = *req.ChunkID
		}
		rows, err := a.Store.Pool.Query(ctx, fmt.Sprintf(`
			WITH center AS (
				SELECT CASE
					WHEN $2 = '' THEN 0
					ELSE COALESCE((SELECT chunk_index FROM %s WHERE set_id = $1 AND chunk_id = $2 LIMIT 1), 0)
				END AS idx
			)
			SELECT p.chunk_id, p.chunk_index, COALESCE(p.modality,'text'), p.chunk_text, p.media_uri, p.media_mime, p.locator, p.token_count, p.provenance, (p.chunk_index = c.idx) AS is_center
			FROM %s p, center c
			WHERE p.set_id = $1 AND p.chunk_index >= GREATEST(0, c.idx - $3) AND p.chunk_index <= c.idx + $3
			ORDER BY p.chunk_index ASC`, col.PassagesTable(), col.PassagesTable()),
			*setID, chunkID, neighbors)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		for rows.Next() {
			var cid, mod, txt string
			var cidx, tok int
			var mURI, mMime *string
			var locRaw, provRaw []byte
			var isCenter bool
			if err := rows.Scan(&cid, &cidx, &mod, &txt, &mURI, &mMime, &locRaw, &tok, &provRaw, &isCenter); err != nil {
				return nil, err
			}
			if len(chunks) > 0 && usedTokens+tok > maxTokens {
				truncated = true
				break
			}
			usedTokens += tok
			prov := map[string]string{}
			_ = json.Unmarshal(provRaw, &prov)
			var loc map[string]any
			if len(locRaw) > 2 {
				_ = json.Unmarshal(locRaw, &loc)
			}
			chunks = append(chunks, ChunkItem{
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
	}

	return &ContextResult{
		Collection:       col.Name,
		RecordExternalID: req.RecordExternalID,
		Title:            title,
		Ancestors:        ancestors,
		Chunks:           chunks,
		TotalTokens:      usedTokens,
		Truncated:        truncated,
	}, nil
}
