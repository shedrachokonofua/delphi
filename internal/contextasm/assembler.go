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

	// 1. Cycle-safe parent chain traversal (nearest parent first, reversed to root->parent)
	if req.IncludeParent && parentExt != nil && *parentExt != "" {
		visited := map[string]bool{req.RecordExternalID: true}
		cur := *parentExt
		for depth := 0; depth < maxDepth && cur != ""; depth++ {
			if visited[cur] {
				break // cycle detected!
			}
			visited[cur] = true
			var pTitle, pBody, nextParent *string
			parentArgs := append([]any{cur}, compiledScope.Args...)
			err := a.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
				SELECT r.title, r.body, r.parent_external_id
				FROM %s r WHERE r.external_id = $1 AND NOT r.deleted AND (%s)`, col.RecordsTable(), compiledScope.SQL), parentArgs...,
			).Scan(&pTitle, &pBody, &nextParent)
			if err != nil {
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
			if nextParent == nil {
				break
			}
			cur = *nextParent
		}
		// Reverse so root comes first
		for i, j := 0, len(ancestors)-1; i < j; i, j = i+1, j-1 {
			ancestors[i], ancestors[j] = ancestors[j], ancestors[i]
		}
	}

	// 2. Load center chunk + ±expand_neighbors from the authoritative active passage_set
	chunks := []ChunkItem{}
	if setID != nil && col.HasPassages() {
		centerIdx := 0
		if req.ChunkID != nil && *req.ChunkID != "" {
			_ = a.Store.Pool.QueryRow(ctx, fmt.Sprintf(`
				SELECT chunk_index FROM %s WHERE set_id = $1 AND chunk_id = $2`, col.PassagesTable()),
				*setID, *req.ChunkID,
			).Scan(&centerIdx)
		}
		lo := max(0, centerIdx-neighbors)
		hi := centerIdx + neighbors

		rows, err := a.Store.Pool.Query(ctx, fmt.Sprintf(`
			SELECT chunk_id, chunk_index, COALESCE(modality,'text'), chunk_text, media_uri, media_mime, locator, token_count, provenance
			FROM %s
			WHERE set_id = $1 AND chunk_index >= $2 AND chunk_index <= $3
			ORDER BY chunk_index ASC`, col.PassagesTable()),
			*setID, lo, hi)
		if err != nil {
			return nil, err
		}
		defer rows.Close()

		for rows.Next() {
			var cid, mod, txt string
			var cidx, tok int
			var mURI, mMime *string
			var locRaw, provRaw []byte
			if err := rows.Scan(&cid, &cidx, &mod, &txt, &mURI, &mMime, &locRaw, &tok, &provRaw); err != nil {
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
				IsCenter:   cidx == centerIdx,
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
