package contextasm

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

var ErrBadRequest = errors.New("bad context pack request")

const (
	MaxPackItems    = 50
	DefaultMaxToken = 3000
	HardMaxTokens   = 32000
)

// PackItemInput identifies one ranked search hit (record + optional center chunk) to pack.
type PackItemInput struct {
	RecordExternalID string
	ChunkID          *string
	ExpandNeighbors  *int  // overrides PackRequest.ExpandNeighbors when set (0..5)
	IncludeParent    *bool // overrides PackRequest.IncludeParent when set
	MaxParentDepth   *int  // overrides PackRequest.MaxParentDepth when set (1..4)
}

// PackRequest configures a single-roundtrip, deduplicated, token-budgeted batch context pack.
type PackRequest struct {
	Items           []PackItemInput
	ExpandNeighbors int          // default 1 (0..5)
	IncludeParent   bool         // default false
	MaxParentDepth  int          // default 2 (1..4)
	MaxTokens       int          // default 3000 (128..32000)
	Dedupe          *bool        // default true: deduplicate overlapping chunks and shared ancestors
	MandatoryFilter *filter.Node // Authz row-level scope filter enforced on all targets & ancestors
}

// PackedItem holds the deduplicated context slice assembled for one requested record/chunk.
type PackedItem struct {
	RecordExternalID string         `json:"record_external_id"`
	Title            *string        `json:"title,omitempty"`
	Ancestors        []AncestorItem `json:"ancestors" nullable:"false"`
	Chunks           []ChunkItem    `json:"chunks" nullable:"false"`
	UsedTokens       int            `json:"used_tokens"`
	Truncated        bool           `json:"truncated"`
}

// PackResult is returned by Assembler.Pack.
type PackResult struct {
	Collection       string       `json:"collection"`
	Items            []PackedItem `json:"items" nullable:"false"`
	TotalTokens      int          `json:"total_tokens"`
	DedupedChunks    int          `json:"deduped_chunks"`
	DedupedAncestors int          `json:"deduped_ancestors"`
	SkippedRecords   int          `json:"skipped_records"`
	Truncated        bool         `json:"truncated"`
	TimingMs         int          `json:"timing_ms"`
}

type packRecordRow struct {
	recID     int64
	extID     string
	setID     *int64
	title     *string
	parentExt *string
}

type resolvedPackItem struct {
	input          PackItemInput
	neighbors      int
	includeParent  bool
	maxParentDepth int
	chunkID        string
	rec            *packRecordRow
}

type ancestorRow struct {
	extID     string
	title     *string
	excerpt   string
	parentExt *string
	tok       int
}

type chunkKey struct {
	setID   int64
	chunkID string
}

// Pack assembles context for multiple ranked hits in at most 3 batched PostgreSQL queries
// (records, recursive ancestors, passage neighbor windows), deduplicating overlapping chunks
// and shared parent excerpts across hits while strictly enforcing MaxTokens and MandatoryFilter.
func (a *Assembler) Pack(ctx context.Context, col *db.Collection, req PackRequest) (*PackResult, error) {
	t0 := time.Now()
	if len(req.Items) == 0 {
		return nil, fmt.Errorf("%w: items must contain 1..%d entries", ErrBadRequest, MaxPackItems)
	}
	if len(req.Items) > MaxPackItems {
		return nil, fmt.Errorf("%w: too many items (%d > %d)", ErrBadRequest, len(req.Items), MaxPackItems)
	}

	defNeighbors := clampInt(req.ExpandNeighbors, 0, 5)
	defDepth := req.MaxParentDepth
	if defDepth <= 0 {
		defDepth = 2
	}
	defDepth = clampInt(defDepth, 1, 4)

	maxTokens := req.MaxTokens
	if maxTokens <= 0 {
		maxTokens = DefaultMaxToken
	}
	if maxTokens > HardMaxTokens {
		maxTokens = HardMaxTokens
	}
	dedupe := true
	if req.Dedupe != nil {
		dedupe = *req.Dedupe
	}

	// Collect unique external IDs for batched lookup.
	extSet := make(map[string]struct{}, len(req.Items))
	extIDs := make([]string, 0, len(req.Items))
	for _, it := range req.Items {
		id := strings.TrimSpace(it.RecordExternalID)
		if id == "" {
			return nil, fmt.Errorf("%w: record_external_id is required", ErrBadRequest)
		}
		if _, ok := extSet[id]; !ok {
			extSet[id] = struct{}{}
			extIDs = append(extIDs, id)
		}
	}

	// Query 1: Batch-load authorized target records enforcing MandatoryFilter.
	compiledScope, err := filter.CompilePredicateOnly(col, req.MandatoryFilter, "r", "r", 2)
	if err != nil {
		return nil, err
	}
	recArgs := append([]any{extIDs}, compiledScope.Args...)
	recRows, err := a.Store.Pool.Query(ctx, fmt.Sprintf(`
		SELECT r.id, r.external_id, r.current_set_id, r.title, r.parent_external_id
		FROM %s r
		WHERE r.external_id = ANY($1::text[]) AND NOT r.deleted AND (%s)`,
		col.RecordsTable(), compiledScope.SQL,
	), recArgs...)
	if err != nil {
		return nil, err
	}
	recMap := make(map[string]*packRecordRow, len(extIDs))
	for recRows.Next() {
		var rr packRecordRow
		if err := recRows.Scan(&rr.recID, &rr.extID, &rr.setID, &rr.title, &rr.parentExt); err != nil {
			recRows.Close()
			return nil, err
		}
		cp := rr
		recMap[rr.extID] = &cp
	}
	if err := recRows.Err(); err != nil {
		recRows.Close()
		return nil, err
	}
	recRows.Close()

	// Resolve per-item parameters and collect unique ancestor roots & passage window requests.
	resolved := make([]resolvedPackItem, 0, len(req.Items))
	skippedRecords := 0
	parentSeedSet := map[string]struct{}{}
	maxDepthNeeded := 0
	type windowReq struct {
		setID     int64
		chunkID   string
		neighbors int
	}
	var windowReqs []windowReq

	for _, it := range req.Items {
		extID := strings.TrimSpace(it.RecordExternalID)
		rr := recMap[extID]
		if rr == nil {
			skippedRecords++
			continue
		}
		nb := defNeighbors
		if it.ExpandNeighbors != nil {
			nb = clampInt(*it.ExpandNeighbors, 0, 5)
		}
		incP := req.IncludeParent
		if it.IncludeParent != nil {
			incP = *it.IncludeParent
		}
		dp := defDepth
		if it.MaxParentDepth != nil {
			dp = clampInt(*it.MaxParentDepth, 1, 4)
		}
		cid := ""
		if it.ChunkID != nil {
			cid = strings.TrimSpace(*it.ChunkID)
		}
		resolved = append(resolved, resolvedPackItem{
			input:          it,
			neighbors:      nb,
			includeParent:  incP,
			maxParentDepth: dp,
			chunkID:        cid,
			rec:            rr,
		})
		if incP && rr.parentExt != nil && *rr.parentExt != "" {
			parentSeedSet[*rr.parentExt] = struct{}{}
			if dp > maxDepthNeeded {
				maxDepthNeeded = dp
			}
		}
		if col.HasPassages() && rr.setID != nil {
			windowReqs = append(windowReqs, windowReq{
				setID:     *rr.setID,
				chunkID:   cid,
				neighbors: nb,
			})
		}
	}

	// Query 2: Batch-load cycle-safe ancestor graph across all distinct parent seeds.
	ancByExt := map[string]ancestorRow{}
	if len(parentSeedSet) > 0 && maxDepthNeeded > 0 {
		seeds := make([]string, 0, len(parentSeedSet))
		for s := range parentSeedSet {
			seeds = append(seeds, s)
		}
		sort.Strings(seeds)

		ancScopeR, errR := filter.CompilePredicateOnly(col, req.MandatoryFilter, "r", "r", 3)
		ancScopeP, errP := filter.CompilePredicateOnly(col, req.MandatoryFilter, "p", "p", 3)
		if errR == nil && errP == nil {
			ancArgs := append([]any{seeds, maxDepthNeeded}, ancScopeR.Args...)
			ancRows, err := a.Store.Pool.Query(ctx, fmt.Sprintf(`
				WITH RECURSIVE anc AS (
					SELECT r.external_id, r.title, r.body, r.parent_external_id, 1 AS depth, ARRAY[r.external_id] AS visited
					FROM %s r
					WHERE r.external_id = ANY($1::text[]) AND NOT r.deleted AND (%s)
					UNION ALL
					SELECT p.external_id, p.title, p.body, p.parent_external_id, a.depth + 1, a.visited || p.external_id
					FROM anc a
					JOIN %s p ON p.external_id = a.parent_external_id AND NOT p.deleted AND (%s)
					WHERE a.parent_external_id IS NOT NULL AND a.depth < $2 AND NOT (p.external_id = ANY(a.visited))
				)
				SELECT DISTINCT ON (external_id) external_id, title, body, parent_external_id
				FROM anc
				ORDER BY external_id, depth ASC`,
				col.RecordsTable(), ancScopeR.SQL, col.RecordsTable(), ancScopeP.SQL,
			), ancArgs...)
			if err != nil {
				return nil, fmt.Errorf("batch load ancestors: %w", err)
			}
			for ancRows.Next() {
				var cur string
				var pTitle, pBody, pParent *string
				if err := ancRows.Scan(&cur, &pTitle, &pBody, &pParent); err != nil {
					ancRows.Close()
					return nil, err
				}
				excerpt := ""
				if pBody != nil {
					excerpt = *pBody
					if len(excerpt) > 400 {
						excerpt = excerpt[:400] + "..."
					}
				}
				tok := max(1, len(excerpt)/4)
				ancByExt[cur] = ancestorRow{
					extID:     cur,
					title:     pTitle,
					excerpt:   excerpt,
					parentExt: pParent,
					tok:       tok,
				}
			}
			if err := ancRows.Err(); err != nil {
				ancRows.Close()
				return nil, err
			}
			ancRows.Close()
		}
	}

	// Query 3: Batch-load all center + ±neighbors chunks across all requested items in one CTE query.
	type windowChunk struct {
		item ChunkItem
	}
	chunksByReqIdx := make([][]windowChunk, len(resolved))
	if len(windowReqs) > 0 {
		reqIdxs := make([]int, 0, len(windowReqs))
		setIDs := make([]int64, 0, len(windowReqs))
		chunkIDs := make([]string, 0, len(windowReqs))
		neighs := make([]int, 0, len(windowReqs))
		reqMap := make([]int, 0, len(windowReqs))
		wi := 0
		for ri, it := range resolved {
			if col.HasPassages() && it.rec.setID != nil {
				reqIdxs = append(reqIdxs, wi)
				setIDs = append(setIDs, *it.rec.setID)
				chunkIDs = append(chunkIDs, it.chunkID)
				neighs = append(neighs, it.neighbors)
				reqMap = append(reqMap, ri)
				wi++
			}
		}
		rows, err := a.Store.Pool.Query(ctx, fmt.Sprintf(`
			WITH reqs AS (
				SELECT * FROM unnest($1::int[], $2::bigint[], $3::text[], $4::int[])
					AS t(req_idx, set_id, center_chunk_id, neighbors)
			),
			centers AS (
				SELECT
					r.req_idx,
					r.set_id,
					r.neighbors,
					CASE
						WHEN r.center_chunk_id = '' THEN 0
						ELSE COALESCE(
							(SELECT p2.chunk_index FROM %s p2 WHERE p2.set_id = r.set_id AND p2.chunk_id = r.center_chunk_id LIMIT 1),
							0
						)
					END AS center_idx
				FROM reqs r
			)
			SELECT
				c.req_idx,
				p.chunk_id, p.chunk_index, COALESCE(p.modality,'text'), p.chunk_text,
				p.media_uri, p.media_mime, p.locator, p.token_count, p.provenance,
				(p.chunk_index = c.center_idx) AS is_center
			FROM centers c
			JOIN %s p
			  ON p.set_id = c.set_id
			 AND p.chunk_index >= GREATEST(0, c.center_idx - c.neighbors)
			 AND p.chunk_index <= c.center_idx + c.neighbors
			ORDER BY c.req_idx ASC, p.chunk_index ASC`,
			col.PassagesTable(), col.PassagesTable(),
		), reqIdxs, setIDs, chunkIDs, neighs)
		if err != nil {
			return nil, fmt.Errorf("batch load passage windows: %w", err)
		}
		for rows.Next() {
			var wi int
			var cid, mod, txt string
			var cidx, tok int
			var mURI, mMime *string
			var locRaw, provRaw []byte
			var isCenter bool
			if err := rows.Scan(&wi, &cid, &cidx, &mod, &txt, &mURI, &mMime, &locRaw, &tok, &provRaw, &isCenter); err != nil {
				rows.Close()
				return nil, err
			}
			if tok <= 0 {
				tok = max(1, len(txt)/4)
			}
			prov := map[string]string{}
			_ = json.Unmarshal(provRaw, &prov)
			var loc map[string]any
			if len(locRaw) > 2 {
				_ = json.Unmarshal(locRaw, &loc)
			}
			if wi >= 0 && wi < len(reqMap) {
				ri := reqMap[wi]
				chunksByReqIdx[ri] = append(chunksByReqIdx[ri], windowChunk{
					item: ChunkItem{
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
					},
				})
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return nil, err
		}
		rows.Close()
	}

	// Pack in caller priority order with cross-hit chunk & ancestor deduplication.
	seenChunks := map[chunkKey]struct{}{}
	seenAncestors := map[string]struct{}{}
	usedTotal := 0
	dedupedChunks := 0
	dedupedAncestors := 0
	globalTruncated := false
	packed := make([]PackedItem, 0, len(resolved))

	for ri, it := range resolved {
		pi := PackedItem{
			RecordExternalID: it.rec.extID,
			Title:            it.rec.title,
			Ancestors:        []AncestorItem{},
			Chunks:           []ChunkItem{},
		}

		// 1. Walk cached ancestor chain (cycle-safe, nearest-first -> reversed to root-first).
		if it.includeParent && it.rec.parentExt != nil && *it.rec.parentExt != "" {
			visited := map[string]bool{it.rec.extID: true}
			curID := *it.rec.parentExt
			chain := make([]ancestorRow, 0, it.maxParentDepth)
			for depth := 0; depth < it.maxParentDepth && curID != "" && !visited[curID]; depth++ {
				visited[curID] = true
				ar, ok := ancByExt[curID]
				if !ok {
					break
				}
				chain = append(chain, ar)
				if ar.parentExt == nil {
					break
				}
				curID = *ar.parentExt
			}
			// Reverse to root-first for readable hierarchy context.
			for i, j := 0, len(chain)-1; i < j; i, j = i+1, j-1 {
				chain[i], chain[j] = chain[j], chain[i]
			}
			for _, ar := range chain {
				if dedupe {
					if _, dup := seenAncestors[ar.extID]; dup {
						dedupedAncestors++
						continue
					}
				}
				if usedTotal+ar.tok > maxTokens {
					pi.Truncated = true
					globalTruncated = true
					break
				}
				if dedupe {
					seenAncestors[ar.extID] = struct{}{}
				}
				usedTotal += ar.tok
				pi.UsedTokens += ar.tok
				pi.Ancestors = append(pi.Ancestors, AncestorItem{
					ExternalID: ar.extID,
					Title:      ar.title,
					Excerpt:    ar.excerpt,
					TokenCount: ar.tok,
				})
			}
		}

		// 2. Pack chunks with center-first selection when budget is tight, then restore chunk_index order.
		var setIDVal int64
		if it.rec.setID != nil {
			setIDVal = *it.rec.setID
		}
		rawChunks := chunksByReqIdx[ri]
		// Order candidate indices: center chunk first, then ascending distance from center (ties favor earlier chunk).
		centerIdx := 0
		for _, wc := range rawChunks {
			if wc.item.IsCenter {
				centerIdx = wc.item.ChunkIndex
				break
			}
		}
		order := make([]int, len(rawChunks))
		for i := range order {
			order[i] = i
		}
		sort.SliceStable(order, func(i, j int) bool {
			ci := rawChunks[order[i]].item
			cj := rawChunks[order[j]].item
			if ci.IsCenter != cj.IsCenter {
				return ci.IsCenter
			}
			di := absInt(ci.ChunkIndex - centerIdx)
			dj := absInt(cj.ChunkIndex - centerIdx)
			if di != dj {
				return di < dj
			}
			return ci.ChunkIndex < cj.ChunkIndex
		})

		selected := make([]ChunkItem, 0, len(rawChunks))
		for _, oi := range order {
			ch := rawChunks[oi].item
			ck := chunkKey{setID: setIDVal, chunkID: ch.ChunkID}
			if dedupe {
				if _, dup := seenChunks[ck]; dup {
					dedupedChunks++
					continue
				}
			}
			// Always admit the very first chunk in the entire pack even if slightly larger than budget,
			// matching Assemble()'s contract so callers never get a blank response for a single large chunk.
			if (usedTotal > 0 || len(selected) > 0) && usedTotal+ch.TokenCount > maxTokens {
				pi.Truncated = true
				globalTruncated = true
				continue
			}
			if dedupe {
				seenChunks[ck] = struct{}{}
			}
			usedTotal += ch.TokenCount
			pi.UsedTokens += ch.TokenCount
			selected = append(selected, ch)
		}
		sort.Slice(selected, func(i, j int) bool {
			return selected[i].ChunkIndex < selected[j].ChunkIndex
		})
		pi.Chunks = selected

		// Omit items that contributed zero new content only if globally truncated and already deduped.
		// Keep item entries visible so callers see what was deduped or truncated deterministically.
		packed = append(packed, pi)
	}

	return &PackResult{
		Collection:       col.Name,
		Items:            packed,
		TotalTokens:      usedTotal,
		DedupedChunks:    dedupedChunks,
		DedupedAncestors: dedupedAncestors,
		SkippedRecords:   skippedRecords,
		Truncated:        globalTruncated,
		TimingMs:         int(time.Since(t0).Milliseconds()),
	}, nil
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

func absInt(v int) int {
	if v < 0 {
		return -v
	}
	return v
}
