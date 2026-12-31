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

// PackItemInput identifies one ranked search hit (record + optional center chunk + version fence) to pack.
type PackItemInput struct {
	RecordExternalID    string
	ChunkID             *string // nil or "" => document-level context starting at chunk 0; non-empty => exact resolution required
	ExpectedVersion     *int64  // optional record version fence; mismatch returns status="stale_version"
	ExpectedContentHash *string // optional record content_hash fence; mismatch returns status="stale_version"
	ExpandNeighbors     *int    // overrides PackRequest.ExpandNeighbors when set (0..5)
	IncludeParent       *bool   // overrides PackRequest.IncludeParent when set
	MaxParentDepth      *int    // overrides PackRequest.MaxParentDepth when set (1..4)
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
	UsedTokens          int            `json:"used_tokens"`
	Truncated           bool           `json:"truncated"`
}

// PackResult is returned by Assembler.Pack.
type PackResult struct {
	Collection       string       `json:"collection"`
	Items            []PackedItem `json:"items" nullable:"false"`
	TotalTokens      int          `json:"total_tokens"`
	DedupedChunks    int          `json:"deduped_chunks"`
	DedupedAncestors int          `json:"deduped_ancestors"`
	SkippedRecords   int          `json:"skipped_records"`
	MissingPassages  int          `json:"missing_passages"`
	StaleVersions    int          `json:"stale_versions"`
	Truncated        bool         `json:"truncated"`
	TimingMs         int          `json:"timing_ms"`
}

type packRecordRow struct {
	recID       int64
	extID       string
	setID       *int64
	version     int64
	contentHash string
	title       *string
	parentExt   *string
}

type resolvedPackItem struct {
	input          PackItemInput
	neighbors      int
	includeParent  bool
	maxParentDepth int
	chunkID        string
	rec            *packRecordRow
	status         string // resolved | missing_passage | stale_version | not_found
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
// (records, recursive ancestors, passage neighbor windows), enforcing exact chunk_id resolution,
// expected_version / expected_content_hash fences, deduplication, MaxTokens, and MandatoryFilter.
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
		SELECT r.id, r.external_id, r.current_set_id, r.version, r.content_hash, r.title, r.parent_external_id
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
		if err := recRows.Scan(&rr.recID, &rr.extID, &rr.setID, &rr.version, &rr.contentHash, &rr.title, &rr.parentExt); err != nil {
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

	// Resolve per-item parameters, version fences, and collect passage window requests.
	resolved := make([]resolvedPackItem, 0, len(req.Items))
	skippedRecords := 0
	staleVersions := 0
	missingPassages := 0
	parentSeedSet := map[string]struct{}{}
	maxDepthNeeded := 0
	hasWindowReq := false

	for _, it := range req.Items {
		extID := strings.TrimSpace(it.RecordExternalID)
		cid := normalizeChunkID(it.ChunkID)
		rr := recMap[extID]
		if rr == nil {
			skippedRecords++
			resolved = append(resolved, resolvedPackItem{
				input:   it,
				chunkID: cid,
				status:  StatusNotFound,
			})
			continue
		}
		if !checkVersionFence(rr.version, rr.contentHash, it.ExpectedVersion, it.ExpectedContentHash) {
			staleVersions++
			resolved = append(resolved, resolvedPackItem{
				input:   it,
				chunkID: cid,
				rec:     rr,
				status:  StatusStaleVersion,
			})
			continue
		}
		if cid != "" && (!col.HasPassages() || rr.setID == nil) {
			missingPassages++
			resolved = append(resolved, resolvedPackItem{
				input:   it,
				chunkID: cid,
				rec:     rr,
				status:  StatusMissingPassage,
			})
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
		resolved = append(resolved, resolvedPackItem{
			input:          it,
			neighbors:      nb,
			includeParent:  incP,
			maxParentDepth: dp,
			chunkID:        cid,
			rec:            rr,
			status:         StatusResolved,
		})
		if col.HasPassages() && rr.setID != nil {
			hasWindowReq = true
		}
	}

	// Query 2 (Passages first so missing_passage skips parent loading & budget cleanly!):
	// Strict exact center_chunk_id lookup via LEFT JOIN; NULL center_idx yields zero rows (never chunk 0!).
	type windowChunk struct {
		item ChunkItem
	}
	chunksByReqIdx := make([][]windowChunk, len(resolved))
	if hasWindowReq {
		reqIdxs := make([]int, 0, len(resolved))
		setIDs := make([]int64, 0, len(resolved))
		chunkIDs := make([]string, 0, len(resolved))
		neighs := make([]int, 0, len(resolved))
		reqMap := make([]int, 0, len(resolved))
		wi := 0
		for ri, it := range resolved {
			if it.status != StatusResolved || !col.HasPassages() || it.rec.setID == nil {
				continue
			}
			reqIdxs = append(reqIdxs, wi)
			setIDs = append(setIDs, *it.rec.setID)
			chunkIDs = append(chunkIDs, it.chunkID)
			neighs = append(neighs, it.neighbors)
			reqMap = append(reqMap, ri)
			wi++
		}
		if len(reqIdxs) > 0 {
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
							ELSE pmatch.chunk_index
						END AS center_idx
					FROM reqs r
					LEFT JOIN %s pmatch
					  ON r.center_chunk_id <> ''
					 AND pmatch.set_id = r.set_id
					 AND pmatch.chunk_id = r.center_chunk_id
				)
				SELECT
					c.req_idx,
					p.chunk_id, p.chunk_index, COALESCE(p.modality,'text'), p.chunk_text,
					p.media_uri, p.media_mime, p.locator, p.token_count, p.provenance,
					(p.chunk_index = c.center_idx) AS is_center
				FROM centers c
				JOIN %s p
				  ON c.center_idx IS NOT NULL
				 AND p.set_id = c.set_id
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
	}

	// Mark any explicitly requested chunk_id with no resolved center as missing_passage,
	// and collect ancestor seeds strictly from resolved items.
	for ri := range resolved {
		it := &resolved[ri]
		if it.status != StatusResolved {
			continue
		}
		if it.chunkID != "" && len(chunksByReqIdx[ri]) == 0 {
			it.status = StatusMissingPassage
			missingPassages++
			continue
		}
		if it.includeParent && it.rec.parentExt != nil && *it.rec.parentExt != "" {
			parentSeedSet[*it.rec.parentExt] = struct{}{}
			if it.maxParentDepth > maxDepthNeeded {
				maxDepthNeeded = it.maxParentDepth
			}
		}
	}

	// Query 3: Batch-load cycle-safe ancestor graph across all distinct parent seeds of resolved items.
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

	// Pack in caller priority order with cross-hit chunk & ancestor deduplication.
	seenChunks := map[chunkKey]struct{}{}
	seenAncestors := map[string]struct{}{}
	usedTotal := 0
	dedupedChunks := 0
	dedupedAncestors := 0
	globalTruncated := false
	packed := make([]PackedItem, 0, len(resolved))

	for ri, it := range resolved {
		var reqChunkPtr, missChunkPtr *string
		if it.chunkID != "" {
			c := it.chunkID
			reqChunkPtr = &c
		}
		if it.status != StatusResolved {
			pi := PackedItem{
				RecordExternalID:    strings.TrimSpace(it.input.RecordExternalID),
				Status:              it.status,
				ExpectedVersion:     it.input.ExpectedVersion,
				ExpectedContentHash: it.input.ExpectedContentHash,
				RequestedChunkID:    reqChunkPtr,
				Ancestors:           []AncestorItem{},
				Chunks:              []ChunkItem{},
			}
			if it.rec != nil {
				pi.Version = it.rec.version
				pi.ContentHash = it.rec.contentHash
				pi.Title = it.rec.title
			}
			if it.status == StatusMissingPassage && it.chunkID != "" {
				m := it.chunkID
				missChunkPtr = &m
				pi.MissingChunkID = missChunkPtr
			}
			packed = append(packed, pi)
			continue
		}

		pi := PackedItem{
			RecordExternalID:    it.rec.extID,
			Status:              StatusResolved,
			Version:             it.rec.version,
			ContentHash:         it.rec.contentHash,
			ExpectedVersion:     it.input.ExpectedVersion,
			ExpectedContentHash: it.input.ExpectedContentHash,
			RequestedChunkID:    reqChunkPtr,
			Title:               it.rec.title,
			Ancestors:           []AncestorItem{},
			Chunks:              []ChunkItem{},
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
		packed = append(packed, pi)
	}

	return &PackResult{
		Collection:       col.Name,
		Items:            packed,
		TotalTokens:      usedTotal,
		DedupedChunks:    dedupedChunks,
		DedupedAncestors: dedupedAncestors,
		SkippedRecords:   skippedRecords,
		MissingPassages:  missingPassages,
		StaleVersions:    staleVersions,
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
