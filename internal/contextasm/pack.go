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

	// Build parallel request arrays for a single-statement MVCC snapshot (zero BEGIN/ROLLBACK overhead).
	n := len(req.Items)
	reqIdxs := make([]int32, n)
	reqExtIDs := make([]string, n)
	reqChunkIDs := make([]string, n)
	reqExpVers := make([]*int64, n)
	reqExpHashes := make([]*string, n)
	reqNeighs := make([]int32, n)
	reqIncP := make([]bool, n)
	reqMaxD := make([]int32, n)
	anyIncP := false
	resolved := make([]resolvedPackItem, n)
	for i, it := range req.Items {
		extID := strings.TrimSpace(it.RecordExternalID)
		if extID == "" {
			return nil, fmt.Errorf("%w: record_external_id is required", ErrBadRequest)
		}
		cid := normalizeChunkID(it.ChunkID)
		nb := defNeighbors
		if it.ExpandNeighbors != nil {
			nb = clampInt(*it.ExpandNeighbors, 0, 5)
		}
		incP := req.IncludeParent
		if it.IncludeParent != nil {
			incP = *it.IncludeParent
		}
		if incP {
			anyIncP = true
		}
		dp := defDepth
		if it.MaxParentDepth != nil {
			dp = clampInt(*it.MaxParentDepth, 1, 4)
		}
		var expHashPtr *string
		if it.ExpectedContentHash != nil {
			if tr := strings.TrimSpace(*it.ExpectedContentHash); tr != "" {
				expHashPtr = &tr
			}
		}
		reqIdxs[i] = int32(i)
		reqExtIDs[i] = extID
		reqChunkIDs[i] = cid
		reqExpVers[i] = it.ExpectedVersion
		reqExpHashes[i] = expHashPtr
		reqNeighs[i] = int32(nb)
		reqIncP[i] = incP
		reqMaxD[i] = int32(dp)
		resolved[i] = resolvedPackItem{
			input:          it,
			neighbors:      nb,
			includeParent:  incP,
			maxParentDepth: dp,
			chunkID:        cid,
		}
	}

	compiledScope, err := filter.CompilePredicateOnly(col, req.MandatoryFilter, "r", "r", 9)
	if err != nil {
		return nil, err
	}

	var winCTE, centersCTE string
	if col.HasPassages() {
		centersCTE = fmt.Sprintf(`
		centers AS (
			SELECT
				m.req_idx,
				m.set_id,
				m.neighbors,
				m.center_chunk_id,
				m.include_parent,
				m.max_depth,
				m.parent_external_id,
				CASE
					WHEN NOT m.version_ok THEN NULL
					WHEN m.center_chunk_id = '' AND m.set_id IS NOT NULL THEN 0
					WHEN m.center_chunk_id <> '' AND m.set_id IS NOT NULL THEN pmatch.chunk_index
					ELSE NULL
				END AS center_idx
			FROM matched m
			LEFT JOIN %s pmatch
			  ON m.version_ok
			 AND m.center_chunk_id <> ''
			 AND m.set_id IS NOT NULL
			 AND pmatch.set_id = m.set_id
			 AND pmatch.chunk_id = m.center_chunk_id
		),`, col.PassagesTable())
		winCTE = fmt.Sprintf(`
		chunks_out AS (
			SELECT COALESCE(jsonb_agg(
				jsonb_build_object(
					'req_idx', c.req_idx,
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
				) ORDER BY c.req_idx ASC, p.chunk_index ASC
			), '[]'::jsonb) AS items
			FROM centers c
			JOIN %s p
			  ON c.center_idx IS NOT NULL
			 AND p.set_id = c.set_id
			 AND p.chunk_index >= GREATEST(0, c.center_idx - c.neighbors)
			 AND p.chunk_index <= c.center_idx + c.neighbors
		),`, col.PassagesTable())
	} else {
		centersCTE = `
		centers AS (
			SELECT
				m.req_idx, m.set_id, m.neighbors, m.center_chunk_id,
				m.include_parent, m.max_depth, m.parent_external_id,
				NULL::int AS center_idx
			FROM matched m
		),`
		winCTE = `chunks_out AS (SELECT '[]'::jsonb AS items),`
	}

	ancCTE := `anc_out AS (SELECT '[]'::jsonb AS items)`
	if anyIncP {
		ancScopeP, errP := filter.CompilePredicateOnly(col, req.MandatoryFilter, "p", "p", 9)
		if errP != nil {
			return nil, errP
		}
		ancCTE = fmt.Sprintf(`
		seeds AS (
			SELECT c.parent_external_id AS ext_id, MAX(c.max_depth) AS max_d
			FROM centers c
			WHERE c.include_parent
			  AND c.parent_external_id IS NOT NULL AND c.parent_external_id <> ''
			  AND (c.center_chunk_id = '' OR c.center_idx IS NOT NULL)
			GROUP BY c.parent_external_id
		),
		anc AS (
			SELECT r.external_id, r.title, left(r.body, 401) AS body, r.parent_external_id, 1 AS depth, s.max_d, ARRAY[r.external_id] AS visited
			FROM seeds s
			JOIN %s r ON r.collection_id = %d AND r.external_id = s.ext_id AND NOT r.deleted AND (%s)
			UNION ALL
			SELECT p.external_id, p.title, left(p.body, 401) AS body, p.parent_external_id, a.depth + 1, a.max_d, a.visited || p.external_id
			FROM anc a
			JOIN %s p ON p.collection_id = %d AND p.external_id = a.parent_external_id AND NOT p.deleted AND (%s)
			WHERE a.parent_external_id IS NOT NULL AND a.depth < a.max_d AND NOT (p.external_id = ANY(a.visited))
		),
		anc_dedup AS (
			SELECT DISTINCT ON (external_id) external_id, title, body, parent_external_id
			FROM anc
			ORDER BY external_id, depth ASC
		),
		anc_out AS (
			SELECT COALESCE(jsonb_agg(
				jsonb_build_object(
					'external_id', external_id,
					'title', title,
					'body', body,
					'parent_external_id', parent_external_id
				)
			), '[]'::jsonb) AS items
			FROM anc_dedup
		)`, col.RecordsTable(), col.ID, compiledScope.SQL, col.RecordsTable(), col.ID, ancScopeP.SQL)
	}

	packSQL := fmt.Sprintf(`
		WITH RECURSIVE
		reqs AS (
			SELECT * FROM unnest($1::int[], $2::text[], $3::text[], $4::bigint[], $5::text[], $6::int[], $7::bool[], $8::int[])
				AS t(req_idx, ext_id, center_chunk_id, exp_ver, exp_hash, neighbors, include_parent, max_depth)
		),
		matched AS (
			SELECT
				q.req_idx, q.ext_id, q.center_chunk_id, q.neighbors, q.include_parent, q.max_depth,
				r.id AS rec_id, r.current_set_id AS set_id, r.version, r.content_hash, r.title, r.parent_external_id,
				((q.exp_ver IS NULL OR r.version = q.exp_ver) AND (q.exp_hash IS NULL OR r.content_hash = q.exp_hash)) AS version_ok
			FROM reqs q
			JOIN %s r ON r.collection_id = %d AND r.external_id = q.ext_id AND NOT r.deleted AND (%s)
		),
		recs_out AS (
			SELECT COALESCE(jsonb_agg(
				jsonb_build_object(
					'req_idx', m.req_idx,
					'rec_id', m.rec_id,
					'external_id', m.ext_id,
					'set_id', m.set_id,
					'version', m.version,
					'content_hash', m.content_hash,
					'title', m.title,
					'parent_external_id', m.parent_external_id,
					'version_ok', m.version_ok
				) ORDER BY m.req_idx ASC
			), '[]'::jsonb) AS items
			FROM matched m
		),
		%s
		%s
		%s
		SELECT r.items, c.items, a.items
		FROM recs_out r
		CROSS JOIN chunks_out c
		CROSS JOIN anc_out a`,
		col.RecordsTable(), col.ID, compiledScope.SQL, centersCTE, winCTE, ancCTE,
	)

	args := append([]any{reqIdxs, reqExtIDs, reqChunkIDs, reqExpVers, reqExpHashes, reqNeighs, reqIncP, reqMaxD}, compiledScope.Args...)
	var recsRaw, chunksRaw, ancRaw []byte
	if err := a.Store.Pool.QueryRow(ctx, packSQL, args...).Scan(&recsRaw, &chunksRaw, &ancRaw); err != nil {
		return nil, err
	}

	type rawRec struct {
		ReqIdx      int     `json:"req_idx"`
		RecID       int64   `json:"rec_id"`
		ExtID       string  `json:"external_id"`
		SetID       *int64  `json:"set_id"`
		Version     int64   `json:"version"`
		ContentHash string  `json:"content_hash"`
		Title       *string `json:"title"`
		ParentExt   *string `json:"parent_external_id"`
		VersionOK   bool    `json:"version_ok"`
	}
	var rawRecs []rawRec
	if len(recsRaw) > 2 {
		if err := json.Unmarshal(recsRaw, &rawRecs); err != nil {
			return nil, fmt.Errorf("decode pack records: %w", err)
		}
	}
	recByIdx := make(map[int]rawRec, len(rawRecs))
	for _, rr := range rawRecs {
		recByIdx[rr.ReqIdx] = rr
	}

	type windowChunk struct {
		item ChunkItem
	}
	chunksByReqIdx := make([][]windowChunk, n)
	if len(chunksRaw) > 2 {
		type rawWinChunk struct {
			ReqIdx int `json:"req_idx"`
			ChunkItem
		}
		var rawChunks []rawWinChunk
		if err := json.Unmarshal(chunksRaw, &rawChunks); err != nil {
			return nil, fmt.Errorf("decode pack chunks: %w", err)
		}
		for _, rc := range rawChunks {
			if rc.ReqIdx >= 0 && rc.ReqIdx < n {
				if rc.TokenCount <= 0 {
					rc.TokenCount = max(1, len(rc.Text)/4)
				}
				if rc.Provenance == nil {
					rc.Provenance = map[string]string{}
				}
				chunksByReqIdx[rc.ReqIdx] = append(chunksByReqIdx[rc.ReqIdx], windowChunk{item: rc.ChunkItem})
			}
		}
	}

	skippedRecords := 0
	staleVersions := 0
	missingPassages := 0
	for i := range resolved {
		it := &resolved[i]
		rr, ok := recByIdx[i]
		if !ok {
			skippedRecords++
			it.status = StatusNotFound
			continue
		}
		recCopy := packRecordRow{
			recID:       rr.RecID,
			extID:       rr.ExtID,
			setID:       rr.SetID,
			version:     rr.Version,
			contentHash: rr.ContentHash,
			title:       rr.Title,
			parentExt:   rr.ParentExt,
		}
		it.rec = &recCopy
		if !rr.VersionOK {
			staleVersions++
			it.status = StatusStaleVersion
			continue
		}
		if it.chunkID != "" && (!col.HasPassages() || rr.SetID == nil || len(chunksByReqIdx[i]) == 0) {
			missingPassages++
			it.status = StatusMissingPassage
			continue
		}
		it.status = StatusResolved
	}

	ancByExt := map[string]ancestorRow{}
	if anyIncP && len(ancRaw) > 2 {
		type rawAnc struct {
			ExtID     string  `json:"external_id"`
			Title     *string `json:"title"`
			Body      *string `json:"body"`
			ParentExt *string `json:"parent_external_id"`
		}
		var raws []rawAnc
		if err := json.Unmarshal(ancRaw, &raws); err != nil {
			return nil, fmt.Errorf("decode pack ancestors: %w", err)
		}
		for _, ra := range raws {
			excerpt := truncateExcerpt(ra.Body)
			ancByExt[ra.ExtID] = ancestorRow{
				extID:     ra.ExtID,
				title:     ra.Title,
				excerpt:   excerpt,
				parentExt: ra.ParentExt,
				tok:       max(1, len(excerpt)/4),
			}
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

		// 1. Pack chunks FIRST with center-first reservation so ancestors can never evict an explicitly cited passage.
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
		centerSatisfied := it.chunkID == ""
		dedupedHere := 0
		docAnySatisfied := false
		centerBudgetExceeded := false
		for _, oi := range order {
			ch := rawChunks[oi].item
			ck := chunkKey{setID: setIDVal, chunkID: ch.ChunkID}
			if dedupe {
				if _, dup := seenChunks[ck]; dup {
					dedupedHere++
					docAnySatisfied = true
					if ch.IsCenter {
						centerSatisfied = true
					}
					continue
				}
			}
			if (usedTotal > 0 || len(selected) > 0) && usedTotal+ch.TokenCount > maxTokens {
				pi.Truncated = true
				globalTruncated = true
				// If an explicitly cited center chunk (sorted first) cannot fit, stop immediately
				// so smaller neighbors never consume budget or pollute seenChunks for later items.
				if it.chunkID != "" && ch.IsCenter {
					centerBudgetExceeded = true
					break
				}
				continue
			}
			if dedupe {
				seenChunks[ck] = struct{}{}
			}
			docAnySatisfied = true
			if ch.IsCenter {
				centerSatisfied = true
			}
			usedTotal += ch.TokenCount
			pi.UsedTokens += ch.TokenCount
			selected = append(selected, ch)
		}
		if centerBudgetExceeded || (!centerSatisfied && it.chunkID != "") || (it.chunkID == "" && len(rawChunks) > 0 && !docAnySatisfied) {
			pi.Status = StatusBudgetExceeded
			pi.Chunks = []ChunkItem{}
			pi.Truncated = true
			globalTruncated = true
			packed = append(packed, pi)
			continue
		}
		dedupedChunks += dedupedHere
		sort.Slice(selected, func(i, j int) bool {
			return selected[i].ChunkIndex < selected[j].ChunkIndex
		})
		pi.Chunks = selected

		// 2. Walk cached ancestor chain nearest-first under budget, then reverse accepted ancestors to root-first.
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
			accepted := make([]AncestorItem, 0, len(chain))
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
				accepted = append(accepted, AncestorItem{
					ExternalID: ar.extID,
					Title:      ar.title,
					Excerpt:    ar.excerpt,
					TokenCount: ar.tok,
				})
			}
			for i, j := 0, len(accepted)-1; i < j; i, j = i+1, j-1 {
				accepted[i], accepted[j] = accepted[j], accepted[i]
			}
			pi.Ancestors = accepted
		}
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
