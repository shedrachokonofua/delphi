package search

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	pgvector "github.com/pgvector/pgvector-go"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
	"github.com/shedrachokonofua/delphi/internal/ingest"
)

// QueryMediaInput is a flat multimodal query attachment (OpenAPI 3.0.3 safe).
type QueryMediaInput struct {
	URI        string
	MimeType   string
	DataBase64 string
}

// ExpandedChunk holds a neighboring sibling passage returned inline when expand_neighbors > 0.
type ExpandedChunk struct {
	ChunkID    string
	ChunkIndex int
	Modality   string
	Text       string
}

// StanceSummary provides lightweight opt-in query-time consensus/conflict/coverage analysis over top hits.
type StanceSummary struct {
	Label            string
	SupportingCount  int
	ConflictingCount int
	UniqueSources    int
	TemporalSpan     string
	Notes            []string
}

// AuthorizedCollection pairs a target collection with the caller's fail-closed row-level scope filter
// for cross-collection 2-hop graph traversal.
type AuthorizedCollection struct {
	Collection      *db.Collection
	MandatoryFilter *filter.Node
}

// buildVersionedCitation produces a deterministic, version-pinned citation string for agents.
func buildVersionedCitation(colName, externalID string, version int64, chunkID *string) string {
	base := fmt.Sprintf("%s:%s@v%d", colName, externalID, version)
	if chunkID != nil && *chunkID != "" {
		return base + "#" + *chunkID
	}
	return base
}

// compileHopScope compiles a mandatory scope predicate for one table alias during graph traversal.
func compileHopScope(col *db.Collection, mandatory *filter.Node, alias string, startParam int) (string, []any, error) {
	if mandatory == nil {
		return "TRUE", nil, nil
	}
	compiled, err := filter.CompilePredicateOnly(col, mandatory, alias, alias, startParam)
	if err != nil {
		return "", nil, err
	}
	return compiled.SQL, compiled.Args, nil
}

// filterAuthorizedExternalIDs returns the subset of externalIDs that exist, are not deleted,
// and satisfy the collection's MandatoryFilter.
func (e *Engine) filterAuthorizedExternalIDs(ctx context.Context, ac AuthorizedCollection, extIDs []string) (map[string]bool, error) {
	out := make(map[string]bool, len(extIDs))
	if ac.Collection == nil || len(extIDs) == 0 {
		return out, nil
	}
	scopeSQL, scopeArgs, err := compileHopScope(ac.Collection, ac.MandatoryFilter, "r", 2)
	if err != nil {
		return nil, err
	}
	args := append([]any{extIDs}, scopeArgs...)
	rows, err := e.Store.Pool.Query(ctx, fmt.Sprintf(`
		SELECT r.external_id FROM %s r
		WHERE r.external_id = ANY($1) AND NOT r.deleted AND (%s)`,
		ac.Collection.RecordsTable(), scopeSQL), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var ext string
		if err := rows.Scan(&ext); err == nil {
			out[ext] = true
		}
	}
	return out, rows.Err()
}

// applyCrossCollectionPPR runs 1-2 hop Personalized PageRank across all caller-authorized collections
// over record_links, strictly enforcing each target collection's MandatoryFilter and NOT deleted
// on every hop (never propagating PPR mass through or leaking existence of unauthorized nodes).
func (e *Engine) applyCrossCollectionPPR(
	ctx context.Context,
	originCol *db.Collection,
	g *GraphSpec,
	authorized map[int]AuthorizedCollection,
	seeds []*candItem,
	cands map[string]*candItem,
) error {
	if len(authorized) == 0 {
		return nil
	}
	seedLimit := min(20, len(seeds))
	alpha := g.PPRAlpha
	if alpha <= 0 || alpha >= 1 {
		alpha = 0.15
	}
	boostWeight := g.Boost
	if boostWeight <= 0 {
		boostWeight = 0.25
	}
	hops := min(2, g.Hops)

	allowedIDs := make([]int, 0, len(authorized))
	for cid := range authorized {
		allowedIDs = append(allowedIDs, cid)
	}

	type nodeKey struct {
		colID int
		extID string
	}
	type edge struct {
		dst    nodeKey
		weight float64
	}

	scores := map[nodeKey]float64{}
	frontier := make([]nodeKey, 0, seedLimit)
	for i := range seedLimit {
		nk := nodeKey{colID: originCol.ID, extID: seeds[i].externalID}
		if _, seen := scores[nk]; !seen {
			frontier = append(frontier, nk)
		}
		scores[nk] += seeds[i].rrfScore
	}

	// Cache per-node authorization decisions across hops so each node is verified at most once.
	authChecked := map[nodeKey]bool{}
	authAllowed := map[nodeKey]bool{}
	for _, nk := range frontier {
		authChecked[nk] = true
		authAllowed[nk] = true
	}

	adj := map[nodeKey][]edge{}
	for hop := 0; hop < hops && len(frontier) > 0; hop++ {
		// Group frontier by collection ID for indexed lookups
		byCol := map[int][]string{}
		for _, nk := range frontier {
			byCol[nk.colID] = append(byCol[nk.colID], nk.extID)
		}
		type rawEdge struct {
			src nodeKey
			dst nodeKey
			w   float64
		}
		var hopEdges []rawEdge
		toCheck := map[int][]string{}
		toCheckSeen := map[nodeKey]bool{}

		for cid, exts := range byCol {
			rows, err := e.Store.Pool.Query(ctx, `
				SELECT src_collection_id, src_external_id, dst_collection_id, dst_external_id, weight
				FROM record_links
				WHERE src_collection_id = $1 AND dst_collection_id = ANY($2) AND src_external_id = ANY($3)
				UNION ALL
				SELECT dst_collection_id, dst_external_id, src_collection_id, src_external_id, weight * 0.7
				FROM record_links
				WHERE dst_collection_id = $1 AND src_collection_id = ANY($2) AND dst_external_id = ANY($3)`,
				cid, allowedIDs, exts,
			)
			if err != nil {
				return err
			}
			for rows.Next() {
				var sc, dc int
				var se, de string
				var w float64
				if err := rows.Scan(&sc, &se, &dc, &de, &w); err == nil {
					if _, ok := authorized[dc]; !ok {
						continue
					}
					srcK := nodeKey{colID: sc, extID: se}
					dstK := nodeKey{colID: dc, extID: de}
					hopEdges = append(hopEdges, rawEdge{src: srcK, dst: dstK, w: w})
					if !authChecked[dstK] && !toCheckSeen[dstK] {
						toCheckSeen[dstK] = true
						toCheck[dc] = append(toCheck[dc], de)
					}
				}
			}
			rows.Close()
		}

		// Batch-authorize all newly reached destination nodes per collection before adding edges or propagating mass.
		for dc, exts := range toCheck {
			ac := authorized[dc]
			allowedSet, err := e.filterAuthorizedExternalIDs(ctx, ac, exts)
			if err != nil {
				return err
			}
			for _, ext := range exts {
				nk := nodeKey{colID: dc, extID: ext}
				authChecked[nk] = true
				authAllowed[nk] = allowedSet[ext]
			}
		}

		nextSet := map[nodeKey]bool{}
		for _, re := range hopEdges {
			if !authAllowed[re.src] || !authAllowed[re.dst] {
				continue
			}
			adj[re.src] = append(adj[re.src], edge{dst: re.dst, weight: re.w})
			if _, known := scores[re.dst]; !known {
				nextSet[re.dst] = true
			}
		}

		nextScores := map[nodeKey]float64{}
		for u, sc := range scores {
			nextScores[u] += alpha * sc
			es := adj[u]
			if len(es) == 0 {
				continue
			}
			sumW := 0.0
			for _, ed := range es {
				sumW += ed.weight
			}
			if sumW <= 0 {
				continue
			}
			for _, ed := range es {
				nextScores[ed.dst] += (1.0 - alpha) * sc * (ed.weight / sumW)
			}
		}
		scores = nextScores
		frontier = frontier[:0]
		for nk := range nextSet {
			frontier = append(frontier, nk)
		}
	}

	existingKeys := map[nodeKey]bool{}
	for _, c := range cands {
		cid := c.collectionID
		if cid == 0 {
			cid = originCol.ID
		}
		nk := nodeKey{colID: cid, extID: c.externalID}
		existingKeys[nk] = true
		if ppr, ok := scores[nk]; ok && ppr > 0 {
			c.graphBoost = boostWeight * ppr
			c.finalScore = c.rrfScore + c.graphBoost
		}
	}

	// Collect top newly-discovered neighbor nodes across authorized collections
	type newNode struct {
		key nodeKey
		ppr float64
	}
	var discovered []newNode
	for nk, ppr := range scores {
		if !existingKeys[nk] && ppr > 0 {
			discovered = append(discovered, newNode{key: nk, ppr: ppr})
		}
	}
	sort.Slice(discovered, func(i, j int) bool { return discovered[i].ppr > discovered[j].ppr })
	if len(discovered) > 12 {
		discovered = discovered[:12]
	}

	// Group by target collection and hydrate enforcing each collection's MandatoryFilter!
	byTargetCol := map[int][]string{}
	for _, d := range discovered {
		byTargetCol[d.key.colID] = append(byTargetCol[d.key.colID], d.key.extID)
	}
	for cid, exts := range byTargetCol {
		authCol, ok := authorized[cid]
		if !ok || authCol.Collection == nil {
			continue
		}
		tCol := authCol.Collection
		compiled, cerr := filter.CompilePredicateOnly(tCol, authCol.MandatoryFilter, "r", "r", 2)
		if cerr != nil {
			continue
		}
		args := append([]any{exts}, compiled.Args...)
		rows, err := e.Store.Pool.Query(ctx, fmt.Sprintf(`
			SELECT r.id, r.external_id, r.version, r.title, COALESCE(r.body,''), r.fields, COALESCE(r.group_key,''), r.occurred_at
			FROM %s r
			WHERE NOT r.deleted AND r.external_id = ANY($1) AND (%s)`, tCol.RecordsTable(), compiled.SQL), args...)
		if err != nil {
			continue
		}
		for rows.Next() {
			var recID, ver int64
			var extID, body, grpVal string
			var title *string
			var fieldsRaw []byte
			var occ *time.Time
			if err := rows.Scan(&recID, &extID, &ver, &title, &body, &fieldsRaw, &grpVal, &occ); err == nil {
				flds := map[string]string{}
				_ = json.Unmarshal(fieldsRaw, &flds)
				nk := nodeKey{colID: cid, extID: extID}
				gb := boostWeight * scores[nk]
				key := fmt.Sprintf("c%d:r:%d", cid, recID)
				cands[key] = &candItem{
					key:            key,
					collectionID:   cid,
					collectionName: tCol.Name,
					recordID:       recID,
					externalID:     extID,
					version:        ver,
					title:          title,
					text:           body,
					modality:       "text",
					tokenCount:     ingest.EstimateTokens(body),
					fields:         flds,
					provenance:     map[string]string{"source": "cross_collection_graph_ppr", "collection": tCol.Name},
					groupVal:       grpVal,
					occurredAt:     occ,
					hydrated:       true,
					graphBoost:     gb,
					finalScore:     gb,
				}
			}
		}
		rows.Close()
	}
	return nil
}

// applyMMRDiversity re-orders top candidates using greedy Maximal Marginal Relevance (MMR)
// and optional max_per_source caps. Fetches FP16 vectors for the candidate pool in one PK lookup;
// falls back to fast token Jaccard similarity for candidates without embeddings.
func (e *Engine) applyMMRDiversity(
	ctx context.Context,
	col *db.Collection,
	ordered []*candItem,
	limit int,
	diversity float64,
	maxPerSource int,
) []*candItem {
	if len(ordered) <= 1 || (diversity <= 0 && maxPerSource <= 0) {
		return ordered
	}
	if diversity > 1 {
		diversity = 1
	}
	if diversity < 0 {
		diversity = 0
	}
	lambda := 1.0 - diversity

	// Consider at most min(len(ordered), max(limit*4, 60)) top candidates for MMR
	poolN := min(len(ordered), max(limit*4, 60))
	pool := ordered[:poolN]

	// Batch-fetch FP16 vectors for passages in the origin collection
	vecs := map[int64][]float32{}
	if diversity > 0 && col.HasManagedVectors() && col.ActiveGeneration > 0 {
		pasIDs := make([]int64, 0, len(pool))
		for _, c := range pool {
			if c.passageID > 0 && (c.collectionID == 0 || c.collectionID == col.ID) {
				pasIDs = append(pasIDs, c.passageID)
			}
		}
		if len(pasIDs) > 0 {
			// Without vectors the order stays by relevance alone.
			_ = e.Store.QueryByID(ctx, fmt.Sprintf(`
				SELECT passage_id, embedding
				FROM %s
				WHERE generation_id = $1 AND passage_id = ANY($2)`, col.VectorsTable()),
				[]any{col.ActiveGeneration, pasIDs},
				func(rows pgx.Rows) error {
					var pid int64
					var hv pgvector.HalfVector
					if err := rows.Scan(&pid, &hv); err != nil {
						return err
					}
					vecs[pid] = hv.Slice()
					return nil
				})
		}
	}

	// Normalize relevance scores to [0, 1] so MMR lambda balances relevance vs similarity cleanly
	minSc, maxSc := pool[0].finalScore, pool[0].finalScore
	for _, c := range pool[1:] {
		if c.finalScore < minSc {
			minSc = c.finalScore
		}
		if c.finalScore > maxSc {
			maxSc = c.finalScore
		}
	}
	span := maxSc - minSc
	normRel := func(sc float64) float64 {
		if span <= 1e-12 {
			return 1.0
		}
		return (sc - minSc) / span
	}

	sourceKey := func(c *candItem) string {
		if s := c.fields["source"]; s != "" {
			return s
		}
		if s := c.fields["domain"]; s != "" {
			return s
		}
		if c.groupVal != "" {
			return c.groupVal
		}
		return c.externalID
	}

	// Precompute token sets as fallback when embeddings are unavailable
	tokSets := make([]map[string]struct{}, len(pool))
	if diversity > 0 {
		for i, c := range pool {
			if _, ok := vecs[c.passageID]; !ok {
				set := map[string]struct{}{}
				for _, w := range splitWordsLower(c.text) {
					if len(w) >= 3 {
						set[w] = struct{}{}
					}
				}
				tokSets[i] = set
			}
		}
	}

	pairSim := func(i, j int) float64 {
		vi, oki := vecs[pool[i].passageID]
		vj, okj := vecs[pool[j].passageID]
		if oki && okj && len(vi) == len(vj) && len(vi) > 0 {
			return cosineSimilarity(vi, vj)
		}
		si, sj := tokSets[i], tokSets[j]
		if len(si) == 0 || len(sj) == 0 {
			return 0
		}
		inter := 0
		for w := range si {
			if _, ok := sj[w]; ok {
				inter++
			}
		}
		union := len(si) + len(sj) - inter
		if union <= 0 {
			return 0
		}
		return float64(inter) / float64(union)
	}

	selected := make([]*candItem, 0, min(limit, len(pool)))
	selectedIdx := make([]int, 0, min(limit, len(pool)))
	used := make([]bool, len(pool))
	srcCounts := map[string]int{}

	for len(selected) < limit {
		bestIdx := -1
		bestVal := -math.MaxFloat64
		for i, c := range pool {
			if used[i] {
				continue
			}
			if maxPerSource > 0 && srcCounts[sourceKey(c)] >= maxPerSource {
				continue
			}
			rel := normRel(c.finalScore)
			if diversity == 0 || len(selectedIdx) == 0 {
				if rel > bestVal {
					bestVal = rel
					bestIdx = i
				}
				continue
			}
			maxSim := 0.0
			for _, si := range selectedIdx {
				sim := pairSim(i, si)
				if sim > maxSim {
					maxSim = sim
				}
			}
			val := lambda*rel - (1.0-lambda)*maxSim
			if val > bestVal {
				bestVal = val
				bestIdx = i
			}
		}
		if bestIdx < 0 {
			break
		}
		used[bestIdx] = true
		selected = append(selected, pool[bestIdx])
		selectedIdx = append(selectedIdx, bestIdx)
		srcCounts[sourceKey(pool[bestIdx])]++
	}
	return selected
}

func cosineSimilarity(a, b []float32) float64 {
	var dot, na, nb float64
	for i := range a {
		fa, fb := float64(a[i]), float64(b[i])
		dot += fa * fb
		na += fa * fa
		nb += fb * fb
	}
	if na == 0 || nb == 0 {
		return 0
	}
	return dot / (math.Sqrt(na) * math.Sqrt(nb))
}

// expandHitNeighbors batch-fetches ±k neighboring sibling passages for final hits in one query.
func (e *Engine) expandHitNeighbors(ctx context.Context, col *db.Collection, items []*candItem, k int) error {
	if k <= 0 || len(items) == 0 || !col.HasPassages() {
		return nil
	}
	if k > 3 {
		k = 3
	}
	setIDSet := map[int64]bool{}
	for _, c := range items {
		if c.setID > 0 && (c.collectionID == 0 || c.collectionID == col.ID) {
			setIDSet[c.setID] = true
		}
	}
	if len(setIDSet) == 0 {
		return nil
	}
	setIDs := make([]int64, 0, len(setIDSet))
	for sid := range setIDSet {
		setIDs = append(setIDs, sid)
	}

	rows, err := e.Store.Pool.Query(ctx, fmt.Sprintf(`
		SELECT set_id, chunk_id, chunk_index, modality, chunk_text
		FROM %s
		WHERE set_id = ANY($1)
		ORDER BY set_id ASC, chunk_index ASC`, col.PassagesTable()), setIDs)
	if err != nil {
		return err
	}
	defer rows.Close()

	bySet := map[int64][]ExpandedChunk{}
	for rows.Next() {
		var sid int64
		var ec ExpandedChunk
		if err := rows.Scan(&sid, &ec.ChunkID, &ec.ChunkIndex, &ec.Modality, &ec.Text); err == nil {
			bySet[sid] = append(bySet[sid], ec)
		}
	}
	for _, c := range items {
		all, ok := bySet[c.setID]
		if !ok {
			continue
		}
		var neighbors []ExpandedChunk
		for _, ec := range all {
			if ec.ChunkIndex == c.chunkIndex {
				continue
			}
			diff := ec.ChunkIndex - c.chunkIndex
			if diff < 0 {
				diff = -diff
			}
			if diff <= k {
				neighbors = append(neighbors, ec)
			}
		}
		c.expandedChunks = neighbors
	}
	return rows.Err()
}

// computeStanceSummary produces a deterministic, fast consensus/conflict/coverage summary over top hits.
func computeStanceSummary(items []*candItem) *StanceSummary {
	if len(items) == 0 {
		return &StanceSummary{Label: "insufficient_evidence", Notes: []string{"no hits available"}}
	}
	negMarkers := []string{
		"deprecated", "replaced by", "no longer", "instead of", "contradicts",
		"false", "incorrect", "not supported", "removed", "however", "actually",
		"reverted", "rolled back", "disagree", "fails to", "does not",
	}
	sources := map[string]bool{}
	var minT, maxT time.Time
	supporting := 0
	conflicting := 0

	for _, c := range items {
		src := c.fields["source"]
		if src == "" {
			src = c.externalID
		}
		sources[src] = true
		if c.occurredAt != nil {
			t := c.occurredAt.UTC()
			if minT.IsZero() || t.Before(minT) {
				minT = t
			}
			if maxT.IsZero() || t.After(maxT) {
				maxT = t
			}
		}
		lower := strings.ToLower(c.text)
		hasConflict := false
		for _, m := range negMarkers {
			if strings.Contains(lower, m) {
				hasConflict = true
				break
			}
		}
		if hasConflict {
			conflicting++
		} else {
			supporting++
		}
	}

	label := "consensus"
	var notes []string
	if len(sources) == 1 && len(items) < 2 {
		label = "single_source"
		notes = append(notes, "only one source matched; corroboration recommended")
	} else if conflicting > 0 && supporting > 0 {
		label = "mixed"
		notes = append(notes, fmt.Sprintf("%d hits contain caveats/reversals alongside %d supporting hits", conflicting, supporting))
	} else if conflicting > 0 && supporting == 0 {
		label = "caveated"
		notes = append(notes, "matched evidence contains deprecation/reversal markers")
	}

	span := ""
	if !minT.IsZero() && !maxT.IsZero() {
		span = fmt.Sprintf("%s..%s", minT.Format("2006-01-02"), maxT.Format("2006-01-02"))
		if maxT.Sub(minT) > 180*24*time.Hour {
			notes = append(notes, "evidence spans >180 days; check most recent version")
		}
	}
	return &StanceSummary{
		Label:            label,
		SupportingCount:  supporting,
		ConflictingCount: conflicting,
		UniqueSources:    len(sources),
		TemporalSpan:     span,
		Notes:            notes,
	}
}
