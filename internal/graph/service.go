package graph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/filter"
)

var (
	ErrBadRequest = errors.New("bad graph request")
	ErrNotFound   = errors.New("graph node not found")
)

const (
	DirectionOut  = "out"
	DirectionIn   = "in"
	DirectionBoth = "both"

	DefaultNeighborsLimit = 50
	MaxNeighborsLimit     = 200
	DefaultPathMaxHops    = 4
	MaxPathMaxHops        = 4
	DefaultPathMaxExpand  = 500
	DefaultSubgraphDepth  = 2
	MaxSubgraphDepth      = 3
	DefaultMaxNodes       = 50
	MaxSubgraphNodes      = 200
	DefaultMaxEdges       = 150
	MaxSubgraphEdges      = 500

	edgePageSize     = 200
	maxEdgeScanTotal = 2000
)

// AuthorizedCollection pairs a readable collection with the caller's mandatory row-level scope filter.
type AuthorizedCollection struct {
	Collection      *db.Collection
	MandatoryFilter *filter.Node
}

// NodeRef uniquely identifies a record node in the cross-collection graph.
type NodeRef struct {
	Collection string `json:"collection" minLength:"1"`
	ExternalID string `json:"external_id" minLength:"1"`
}

// NodeDTO describes an authorized live record node.
type NodeDTO struct {
	Collection string  `json:"collection"`
	ExternalID string  `json:"external_id"`
	Title      *string `json:"title,omitempty"`
	Version    string  `json:"version"`
}

// EdgeDTO describes a directed relationship edge with provenance and evidence.
type EdgeDTO struct {
	SourceCollection string            `json:"source_collection"`
	SourceExternalID string            `json:"source_external_id"`
	TargetCollection string            `json:"target_collection"`
	TargetExternalID string            `json:"target_external_id"`
	Relation         string            `json:"relation"`
	Weight           float64           `json:"weight"`
	Provenance       string            `json:"provenance"`
	Evidence         map[string]string `json:"evidence,omitempty"`
	Direction        string            `json:"direction,omitempty"` // out | in (set by Neighbors)
}

type NeighborsRequest struct {
	Collection  string   `json:"collection" minLength:"1"`
	ExternalID  string   `json:"external_id" minLength:"1"`
	Direction   string   `json:"direction,omitempty" enum:"both,out,in"`
	Relations   []string `json:"relations,omitempty" maxItems:"32"`
	Provenances []string `json:"provenances,omitempty" maxItems:"16"`
	Limit       int      `json:"limit,omitempty" minimum:"1" maximum:"200"`
}

type NeighborsResult struct {
	Seed     NodeDTO             `json:"seed"`
	Nodes    []NodeDTO           `json:"nodes" nullable:"false"`
	Edges    []EdgeDTO           `json:"edges" nullable:"false"`
	Coverage db.SemanticCoverage `json:"coverage"`
}

type PathRequest struct {
	Source      NodeRef  `json:"source"`
	Target      NodeRef  `json:"target"`
	Direction   string   `json:"direction,omitempty" enum:"both,out,in"`
	MaxHops     int      `json:"max_hops,omitempty" minimum:"1" maximum:"4"`
	Relations   []string `json:"relations,omitempty" maxItems:"32"`
	Provenances []string `json:"provenances,omitempty" maxItems:"16"`
}

type PathResult struct {
	Found    bool                `json:"found"`
	Hops     int                 `json:"hops"`
	Nodes    []NodeDTO           `json:"nodes" nullable:"false"`
	Edges    []EdgeDTO           `json:"edges" nullable:"false"`
	Coverage db.SemanticCoverage `json:"coverage"`
}

type SubgraphRequest struct {
	Seeds       []NodeRef `json:"seeds" minItems:"1" maxItems:"20"`
	Direction   string    `json:"direction,omitempty" enum:"both,out,in"`
	Depth       int       `json:"depth,omitempty" minimum:"1" maximum:"3"`
	MaxNodes    int       `json:"max_nodes,omitempty" minimum:"1" maximum:"200"`
	MaxEdges    int       `json:"max_edges,omitempty" minimum:"1" maximum:"500"`
	Relations   []string  `json:"relations,omitempty" maxItems:"32"`
	Provenances []string  `json:"provenances,omitempty" maxItems:"16"`
}

type SubgraphResult struct {
	Nodes     []NodeDTO           `json:"nodes" nullable:"false"`
	Edges     []EdgeDTO           `json:"edges" nullable:"false"`
	Truncated bool                `json:"truncated"`
	Coverage  db.SemanticCoverage `json:"coverage"`
}

// Service provides bounded, permission-aware graph traversal directly over public.record_links.
type Service struct {
	Store *db.Store
}

func NewService(store *db.Store) *Service {
	return &Service{Store: store}
}

type nodeKey struct {
	colID int
	extID string
}

type rawEdge struct {
	srcColID int
	srcExt   string
	dstColID int
	dstExt   string
	rel      string
	weight   float64
	prov     string
	evidence map[string]string
}

type authorizedEdge struct {
	edge  rawEdge
	srcND NodeDTO
	dstND NodeDTO
}

func normalizeDirection(dir string) (string, error) {
	dir = strings.ToLower(strings.TrimSpace(dir))
	if dir == "" {
		return DirectionBoth, nil
	}
	switch dir {
	case DirectionBoth, DirectionOut, DirectionIn:
		return dir, nil
	default:
		return "", fmt.Errorf("%w: invalid direction %q", ErrBadRequest, dir)
	}
}

func resolveByName(authCols map[int]AuthorizedCollection, name string) (AuthorizedCollection, bool) {
	for _, ac := range authCols {
		if ac.Collection != nil && ac.Collection.Name == name {
			return ac, true
		}
	}
	return AuthorizedCollection{}, false
}

// batchAuthorizeNodes returns metadata strictly for live (NOT deleted) nodes that satisfy each
// collection's mandatory row-level scope_filter. Unauthorized or deleted nodes are omitted.
func (s *Service) batchAuthorizeNodes(ctx context.Context, authCols map[int]AuthorizedCollection, keys []nodeKey) (map[nodeKey]NodeDTO, error) {
	out := make(map[nodeKey]NodeDTO, len(keys))
	byCol := make(map[int][]string)
	seen := make(map[nodeKey]struct{}, len(keys))
	for _, k := range keys {
		if _, ok := authCols[k.colID]; !ok {
			continue
		}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		byCol[k.colID] = append(byCol[k.colID], k.extID)
	}
	for colID, extIDs := range byCol {
		ac := authCols[colID]
		compiled, err := filter.CompilePredicateOnly(ac.Collection, ac.MandatoryFilter, "r", "r", 2)
		if err != nil {
			return nil, err
		}
		args := append([]any{extIDs}, compiled.Args...)
		rows, err := s.Store.Pool.Query(ctx, fmt.Sprintf(`
			SELECT r.external_id, r.title, r.version
			FROM %s r
			WHERE r.external_id = ANY($1) AND NOT r.deleted AND %s`,
			ac.Collection.RecordsTable(), compiled.SQL,
		), args...)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var ext string
			var title *string
			var ver int64
			if err := rows.Scan(&ext, &title, &ver); err != nil {
				rows.Close()
				return nil, err
			}
			out[nodeKey{colID: colID, extID: ext}] = NodeDTO{
				Collection: ac.Collection.Name,
				ExternalID: ext,
				Title:      title,
				Version:    strconv.FormatInt(ver, 10),
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// fetchAuthorizedEdges pages through incident edges in deterministic weight-DESC order,
// authorizing BOTH endpoints before admitting an edge toward wantLimit.
// Security invariant: unauthorized edges are discarded completely — they never displace
// visible edges and never leak through Eligible or Excluded counts.
func (s *Service) fetchAuthorizedEdges(
	ctx context.Context,
	authCols map[int]AuthorizedCollection,
	frontier []nodeKey,
	dir string,
	relations, provenances []string,
	wantLimit int,
) (authEdges []authorizedEdge, capped bool, scanLimited bool, err error) {
	allowedColIDs := allowedCollectionIDs(authCols)
	if len(frontier) == 0 || len(allowedColIDs) == 0 || wantLimit <= 0 {
		return nil, false, false, nil
	}
	colArr := make([]int, len(frontier))
	extArr := make([]string, len(frontier))
	for i, k := range frontier {
		colArr[i] = k.colID
		extArr[i] = k.extID
	}

	var conds []string
	baseArgs := []any{allowedColIDs, colArr, extArr}
	nextArg := 4

	var dirParts []string
	if dir == DirectionOut || dir == DirectionBoth {
		dirParts = append(dirParts, "(l.src_collection_id, l.src_external_id) IN (SELECT * FROM unnest($2::int[], $3::text[]))")
	}
	if dir == DirectionIn || dir == DirectionBoth {
		dirParts = append(dirParts, "(l.dst_collection_id, l.dst_external_id) IN (SELECT * FROM unnest($2::int[], $3::text[]))")
	}
	conds = append(conds, "("+strings.Join(dirParts, " OR ")+")")
	conds = append(conds, "l.src_collection_id = ANY($1) AND l.dst_collection_id = ANY($1)")
	if len(relations) > 0 {
		conds = append(conds, fmt.Sprintf("l.relation = ANY($%d)", nextArg))
		baseArgs = append(baseArgs, relations)
		nextArg++
	}
	if len(provenances) > 0 {
		conds = append(conds, fmt.Sprintf("l.provenance = ANY($%d)", nextArg))
		baseArgs = append(baseArgs, provenances)
		nextArg++
	}
	whereClause := strings.Join(conds, " AND ")
	nodeCache := make(map[nodeKey]NodeDTO)
	deniedCache := make(map[nodeKey]bool)

	scanned := 0
	offset := 0
	for {
		pageLim := min(edgePageSize, maxEdgeScanTotal-scanned)
		if pageLim <= 0 {
			scanLimited = true
			capped = true
			break
		}
		args := append(append([]any(nil), baseArgs...), pageLim, offset)
		q := fmt.Sprintf(`
			SELECT l.src_collection_id, l.src_external_id, l.dst_collection_id, l.dst_external_id,
			       l.relation, l.weight, l.provenance, COALESCE(l.evidence, '{}'::jsonb)
			FROM public.record_links l
			WHERE %s
			ORDER BY l.weight DESC, l.src_collection_id, l.src_external_id, l.dst_collection_id, l.dst_external_id, l.relation
			LIMIT $%d OFFSET $%d`,
			whereClause, nextArg, nextArg+1,
		)
		rows, qerr := s.Store.Pool.Query(ctx, q, args...)
		if qerr != nil {
			return nil, false, false, qerr
		}
		page := make([]rawEdge, 0, min(pageLim, 64))
		for rows.Next() {
			var e rawEdge
			var evBytes []byte
			if serr := rows.Scan(&e.srcColID, &e.srcExt, &e.dstColID, &e.dstExt, &e.rel, &e.weight, &e.prov, &evBytes); serr != nil {
				rows.Close()
				return nil, false, false, serr
			}
			if len(evBytes) > 0 && string(evBytes) != "{}" {
				var ev map[string]string
				if jerr := json.Unmarshal(evBytes, &ev); jerr == nil && len(ev) > 0 {
					e.evidence = ev
				}
			}
			page = append(page, e)
		}
		rows.Close()
		if rerr := rows.Err(); rerr != nil {
			return nil, false, false, rerr
		}
		if len(page) == 0 {
			break
		}
		scanned += len(page)
		offset += len(page)

		// Batch-authorize only endpoints not yet resolved in this call's cache.
		var toCheck []nodeKey
		checkSeen := make(map[nodeKey]bool, len(page)*2)
		for _, e := range page {
			for _, k := range []nodeKey{{colID: e.srcColID, extID: e.srcExt}, {colID: e.dstColID, extID: e.dstExt}} {
				if _, ok := nodeCache[k]; ok || deniedCache[k] || checkSeen[k] {
					continue
				}
				checkSeen[k] = true
				toCheck = append(toCheck, k)
			}
		}
		if len(toCheck) > 0 {
			authMap, aerr := s.batchAuthorizeNodes(ctx, authCols, toCheck)
			if aerr != nil {
				return nil, false, false, aerr
			}
			for _, k := range toCheck {
				if nd, ok := authMap[k]; ok {
					nodeCache[k] = nd
				} else {
					deniedCache[k] = true
				}
			}
		}

		for _, e := range page {
			srcK := nodeKey{colID: e.srcColID, extID: e.srcExt}
			dstK := nodeKey{colID: e.dstColID, extID: e.dstExt}
			srcND, okS := nodeCache[srcK]
			dstND, okD := nodeCache[dstK]
			if !okS || !okD {
				continue // silently drop unauthorized edge without leaking its existence
			}
			if len(authEdges) >= wantLimit {
				capped = true
				return authEdges, true, false, nil
			}
			authEdges = append(authEdges, authorizedEdge{edge: e, srcND: srcND, dstND: dstND})
		}

		if len(page) < pageLim {
			break
		}
	}
	return authEdges, capped, scanLimited, nil
}

func allowedCollectionIDs(authCols map[int]AuthorizedCollection) []int {
	ids := make([]int, 0, len(authCols))
	for id := range authCols {
		ids = append(ids, id)
	}
	return ids
}

func toEdgeDTO(authCols map[int]AuthorizedCollection, e rawEdge, dir string) EdgeDTO {
	return EdgeDTO{
		SourceCollection: authCols[e.srcColID].Collection.Name,
		SourceExternalID: e.srcExt,
		TargetCollection: authCols[e.dstColID].Collection.Name,
		TargetExternalID: e.dstExt,
		Relation:         e.rel,
		Weight:           e.weight,
		Provenance:       e.prov,
		Evidence:         e.evidence,
		Direction:        dir,
	}
}

// Neighbors returns direct incoming/outgoing/both edges and authorized neighbor nodes for one seed record.
func (s *Service) Neighbors(ctx context.Context, authCols map[int]AuthorizedCollection, req NeighborsRequest) (*NeighborsResult, error) {
	dir, err := normalizeDirection(req.Direction)
	if err != nil {
		return nil, err
	}
	ac, ok := resolveByName(authCols, req.Collection)
	if !ok {
		return nil, ErrNotFound
	}
	limit := req.Limit
	if limit <= 0 {
		limit = DefaultNeighborsLimit
	}
	if limit > MaxNeighborsLimit {
		limit = MaxNeighborsLimit
	}

	seedKey := nodeKey{colID: ac.Collection.ID, extID: req.ExternalID}
	seedAuth, err := s.batchAuthorizeNodes(ctx, authCols, []nodeKey{seedKey})
	if err != nil {
		return nil, err
	}
	seedNode, ok := seedAuth[seedKey]
	if !ok {
		return nil, ErrNotFound
	}

	authEdges, capped, scanLimited, err := s.fetchAuthorizedEdges(ctx, authCols, []nodeKey{seedKey}, dir, req.Relations, req.Provenances, limit)
	if err != nil {
		return nil, err
	}

	cov := db.SemanticCoverage{
		Eligible:  int64(len(authEdges)),
		Processed: int64(len(authEdges)),
		Limit:     limit,
		Capped:    capped,
	}
	if scanLimited {
		cov.AddDegradedLeg("edge_scan_budget")
	}
	cov.Finalize()

	nodeSeen := make(map[nodeKey]bool)
	nodes := make([]NodeDTO, 0)
	edges := make([]EdgeDTO, 0, len(authEdges))
	for _, ae := range authEdges {
		e := ae.edge
		srcK := nodeKey{colID: e.srcColID, extID: e.srcExt}
		dstK := nodeKey{colID: e.dstColID, extID: e.dstExt}
		var other nodeKey
		var otherND NodeDTO
		var edgeDir string
		if srcK == seedKey {
			other, otherND, edgeDir = dstK, ae.dstND, DirectionOut
		} else {
			other, otherND, edgeDir = srcK, ae.srcND, DirectionIn
		}
		edges = append(edges, toEdgeDTO(authCols, e, edgeDir))
		if !nodeSeen[other] && other != seedKey {
			nodeSeen[other] = true
			nodes = append(nodes, otherND)
		}
	}

	return &NeighborsResult{
		Seed:     seedNode,
		Nodes:    nodes,
		Edges:    edges,
		Coverage: cov,
	}, nil
}

// Path finds the shortest bounded BFS path between Source and Target while enforcing
// collection grants and mandatory row-level scope filters at EVERY hop before limiting or counting.
func (s *Service) Path(ctx context.Context, authCols map[int]AuthorizedCollection, req PathRequest) (*PathResult, error) {
	dir, err := normalizeDirection(req.Direction)
	if err != nil {
		return nil, err
	}
	srcAC, ok := resolveByName(authCols, req.Source.Collection)
	if !ok {
		return nil, ErrNotFound
	}
	dstAC, ok := resolveByName(authCols, req.Target.Collection)
	if !ok {
		return nil, ErrNotFound
	}
	maxHops := req.MaxHops
	if maxHops <= 0 {
		maxHops = DefaultPathMaxHops
	}
	if maxHops > MaxPathMaxHops {
		maxHops = MaxPathMaxHops
	}

	srcKey := nodeKey{colID: srcAC.Collection.ID, extID: req.Source.ExternalID}
	dstKey := nodeKey{colID: dstAC.Collection.ID, extID: req.Target.ExternalID}
	seedAuth, err := s.batchAuthorizeNodes(ctx, authCols, []nodeKey{srcKey, dstKey})
	if err != nil {
		return nil, err
	}
	srcNode, okS := seedAuth[srcKey]
	if !okS {
		return nil, ErrNotFound
	}
	if _, okD := seedAuth[dstKey]; !okD {
		return nil, ErrNotFound
	}

	cov := db.SemanticCoverage{Eligible: 1, Processed: 1, Limit: DefaultPathMaxExpand}
	if srcKey == dstKey {
		cov.Finalize()
		return &PathResult{Found: true, Hops: 0, Nodes: []NodeDTO{srcNode}, Edges: []EdgeDTO{}, Coverage: cov}, nil
	}

	type parentLink struct {
		prev nodeKey
		edge rawEdge
	}
	visited := map[nodeKey]NodeDTO{srcKey: srcNode}
	parent := map[nodeKey]parentLink{}
	frontier := []nodeKey{srcKey}

	found := false
	for hop := 1; hop <= maxHops && len(frontier) > 0 && !found; hop++ {
		authEdges, capped, scanLimited, err := s.fetchAuthorizedEdges(ctx, authCols, frontier, dir, req.Relations, req.Provenances, DefaultPathMaxExpand)
		if err != nil {
			return nil, err
		}
		if capped {
			cov.Capped = true
		}
		if scanLimited {
			cov.AddDegradedLeg("edge_scan_budget")
		}
		frontierSet := make(map[nodeKey]bool, len(frontier))
		for _, f := range frontier {
			frontierSet[f] = true
		}
		var nextFrontier []nodeKey
		for _, ae := range authEdges {
			e := ae.edge
			srcK := nodeKey{colID: e.srcColID, extID: e.srcExt}
			dstK := nodeKey{colID: e.dstColID, extID: e.dstExt}
			var from, to nodeKey
			var toND NodeDTO
			if frontierSet[srcK] && (dir == DirectionOut || dir == DirectionBoth) {
				from, to, toND = srcK, dstK, ae.dstND
			} else if frontierSet[dstK] && (dir == DirectionIn || dir == DirectionBoth) {
				from, to, toND = dstK, srcK, ae.srcND
			} else {
				continue
			}
			if _, seen := visited[to]; seen {
				continue
			}
			if len(visited) >= DefaultPathMaxExpand {
				cov.Capped = true
				continue
			}
			visited[to] = toND
			parent[to] = parentLink{prev: from, edge: e}
			cov.Eligible++
			cov.Processed++
			if to == dstKey {
				found = true
				break
			}
			nextFrontier = append(nextFrontier, to)
		}
		frontier = nextFrontier
	}
	cov.Finalize()

	if !found {
		return &PathResult{Found: false, Hops: 0, Nodes: []NodeDTO{}, Edges: []EdgeDTO{}, Coverage: cov}, nil
	}
	var revNodes []NodeDTO
	var revEdges []EdgeDTO
	cur := dstKey
	for cur != srcKey {
		revNodes = append(revNodes, visited[cur])
		pl := parent[cur]
		revEdges = append(revEdges, toEdgeDTO(authCols, pl.edge, ""))
		cur = pl.prev
	}
	revNodes = append(revNodes, srcNode)
	nodes := make([]NodeDTO, len(revNodes))
	for i := range revNodes {
		nodes[i] = revNodes[len(revNodes)-1-i]
	}
	edges := make([]EdgeDTO, len(revEdges))
	for i := range revEdges {
		edges[i] = revEdges[len(revEdges)-1-i]
	}
	return &PathResult{Found: true, Hops: len(edges), Nodes: nodes, Edges: edges, Coverage: cov}, nil
}

// Subgraph extracts a bounded, per-hop-authorized visualization subgraph expanding from Seeds.
// Unauthorized edges are excluded before limits and coverage counts are computed.
func (s *Service) Subgraph(ctx context.Context, authCols map[int]AuthorizedCollection, req SubgraphRequest) (*SubgraphResult, error) {
	if len(req.Seeds) == 0 || len(req.Seeds) > 20 {
		return nil, fmt.Errorf("%w: seeds must contain 1..20 entries", ErrBadRequest)
	}
	dir, err := normalizeDirection(req.Direction)
	if err != nil {
		return nil, err
	}
	depth := req.Depth
	if depth <= 0 {
		depth = DefaultSubgraphDepth
	}
	if depth > MaxSubgraphDepth {
		depth = MaxSubgraphDepth
	}
	maxNodes := req.MaxNodes
	if maxNodes <= 0 {
		maxNodes = DefaultMaxNodes
	}
	if maxNodes > MaxSubgraphNodes {
		maxNodes = MaxSubgraphNodes
	}
	maxEdges := req.MaxEdges
	if maxEdges <= 0 {
		maxEdges = DefaultMaxEdges
	}
	if maxEdges > MaxSubgraphEdges {
		maxEdges = MaxSubgraphEdges
	}

	seedKeys := make([]nodeKey, 0, len(req.Seeds))
	for _, ref := range req.Seeds {
		if ac, ok := resolveByName(authCols, ref.Collection); ok {
			seedKeys = append(seedKeys, nodeKey{colID: ac.Collection.ID, extID: ref.ExternalID})
		}
	}
	seedAuth, err := s.batchAuthorizeNodes(ctx, authCols, seedKeys)
	if err != nil {
		return nil, err
	}

	nodeMap := make(map[nodeKey]NodeDTO, len(seedAuth))
	var nodes []NodeDTO
	var frontier []nodeKey
	for _, k := range seedKeys {
		nd, ok := seedAuth[k]
		if !ok {
			continue
		}
		if _, dup := nodeMap[k]; dup {
			continue
		}
		if len(nodes) >= maxNodes {
			break
		}
		nodeMap[k] = nd
		nodes = append(nodes, nd)
		frontier = append(frontier, k)
	}
	if len(nodes) == 0 {
		return nil, ErrNotFound
	}

	type edgeKey struct {
		sc int
		se string
		dc int
		de string
		r  string
	}
	edgeSeen := make(map[edgeKey]bool)
	edges := make([]EdgeDTO, 0)
	cov := db.SemanticCoverage{Eligible: int64(len(nodes)), Processed: int64(len(nodes)), Limit: maxNodes}

	for d := 0; d < depth && len(frontier) > 0 && len(edges) < maxEdges; d++ {
		authEdges, capped, scanLimited, err := s.fetchAuthorizedEdges(ctx, authCols, frontier, dir, req.Relations, req.Provenances, maxEdges)
		if err != nil {
			return nil, err
		}
		if capped {
			cov.Capped = true
		}
		if scanLimited {
			cov.AddDegradedLeg("edge_scan_budget")
		}

		var nextFrontier []nodeKey
		for _, ae := range authEdges {
			e := ae.edge
			srcK := nodeKey{colID: e.srcColID, extID: e.srcExt}
			dstK := nodeKey{colID: e.dstColID, extID: e.dstExt}
			ek := edgeKey{sc: e.srcColID, se: e.srcExt, dc: e.dstColID, de: e.dstExt, r: e.rel}
			if edgeSeen[ek] {
				continue
			}
			if len(edges) >= maxEdges {
				cov.Capped = true
				continue
			}
			// Check node budget before admitting endpoints so dropped edges cannot leave disconnected nodes.
			needNodes := 0
			if _, has := nodeMap[srcK]; !has {
				needNodes++
			}
			if _, has := nodeMap[dstK]; !has && dstK != srcK {
				needNodes++
			}
			if len(nodes)+needNodes > maxNodes {
				cov.Capped = true
				continue
			}
			if _, has := nodeMap[srcK]; !has {
				nodeMap[srcK] = ae.srcND
				nodes = append(nodes, ae.srcND)
				nextFrontier = append(nextFrontier, srcK)
				cov.Eligible++
				cov.Processed++
			}
			if _, has := nodeMap[dstK]; !has {
				nodeMap[dstK] = ae.dstND
				nodes = append(nodes, ae.dstND)
				nextFrontier = append(nextFrontier, dstK)
				cov.Eligible++
				cov.Processed++
			}
			edgeSeen[ek] = true
			edges = append(edges, toEdgeDTO(authCols, e, ""))
		}
		frontier = nextFrontier
		if d+1 < depth && len(frontier) > 0 && len(edges) >= maxEdges {
			cov.Capped = true
		}
	}
	cov.Finalize()

	return &SubgraphResult{
		Nodes:     nodes,
		Edges:     edges,
		Truncated: cov.Capped,
		Coverage:  cov,
	}, nil
}
