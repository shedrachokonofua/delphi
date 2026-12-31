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

// fetchIncidentEdges loads edges touching any node in frontier across allowed collection IDs.
func (s *Service) fetchIncidentEdges(ctx context.Context, allowedColIDs []int, frontier []nodeKey, dir string, relations, provenances []string, limit int) ([]rawEdge, bool, error) {
	if len(frontier) == 0 || len(allowedColIDs) == 0 {
		return nil, false, nil
	}
	colArr := make([]int, len(frontier))
	extArr := make([]string, len(frontier))
	for i, k := range frontier {
		colArr[i] = k.colID
		extArr[i] = k.extID
	}

	var conds []string
	args := []any{allowedColIDs, colArr, extArr}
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
		args = append(args, relations)
		nextArg++
	}
	if len(provenances) > 0 {
		conds = append(conds, fmt.Sprintf("l.provenance = ANY($%d)", nextArg))
		args = append(args, provenances)
		nextArg++
	}
	fetchLim := limit + 1
	args = append(args, fetchLim)

	q := fmt.Sprintf(`
		SELECT l.src_collection_id, l.src_external_id, l.dst_collection_id, l.dst_external_id,
		       l.relation, l.weight, l.provenance, COALESCE(l.evidence, '{}'::jsonb)
		FROM public.record_links l
		WHERE %s
		ORDER BY l.weight DESC, l.src_collection_id, l.src_external_id, l.dst_collection_id, l.dst_external_id, l.relation
		LIMIT $%d`,
		strings.Join(conds, " AND "), nextArg,
	)

	rows, err := s.Store.Pool.Query(ctx, q, args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()

	var edges []rawEdge
	for rows.Next() {
		var e rawEdge
		var evBytes []byte
		if err := rows.Scan(&e.srcColID, &e.srcExt, &e.dstColID, &e.dstExt, &e.rel, &e.weight, &e.prov, &evBytes); err != nil {
			return nil, false, err
		}
		if len(evBytes) > 0 && string(evBytes) != "{}" {
			var ev map[string]string
			if err := json.Unmarshal(evBytes, &ev); err == nil && len(ev) > 0 {
				e.evidence = ev
			}
		}
		edges = append(edges, e)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	capped := false
	if len(edges) > limit {
		edges = edges[:limit]
		capped = true
	}
	return edges, capped, nil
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

	// Over-fetch slightly so unauthorized targets don't prematurely hide authorized ones? Better: fetch up to limit*2 capped at 400.
	fetchCap := min(limit*2, 400)
	rawEdges, dbCapped, err := s.fetchIncidentEdges(ctx, allowedCollectionIDs(authCols), []nodeKey{seedKey}, dir, req.Relations, req.Provenances, fetchCap)
	if err != nil {
		return nil, err
	}

	candKeys := make([]nodeKey, 0, len(rawEdges))
	for _, e := range rawEdges {
		if e.srcColID == seedKey.colID && e.srcExt == seedKey.extID {
			candKeys = append(candKeys, nodeKey{colID: e.dstColID, extID: e.dstExt})
		}
		if e.dstColID == seedKey.colID && e.dstExt == seedKey.extID {
			candKeys = append(candKeys, nodeKey{colID: e.srcColID, extID: e.srcExt})
		}
	}
	authNodes, err := s.batchAuthorizeNodes(ctx, authCols, candKeys)
	if err != nil {
		return nil, err
	}

	cov := db.SemanticCoverage{
		Eligible: int64(len(rawEdges)),
		Limit:    limit,
		Capped:   dbCapped,
	}
	nodeSeen := make(map[nodeKey]bool)
	nodes := make([]NodeDTO, 0)
	edges := make([]EdgeDTO, 0)

	for _, e := range rawEdges {
		srcK := nodeKey{colID: e.srcColID, extID: e.srcExt}
		dstK := nodeKey{colID: e.dstColID, extID: e.dstExt}
		var other nodeKey
		var edgeDir string
		if srcK == seedKey {
			other = dstK
			edgeDir = DirectionOut
		} else {
			other = srcK
			edgeDir = DirectionIn
		}
		nd, ok := authNodes[other]
		if !ok {
			cov.Excluded++
			continue
		}
		if len(edges) >= limit {
			cov.Capped = true
			continue
		}
		edges = append(edges, toEdgeDTO(authCols, e, edgeDir))
		if !nodeSeen[other] && other != seedKey {
			nodeSeen[other] = true
			nodes = append(nodes, nd)
		}
	}
	cov.Processed = int64(len(edges))
	cov.Finalize()

	return &NeighborsResult{
		Seed:     seedNode,
		Nodes:    nodes,
		Edges:    edges,
		Coverage: cov,
	}, nil
}

// Path finds the shortest bounded BFS path between Source and Target while enforcing
// collection grants and mandatory row-level scope filters at EVERY hop (preventing inference
// via unauthorized intermediary nodes).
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
	allowedIDs := allowedCollectionIDs(authCols)

	found := false
	for hop := 1; hop <= maxHops && len(frontier) > 0 && !found; hop++ {
		rawEdges, dbCapped, err := s.fetchIncidentEdges(ctx, allowedIDs, frontier, dir, req.Relations, req.Provenances, DefaultPathMaxExpand)
		if err != nil {
			return nil, err
		}
		if dbCapped {
			cov.Capped = true
		}
		cov.Eligible += int64(len(rawEdges))

		// Gather unvisited candidate next-hop nodes and authorize them BEFORE traversing.
		nextCands := make([]nodeKey, 0, len(rawEdges))
		frontierSet := make(map[nodeKey]bool, len(frontier))
		for _, f := range frontier {
			frontierSet[f] = true
		}
		for _, e := range rawEdges {
			srcK := nodeKey{colID: e.srcColID, extID: e.srcExt}
			dstK := nodeKey{colID: e.dstColID, extID: e.dstExt}
			if frontierSet[srcK] {
				if _, seen := visited[dstK]; !seen {
					nextCands = append(nextCands, dstK)
				}
			}
			if frontierSet[dstK] && (dir == DirectionIn || dir == DirectionBoth) {
				if _, seen := visited[srcK]; !seen {
					nextCands = append(nextCands, srcK)
				}
			}
		}
		authNext, err := s.batchAuthorizeNodes(ctx, authCols, nextCands)
		if err != nil {
			return nil, err
		}

		var nextFrontier []nodeKey
		for _, e := range rawEdges {
			srcK := nodeKey{colID: e.srcColID, extID: e.srcExt}
			dstK := nodeKey{colID: e.dstColID, extID: e.dstExt}
			var from, to nodeKey
			if frontierSet[srcK] && (dir == DirectionOut || dir == DirectionBoth) {
				from, to = srcK, dstK
			} else if frontierSet[dstK] && (dir == DirectionIn || dir == DirectionBoth) {
				from, to = dstK, srcK
			} else {
				continue
			}
			if _, seen := visited[to]; seen {
				continue
			}
			nd, ok := authNext[to]
			if !ok {
				cov.Excluded++
				continue
			}
			if len(visited) >= DefaultPathMaxExpand {
				cov.Capped = true
				continue
			}
			visited[to] = nd
			parent[to] = parentLink{prev: from, edge: e}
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
	allowedIDs := allowedCollectionIDs(authCols)

	for d := 0; d < depth && len(frontier) > 0 && len(edges) < maxEdges; d++ {
		rawEdges, dbCapped, err := s.fetchIncidentEdges(ctx, allowedIDs, frontier, dir, req.Relations, req.Provenances, maxEdges*2)
		if err != nil {
			return nil, err
		}
		if dbCapped {
			cov.Capped = true
		}
		var candKeys []nodeKey
		for _, e := range rawEdges {
			candKeys = append(candKeys, nodeKey{colID: e.srcColID, extID: e.srcExt}, nodeKey{colID: e.dstColID, extID: e.dstExt})
		}
		authNodes, err := s.batchAuthorizeNodes(ctx, authCols, candKeys)
		if err != nil {
			return nil, err
		}

		var nextFrontier []nodeKey
		for _, e := range rawEdges {
			srcK := nodeKey{colID: e.srcColID, extID: e.srcExt}
			dstK := nodeKey{colID: e.dstColID, extID: e.dstExt}
			srcND, okS := authNodes[srcK]
			dstND, okD := authNodes[dstK]
			if !okS || !okD {
				cov.Excluded++
				continue
			}
			ek := edgeKey{sc: e.srcColID, se: e.srcExt, dc: e.dstColID, de: e.dstExt, r: e.rel}
			if edgeSeen[ek] {
				continue
			}
			// Admit new endpoint nodes only if within maxNodes budget.
			if _, has := nodeMap[srcK]; !has {
				if len(nodes) >= maxNodes {
					cov.Capped = true
					continue
				}
				nodeMap[srcK] = srcND
				nodes = append(nodes, srcND)
				nextFrontier = append(nextFrontier, srcK)
				cov.Eligible++
				cov.Processed++
			}
			if _, has := nodeMap[dstK]; !has {
				if len(nodes) >= maxNodes {
					cov.Capped = true
					continue
				}
				nodeMap[dstK] = dstND
				nodes = append(nodes, dstND)
				nextFrontier = append(nextFrontier, dstK)
				cov.Eligible++
				cov.Processed++
			}
			if len(edges) >= maxEdges {
				cov.Capped = true
				continue
			}
			edgeSeen[ek] = true
			edges = append(edges, toEdgeDTO(authCols, e, ""))
		}
		frontier = nextFrontier
	}
	cov.Finalize()

	return &SubgraphResult{
		Nodes:     nodes,
		Edges:     edges,
		Truncated: cov.Capped,
		Coverage:  cov,
	}, nil
}
