package graph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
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
			WHERE r.collection_id = %d AND r.external_id = ANY($1) AND NOT r.deleted AND %s`,
			ac.Collection.RecordsTable(), colID, compiled.SQL,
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

// fetchAuthorizedEdges pushes BOTH endpoint authorization predicates directly into PostgreSQL
// BEFORE ORDER BY ... LIMIT wantLimit+1.
// Guarantees: 1 single SQL roundtrip per hop, zero scan-budget exhaustion from hidden edges,
// zero existence/count leaks, and optimal index-assisted execution.
func (s *Service) fetchAuthorizedEdges(
	ctx context.Context,
	authCols map[int]AuthorizedCollection,
	frontier []nodeKey,
	dir string,
	relations, provenances []string,
	wantLimit int,
) (authEdges []authorizedEdge, capped bool, err error) {
	if len(frontier) == 0 || len(authCols) == 0 || wantLimit <= 0 {
		return nil, false, nil
	}

	colIDs := make([]int, 0, len(authCols))
	for id := range authCols {
		colIDs = append(colIDs, id)
	}
	sort.Ints(colIDs)

	colArr := make([]int, len(frontier))
	extArr := make([]string, len(frontier))
	for i, k := range frontier {
		colArr[i] = k.colID
		extArr[i] = k.extID
	}

	args := []any{colArr, extArr, colIDs}
	nextArg := 4

	// Compile each readable collection's MandatoryFilter once and reuse its $N placeholders in
	// inline EXISTS checks for both src and dst endpoints.
	srcCheckParts := make([]string, 0, len(colIDs))
	dstCheckParts := make([]string, 0, len(colIDs))
	nodeUnionParts := make([]string, 0, len(colIDs))
	for _, id := range colIDs {
		ac := authCols[id]
		compiled, cerr := filter.CompilePredicateOnly(ac.Collection, ac.MandatoryFilter, "r", "r", nextArg)
		if cerr != nil {
			return nil, false, cerr
		}
		args = append(args, compiled.Args...)
		nextArg += len(compiled.Args)
		srcCheckParts = append(srcCheckParts, fmt.Sprintf(
			`(l.src_collection_id = %d AND EXISTS (SELECT 1 FROM %s r WHERE r.collection_id = %d AND r.external_id = l.src_external_id AND NOT r.deleted AND (%s)))`,
			id, ac.Collection.RecordsTable(), id, compiled.SQL,
		))
		dstCheckParts = append(dstCheckParts, fmt.Sprintf(
			`(l.dst_collection_id = %d AND EXISTS (SELECT 1 FROM %s r WHERE r.collection_id = %d AND r.external_id = l.dst_external_id AND NOT r.deleted AND (%s)))`,
			id, ac.Collection.RecordsTable(), id, compiled.SQL,
		))
		nodeUnionParts = append(nodeUnionParts, fmt.Sprintf(
			`SELECT %d AS col_id, r.external_id, r.title, r.version FROM needed_nodes n JOIN %s r ON n.col_id = %d AND r.collection_id = %d AND r.external_id = n.ext_id AND NOT r.deleted AND (%s)`,
			id, ac.Collection.RecordsTable(), id, id, compiled.SQL,
		))
	}
	srcAuthExpr := "(" + strings.Join(srcCheckParts, " OR ") + ")"
	dstAuthExpr := "(" + strings.Join(dstCheckParts, " OR ") + ")"

	var extraConds []string
	if len(relations) > 0 {
		extraConds = append(extraConds, fmt.Sprintf("l.relation = ANY($%d)", nextArg))
		args = append(args, relations)
		nextArg++
	}
	if len(provenances) > 0 {
		extraConds = append(extraConds, fmt.Sprintf("l.provenance = ANY($%d)", nextArg))
		args = append(args, provenances)
		nextArg++
	}
	extraWhere := ""
	if len(extraConds) > 0 {
		extraWhere = " AND " + strings.Join(extraConds, " AND ")
	}
	limitParam := fmt.Sprintf("$%d", nextArg)
	args = append(args, wantLimit+1)

	// Per-direction top-K using record_links_{src,dst}_weight_idx: PostgreSQL walks weight DESC
	// index order, checks endpoint authz inline (preserving zero starvation from hidden edges),
	// stops at limit+1 authorized rows per direction, dedupes self-loops, re-limits, and fetches
	// evidence JSONB + node titles/versions strictly for the final winning edges.
	var topBranches []string
	if dir == DirectionOut || dir == DirectionBoth {
		topBranches = append(topBranches, fmt.Sprintf(`
			SELECT e.src_collection_id, e.src_external_id, e.dst_collection_id, e.dst_external_id, e.relation, e.weight
			FROM f
			CROSS JOIN LATERAL (
				SELECT l.src_collection_id, l.src_external_id, l.dst_collection_id, l.dst_external_id, l.relation, l.weight
				FROM public.record_links l
				WHERE l.src_collection_id = f.cid AND l.src_external_id = f.eid
				  AND l.dst_collection_id = ANY($3::int[])%s
				  AND %s AND %s
				ORDER BY l.weight DESC, l.dst_collection_id ASC, l.dst_external_id ASC, l.relation ASC
				LIMIT %s
			) e`, extraWhere, srcAuthExpr, dstAuthExpr, limitParam))
	}
	if dir == DirectionIn || dir == DirectionBoth {
		topBranches = append(topBranches, fmt.Sprintf(`
			SELECT e.src_collection_id, e.src_external_id, e.dst_collection_id, e.dst_external_id, e.relation, e.weight
			FROM f
			CROSS JOIN LATERAL (
				SELECT l.src_collection_id, l.src_external_id, l.dst_collection_id, l.dst_external_id, l.relation, l.weight
				FROM public.record_links l
				WHERE l.dst_collection_id = f.cid AND l.dst_external_id = f.eid
				  AND l.src_collection_id = ANY($3::int[])%s
				  AND %s AND %s
				ORDER BY l.weight DESC, l.src_collection_id ASC, l.src_external_id ASC, l.relation ASC
				LIMIT %s
			) e`, extraWhere, srcAuthExpr, dstAuthExpr, limitParam))
	}

	q := fmt.Sprintf(`
		WITH f AS (
			SELECT * FROM unnest($1::int[], $2::text[]) AS t(cid, eid)
		),
		candidates AS (
			%s
		),
		top_edges AS MATERIALIZED (
			SELECT src_collection_id, src_external_id, dst_collection_id, dst_external_id, relation, weight
			FROM candidates
			ORDER BY weight DESC, src_collection_id ASC, src_external_id ASC, dst_collection_id ASC, dst_external_id ASC, relation ASC
			LIMIT %s
		),
		needed_nodes AS (
			SELECT src_collection_id AS col_id, src_external_id AS ext_id FROM top_edges
			UNION
			SELECT dst_collection_id AS col_id, dst_external_id AS ext_id FROM top_edges
		),
		auth_nodes AS MATERIALIZED (
			%s
		)
		SELECT t.src_collection_id, t.src_external_id, s.title, s.version,
		       t.dst_collection_id, t.dst_external_id, d.title, d.version,
		       t.relation, l.weight, l.provenance, COALESCE(l.evidence, '{}'::jsonb) AS evidence
		FROM top_edges t
		JOIN public.record_links l
		  ON l.src_collection_id = t.src_collection_id AND l.src_external_id = t.src_external_id
		 AND l.dst_collection_id = t.dst_collection_id AND l.dst_external_id = t.dst_external_id
		 AND l.relation = t.relation
		JOIN auth_nodes s ON s.col_id = t.src_collection_id AND s.external_id = t.src_external_id
		JOIN auth_nodes d ON d.col_id = t.dst_collection_id AND d.external_id = t.dst_external_id
		ORDER BY l.weight DESC, t.src_collection_id ASC, t.src_external_id ASC, t.dst_collection_id ASC, t.dst_external_id ASC, t.relation ASC`,
		strings.Join(topBranches, "\n\t\t\tUNION\n"),
		limitParam,
		strings.Join(nodeUnionParts, "\n\t\t\tUNION ALL\n"),
	)

	rows, qerr := s.Store.Pool.Query(ctx, q, args...)
	if qerr != nil {
		return nil, false, qerr
	}
	defer rows.Close()

	for rows.Next() {
		var e rawEdge
		var srcTitle, dstTitle *string
		var srcVer, dstVer int64
		var evBytes []byte
		if serr := rows.Scan(
			&e.srcColID, &e.srcExt, &srcTitle, &srcVer,
			&e.dstColID, &e.dstExt, &dstTitle, &dstVer,
			&e.rel, &e.weight, &e.prov, &evBytes,
		); serr != nil {
			return nil, false, serr
		}
		if len(evBytes) > 0 && string(evBytes) != "{}" {
			var ev map[string]string
			if jerr := json.Unmarshal(evBytes, &ev); jerr == nil && len(ev) > 0 {
				e.evidence = ev
			}
		}
		authEdges = append(authEdges, authorizedEdge{
			edge: e,
			srcND: NodeDTO{
				Collection: authCols[e.srcColID].Collection.Name,
				ExternalID: e.srcExt,
				Title:      srcTitle,
				Version:    strconv.FormatInt(srcVer, 10),
			},
			dstND: NodeDTO{
				Collection: authCols[e.dstColID].Collection.Name,
				ExternalID: e.dstExt,
				Title:      dstTitle,
				Version:    strconv.FormatInt(dstVer, 10),
			},
		})
	}
	if rerr := rows.Err(); rerr != nil {
		return nil, false, rerr
	}
	if len(authEdges) > wantLimit {
		capped = true
		authEdges = authEdges[:wantLimit]
	}
	return authEdges, capped, nil
}

// probeDirectEdge checks strictly for authorized direct edges between frontier and target
// without being masked by the top-K weight cap during BFS expansion.
// Precondition: every key in frontier and target has already passed batchAuthorizeNodes.
func (s *Service) probeDirectEdge(
	ctx context.Context,
	authCols map[int]AuthorizedCollection,
	frontier []nodeKey,
	target nodeKey,
	dir string,
	relations, provenances []string,
) (*authorizedEdge, error) {
	if len(frontier) == 0 {
		return nil, nil
	}
	colArr := make([]int, len(frontier))
	extArr := make([]string, len(frontier))
	for i, k := range frontier {
		colArr[i] = k.colID
		extArr[i] = k.extID
	}
	args := []any{colArr, extArr, target.colID, target.extID}
	nextArg := 5
	var extraConds []string
	if len(relations) > 0 {
		extraConds = append(extraConds, fmt.Sprintf("l.relation = ANY($%d)", nextArg))
		args = append(args, relations)
		nextArg++
	}
	if len(provenances) > 0 {
		extraConds = append(extraConds, fmt.Sprintf("l.provenance = ANY($%d)", nextArg))
		args = append(args, provenances)
		nextArg++
	}
	extra := ""
	if len(extraConds) > 0 {
		extra = " AND " + strings.Join(extraConds, " AND ")
	}
	var branches []string
	if dir == DirectionOut || dir == DirectionBoth {
		branches = append(branches, fmt.Sprintf(`
			SELECT l.src_collection_id, l.src_external_id,
			       l.dst_collection_id, l.dst_external_id,
			       l.relation, l.weight, l.provenance, COALESCE(l.evidence, '{}'::jsonb) AS evidence
			FROM f
			JOIN public.record_links l
			  ON l.src_collection_id = f.cid AND l.src_external_id = f.eid
			 AND l.dst_collection_id = $3 AND l.dst_external_id = $4%s`, extra))
	}
	if dir == DirectionIn || dir == DirectionBoth {
		branches = append(branches, fmt.Sprintf(`
			SELECT l.src_collection_id, l.src_external_id,
			       l.dst_collection_id, l.dst_external_id,
			       l.relation, l.weight, l.provenance, COALESCE(l.evidence, '{}'::jsonb) AS evidence
			FROM f
			JOIN public.record_links l
			  ON l.dst_collection_id = f.cid AND l.dst_external_id = f.eid
			 AND l.src_collection_id = $3 AND l.src_external_id = $4%s`, extra))
	}
	q := fmt.Sprintf(`
		WITH f AS (
			SELECT * FROM unnest($1::int[], $2::text[]) AS t(cid, eid)
		),
		direct AS (
			%s
		)
		SELECT src_collection_id, src_external_id, dst_collection_id, dst_external_id,
		       relation, weight, provenance, evidence
		FROM direct
		ORDER BY weight DESC, src_collection_id, src_external_id, dst_collection_id, dst_external_id, relation
		LIMIT 1`, strings.Join(branches, "\n\t\tUNION\n"))
	var e rawEdge
	var evBytes []byte
	err := s.Store.Pool.QueryRow(ctx, q, args...).Scan(
		&e.srcColID, &e.srcExt, &e.dstColID, &e.dstExt,
		&e.rel, &e.weight, &e.prov, &evBytes,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	if len(evBytes) > 0 && string(evBytes) != "{}" {
		var ev map[string]string
		if jerr := json.Unmarshal(evBytes, &ev); jerr == nil && len(ev) > 0 {
			e.evidence = ev
		}
	}
	return &authorizedEdge{edge: e}, nil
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

	authEdges, capped, err := s.fetchAuthorizedEdges(ctx, authCols, []nodeKey{seedKey}, dir, req.Relations, req.Provenances, limit)
	if err != nil {
		return nil, err
	}

	cov := db.SemanticCoverage{
		Eligible:  int64(len(authEdges)),
		Processed: int64(len(authEdges)),
		Limit:     limit,
		Capped:    capped,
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
		if srcK == seedKey && !(dstK == seedKey && dir == DirectionIn) {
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
// collection grants and mandatory row-level scope filters inside SQL before limiting or counting.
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
		// Probe direct frontier <-> target edges first so a low-weight direct edge from a high-degree hub
		// is never dropped by the top-500 weight cap during BFS expansion.
		if direct, derr := s.probeDirectEdge(ctx, authCols, frontier, dstKey, dir, req.Relations, req.Provenances); derr != nil {
			return nil, derr
		} else if direct != nil {
			e := direct.edge
			srcK := nodeKey{colID: e.srcColID, extID: e.srcExt}
			dstK := nodeKey{colID: e.dstColID, extID: e.dstExt}
			from := srcK
			if dstK != dstKey {
				from = dstK
			}
			visited[dstKey] = seedAuth[dstKey]
			parent[dstKey] = parentLink{prev: from, edge: e}
			cov.Eligible++
			cov.Processed++
			found = true
			break
		}
		authEdges, capped, err := s.fetchAuthorizedEdges(ctx, authCols, frontier, dir, req.Relations, req.Provenances, DefaultPathMaxExpand)
		if err != nil {
			return nil, err
		}
		if capped {
			cov.Capped = true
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

// Subgraph extracts a bounded, SQL-authorized visualization subgraph expanding from Seeds.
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
		authEdges, capped, err := s.fetchAuthorizedEdges(ctx, authCols, frontier, dir, req.Relations, req.Provenances, maxEdges)
		if err != nil {
			return nil, err
		}
		if capped {
			cov.Capped = true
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
