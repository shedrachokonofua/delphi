package delphimcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/fuzzy"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/media"
	"github.com/shedrachokonofua/delphi/internal/rank"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/sqlquery"
)

// Extras supplies optional platform services to the MCP handler without breaking existing callers.
type Extras struct {
	SQL  *sqlquery.Executor
	Rank *rank.Engine
}

// NewHandler creates the read-only Streamable HTTP MCP handler registered at /mcp.
// Never exposes write or admin tools to agents; enforces per-caller OIDC collection grants
// and row-level scope_filter predicates on every tool.
func NewHandler(store *db.Store, authz *auth.Authorizer, ing *ingest.Service, eng *search.Engine, ctxAsm *contextasm.Assembler, optSQL ...*sqlquery.Executor) http.Handler {
	var ext Extras
	if len(optSQL) > 0 && optSQL[0] != nil {
		ext.SQL = optSQL[0]
	}
	return NewHandlerWithExtras(store, authz, ing, eng, ctxAsm, ext)
}

// NewHandlerWithExtras creates the MCP handler wired with optional SQL and platform engines.
func NewHandlerWithExtras(store *db.Store, authz *auth.Authorizer, ing *ingest.Service, eng *search.Engine, ctxAsm *contextasm.Assembler, ext Extras) http.Handler {
	sqlExec := ext.SQL
	if sqlExec == nil {
		sqlExec = sqlquery.NewExecutor(store, eng)
	}
	rankEng := ext.Rank

	resolveRead := func(ctx context.Context, col *db.Collection) (*auth.AccessDecision, error) {
		if authz == nil {
			return &auth.AccessDecision{MaxEgressAllowed: true}, nil
		}
		return authz.ResolveCollectionAccess(ctx, col, "read")
	}

	listReadable := func(ctx context.Context) ([]sqlquery.AuthorizedCollection, error) {
		if store == nil {
			return nil, fmt.Errorf("database store not configured")
		}
		cols, err := store.ListCollections(ctx)
		if err != nil {
			return nil, err
		}
		out := make([]sqlquery.AuthorizedCollection, 0, len(cols))
		for i := range cols {
			colCopy := cols[i]
			dec, err := resolveRead(ctx, &colCopy)
			if err != nil {
				continue
			}
			out = append(out, sqlquery.AuthorizedCollection{
				Collection:      &colCopy,
				MandatoryFilter: dec.MandatoryFilter,
				ScopeHash:       dec.ScopeHash,
			})
		}
		return out, nil
	}

	srv := mcp.NewServer(&mcp.Implementation{
		Name:    "delphi",
		Version: "0.1.0",
	}, nil)
	srv.AddReceivingMiddleware(traceTools)

	type listInput struct{}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "list_collections",
		Description: "List Delphi search collections the caller is authorized to read, with field schemas, profiles, and write watermarks.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, _ listInput) (*mcp.CallToolResult, any, error) {
		readable, err := listReadable(ctx)
		if err != nil {
			return nil, nil, err
		}
		type item struct {
			Name        string                 `json:"name"`
			Description string                 `json:"description"`
			Profiles    []string               `json:"profiles"`
			Fields      map[string]db.FieldDef `json:"field_schema"`
			WriteSeq    int64                  `json:"write_seq"`
		}
		out := make([]item, 0, len(readable))
		for _, ac := range readable {
			c := ac.Collection
			var profs []string
			for k := range c.Profiles {
				profs = append(profs, k)
			}
			out = append(out, item{Name: c.Name, Description: c.Description, Profiles: profs, Fields: c.FieldSchema, WriteSeq: c.WriteSeq})
		}
		b, _ := json.MarshalIndent(out, "", "  ")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
		}, nil, nil
	})

	recordContextOpen := func(ctx context.Context, colID int, searchID, externalID string) {
		if store == nil || store.Pool == nil || searchID == "" || externalID == "" {
			return
		}
		iss, sub := "mcp", "agent"
		if p, ok := auth.PrincipalFromContext(ctx); ok {
			iss, sub = p.Issuer, p.Subject
		}
		iid := fmt.Sprintf("mcp-ctx:%s:%s", searchID, externalID)
		_, _ = store.Pool.Exec(ctx, `
			INSERT INTO feedback_events (
				interaction_id, search_id, collection_id, record_external_id, issuer, subject,
				dimension, action, polarity, weight, metadata
			) VALUES ($1, $2, $3, $4, $5, $6, 'relevance', 'context_open', 0, 0.5, '{"source":"mcp"}'::jsonb)
			ON CONFLICT (interaction_id) DO NOTHING`,
			iid, searchID, colID, externalID, iss, sub,
		)
	}

	type mcpFieldFilter struct {
		Field         string  `json:"field" jsonschema:"Target metadata field name (e.g. sender_aliases)."`
		Op            string  `json:"op,omitempty" jsonschema:"Match operator: fuzzy (default), exact, prefix, or substring."`
		Value         string  `json:"value" jsonschema:"Value or alias to match."`
		Threshold     float64 `json:"threshold,omitempty" jsonschema:"Optional pg_trgm similarity threshold (0.05..1.0)."`
		MatchMode     string  `json:"match_mode,omitempty" jsonschema:"Optional match strategy: auto, exact, prefix, substring, or trigram."`
		MaxCandidates int     `json:"max_candidates,omitempty" jsonschema:"Bounded candidate cap (default 500)."`
	}
	type searchInput struct {
		Collection      string           `json:"collection,omitempty" jsonschema:"Single target collection name (e.g. orion.notes)."`
		Collections     []string         `json:"collections,omitempty" jsonschema:"Multiple collections for federated search (e.g. [notes, docs])."`
		Query           string           `json:"query,omitempty" jsonschema:"Search query text (supports \"exact phrases\", a NEAR/5 b, CamelCase/snake_case). Optional when filters are provided."`
		Profile         string           `json:"profile,omitempty" jsonschema:"Named query profile (defaults to default)."`
		Filter          string           `json:"filter,omitempty" jsonschema:"Optional filter expression string (supports derived.* predicates)."`
		Filters         []mcpFieldFilter `json:"filters,omitempty" jsonschema:"Mandatory field-scoped fuzzy/exact/prefix/substring filters evaluated independently of ranking."`
		Modalities      []string         `json:"modalities,omitempty" jsonschema:"Optional modality filter (text, image, pdf_page, audio_segment, video_segment)."`
		Limit           int      `json:"limit,omitempty" jsonschema:"Max hits to return (default 10, max 25)."`
		GraphHops       int      `json:"graph_hops,omitempty" jsonschema:"Optional associative graph hops (0-2)."`
		CrossCollection bool     `json:"cross_collection,omitempty" jsonschema:"Traverse authorized record_links across collections when graph_hops > 0."`
		ExpandNeighbors int      `json:"expand_neighbors,omitempty" jsonschema:"Inline ±k neighboring chunks around each hit (0-3)."`
		MMRDiversity    float64  `json:"mmr_diversity,omitempty" jsonschema:"Maximal Marginal Relevance diversity (0.0-1.0)."`
		MaxPerSource    int      `json:"max_per_source,omitempty" jsonschema:"Max hits per source/record."`
		TypoTolerance   bool     `json:"typo_tolerance,omitempty" jsonschema:"Enable pg_trgm typo-tolerant fallback."`
		Prefix          bool     `json:"prefix,omitempty" jsonschema:"Enable prefix/autocomplete matching."`
		Stance          bool     `json:"stance,omitempty" jsonschema:"Compute lightweight consensus/conflict stance summary over top hits."`
		IncludeMedia    bool     `json:"include_media,omitempty" jsonschema:"Return scoped thumbnail ImageContent / ResourceLink blocks for visual hits."`
	}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "search",
		Description: "Search one or multiple authorized Delphi collections using hybrid BM25 + multimodal semantic retrieval + optional cross-collection graph boost, MMR diversity, inline neighbor expansion, and stance summary.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in searchInput) (*mcp.CallToolResult, any, error) {
		lim := in.Limit
		if lim <= 0 {
			lim = 10
		}
		if lim > 25 {
			lim = 25
		}

		// Federated multi-collection mode when Collections has >=2 entries
		if len(in.Collections) > 1 {
			var targets []search.FederatedTarget
			for _, cname := range in.Collections {
				col, err := store.GetCollection(ctx, cname)
				if err != nil {
					return nil, nil, fmt.Errorf("collection %q: %w", cname, err)
				}
				dec, err := resolveRead(ctx, col)
				if err != nil {
					return nil, nil, err
				}
				var flt *string
				if in.Filter != "" {
					f := in.Filter
					flt = &f
				}
				targets = append(targets, search.FederatedTarget{
					Collection:      col,
					Profile:         in.Profile,
					Reserve:         25,
					FilterExpr:      flt,
					MandatoryFilter: dec.MandatoryFilter,
					ScopeHash:       dec.ScopeHash,
				})
			}
			resp, err := eng.SearchFederated(ctx, search.FederatedRequest{
				Query:            in.Query,
				Targets:          targets,
				Limit:            lim,
				MaxPerCollection: max(5, lim/2),
				View:             "compact",
				PartialFailure:   "allow",
			})
			if err != nil {
				return nil, nil, err
			}
			b, _ := json.MarshalIndent(resp, "", "  ")
			return &mcp.CallToolResult{
				Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
			}, nil, nil
		}

		colName := in.Collection
		if colName == "" && len(in.Collections) == 1 {
			colName = in.Collections[0]
		}
		col, err := store.GetCollection(ctx, colName)
		if err != nil {
			return nil, nil, fmt.Errorf("collection %q: %w", colName, err)
		}
		dec, err := resolveRead(ctx, col)
		if err != nil {
			return nil, nil, err
		}
		q := in.Query
		sreq := search.Request{
			Profile:         in.Profile,
			Modalities:      in.Modalities,
			IncludeMedia:    in.IncludeMedia,
			Limit:           lim,
			View:            "compact",
			MandatoryFilter: dec.MandatoryFilter,
			ScopeHash:       dec.ScopeHash,
			ExpandNeighbors: in.ExpandNeighbors,
			MMRDiversity:    in.MMRDiversity,
			MaxPerSource:    in.MaxPerSource,
			TypoTolerance:   in.TypoTolerance,
			Prefix:          in.Prefix,
			Stance:          in.Stance,
		}
		if p, ok := auth.PrincipalFromContext(ctx); ok {
			sreq.CallerIssuer = p.Issuer
			sreq.CallerSubject = p.Subject
		}
		if q != "" {
			sreq.Query = &q
		}
		for _, ff := range in.Filters {
			sreq.Filters = append(sreq.Filters, search.FieldFilter{
				Field:         ff.Field,
				Op:            ff.Op,
				Value:         ff.Value,
				Threshold:     ff.Threshold,
				MatchMode:     ff.MatchMode,
				MaxCandidates: ff.MaxCandidates,
			})
		}
		if in.Filter != "" {
			f := in.Filter
			sreq.FilterExpr = &f
		}
		if in.GraphHops > 0 {
			sreq.Graph = &search.GraphSpec{
				Hops:            min(2, in.GraphHops),
				CrossCollection: in.CrossCollection,
			}
			if in.CrossCollection {
				if readable, lerr := listReadable(ctx); lerr == nil {
					authMap := make(map[int]search.AuthorizedCollection, len(readable))
					for _, ac := range readable {
						authMap[ac.Collection.ID] = search.AuthorizedCollection{
							Collection:      ac.Collection,
							MandatoryFilter: ac.MandatoryFilter,
						}
					}
					sreq.AuthorizedCollections = authMap
				}
			}
		}
		resp, err := eng.Search(ctx, col, sreq)
		if err != nil {
			return nil, nil, err
		}
		b, _ := json.MarshalIndent(resp, "", "  ")
		contents := []mcp.Content{&mcp.TextContent{Text: string(b)}}
		if in.IncludeMedia {
			attached := 0
			for _, h := range resp.Hits {
				if h.MediaURI == nil || *h.MediaURI == "" {
					continue
				}
				if attached < 4 && eng != nil && eng.MediaFetcher != nil && (h.Modality == "image" || h.Modality == "pdf_page") && eng.MediaFetcher.IsAllowed(*h.MediaURI) {
					if fetched, ferr := eng.MediaFetcher.Fetch(ctx, *h.MediaURI, "", ""); ferr == nil {
						if norm, nmime, _, _, nerr := media.NormalizeImage(fetched.Data, fetched.MimeType, 512); nerr == nil {
							contents = append(contents, &mcp.ImageContent{
								Data:     norm,
								MIMEType: nmime,
							})
							attached++
							continue
						}
					}
				}
				mime := ""
				if h.MediaMime != nil {
					mime = *h.MediaMime
				}
				contents = append(contents, &mcp.ResourceLink{
					URI:      *h.MediaURI,
					Name:     h.RecordExternalID,
					MIMEType: mime,
				})
			}
		}
		return &mcp.CallToolResult{
			Content: contents,
		}, nil, nil
	})

	type getRecordInput struct {
		Collection string `json:"collection" jsonschema:"Collection name."`
		ExternalID string `json:"external_id" jsonschema:"Record external_id to fetch."`
		SearchID   string `json:"search_id,omitempty" jsonschema:"Optional search_id from prior search call (records agent context_open utility signal for LTR)."`
	}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "get_record",
		Description: "Fetch full record text, metadata, and provenance by (collection, external_id) for grounding after search.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in getRecordInput) (*mcp.CallToolResult, any, error) {
		col, err := store.GetCollection(ctx, in.Collection)
		if err != nil {
			return nil, nil, fmt.Errorf("collection %q: %w", in.Collection, err)
		}
		dec, err := resolveRead(ctx, col)
		if err != nil {
			return nil, nil, err
		}
		rec, err := ing.GetRecordScoped(ctx, col, in.ExternalID, dec.MandatoryFilter)
		if err != nil {
			return nil, nil, err
		}
		recordContextOpen(ctx, col.ID, in.SearchID, in.ExternalID)
		b, _ := json.MarshalIndent(rec, "", "  ")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
		}, nil, nil
	})

	type getContextInput struct {
		Collection          string `json:"collection" jsonschema:"Collection name."`
		ExternalID          string `json:"external_id" jsonschema:"Record external_id to expand."`
		ChunkID             string `json:"chunk_id,omitempty" jsonschema:"Optional center chunk_id. Omit for document-level context; supplied missing IDs return status=missing_passage."`
		ExpectedVersion     string `json:"expected_version,omitempty" jsonschema:"Optional decimal record version fence; mismatch returns status=stale_version."`
		ExpectedContentHash string `json:"expected_content_hash,omitempty" jsonschema:"Optional record content_hash fence; mismatch returns status=stale_version."`
		SearchID            string `json:"search_id,omitempty" jsonschema:"Optional search_id from prior search call (records agent context_open relevance signal)."`
		ExpandNeighbors     int    `json:"expand_neighbors,omitempty" jsonschema:"Adjacent chunks ±k to include (0-5, default 1)."`
		IncludeParent       bool   `json:"include_parent,omitempty" jsonschema:"Walk parent_external_id hierarchy (default true)."`
		MaxTokens           int    `json:"max_tokens,omitempty" jsonschema:"Max token budget (default 2000)."`
	}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "get_context",
		Description: "Assemble tree-aware surrounding chunks and parent document headers fitted to max_tokens with strict passage resolution and optional version/hash fences.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in getContextInput) (*mcp.CallToolResult, any, error) {
		col, err := store.GetCollection(ctx, in.Collection)
		if err != nil {
			return nil, nil, fmt.Errorf("collection %q: %w", in.Collection, err)
		}
		dec, err := resolveRead(ctx, col)
		if err != nil {
			return nil, nil, err
		}
		var cid *string
		if in.ChunkID != "" {
			c := in.ChunkID
			cid = &c
		}
		var expVer *int64
		if in.ExpectedVersion != "" {
			v, perr := strconv.ParseInt(in.ExpectedVersion, 10, 64)
			if perr != nil {
				return nil, nil, fmt.Errorf("invalid expected_version %q: %w", in.ExpectedVersion, perr)
			}
			expVer = &v
		}
		var expHash *string
		if in.ExpectedContentHash != "" {
			h := in.ExpectedContentHash
			expHash = &h
		}
		res, err := ctxAsm.Assemble(ctx, col, contextasm.Request{
			RecordExternalID:    in.ExternalID,
			ChunkID:             cid,
			ExpectedVersion:     expVer,
			ExpectedContentHash: expHash,
			ExpandNeighbors:     max(1, in.ExpandNeighbors),
			IncludeParent:       in.IncludeParent,
			MaxTokens:           in.MaxTokens,
			MandatoryFilter:     dec.MandatoryFilter,
		})
		if err != nil {
			return nil, nil, err
		}
		if res.Status == contextasm.StatusResolved {
			recordContextOpen(ctx, col.ID, in.SearchID, in.ExternalID)
		}
		b, _ := json.MarshalIndent(res, "", "  ")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
		}, nil, nil
	})

	type packContextItem struct {
		ExternalID          string `json:"external_id" jsonschema:"Record external_id to pack."`
		ChunkID             string `json:"chunk_id,omitempty" jsonschema:"Optional center chunk_id (strict exact match when supplied)."`
		ExpectedVersion     string `json:"expected_version,omitempty" jsonschema:"Optional decimal record version fence."`
		ExpectedContentHash string `json:"expected_content_hash,omitempty" jsonschema:"Optional record content_hash fence."`
		ExpandNeighbors     *int   `json:"expand_neighbors,omitempty" jsonschema:"Optional per-item ±k neighbor override (0-5)."`
		IncludeParent       *bool  `json:"include_parent,omitempty" jsonschema:"Optional per-item parent walk override."`
		MaxParentDepth      *int   `json:"max_parent_depth,omitempty" jsonschema:"Optional per-item parent depth override (1-4)."`
	}
	type packContextInput struct {
		Collection      string            `json:"collection" jsonschema:"Collection name."`
		Items           []packContextItem `json:"items" jsonschema:"Ordered list of hits (record external_id + optional chunk_id) to pack (1-50)."`
		SearchID        string            `json:"search_id,omitempty" jsonschema:"Optional search_id from prior search call (records agent context_open relevance signal)."`
		ExpandNeighbors int               `json:"expand_neighbors,omitempty" jsonschema:"Default adjacent chunks ±k to include (0-5, default 1)."`
		IncludeParent   bool              `json:"include_parent,omitempty" jsonschema:"Default parent_external_id hierarchy walk (default false)."`
		MaxParentDepth  int               `json:"max_parent_depth,omitempty" jsonschema:"Default max parent depth (1-4, default 2)."`
		MaxTokens       int               `json:"max_tokens,omitempty" jsonschema:"Total token budget across all packed items (128-32000, default 3000)."`
		Dedupe          *bool             `json:"dedupe,omitempty" jsonschema:"Deduplicate overlapping chunks and shared ancestors across hits (default true)."`
	}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "pack_context",
		Description: "Batch-assemble and deduplicate surrounding chunks and parent context for multiple ranked search hits in one roundtrip with strict passage resolution and version fences.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in packContextInput) (*mcp.CallToolResult, any, error) {
		col, err := store.GetCollection(ctx, in.Collection)
		if err != nil {
			return nil, nil, fmt.Errorf("collection %q: %w", in.Collection, err)
		}
		dec, err := resolveRead(ctx, col)
		if err != nil {
			return nil, nil, err
		}
		items := make([]contextasm.PackItemInput, 0, len(in.Items))
		for _, it := range in.Items {
			var cid *string
			if it.ChunkID != "" {
				c := it.ChunkID
				cid = &c
			}
			var expVer *int64
			if it.ExpectedVersion != "" {
				v, perr := strconv.ParseInt(it.ExpectedVersion, 10, 64)
				if perr != nil {
					return nil, nil, fmt.Errorf("invalid expected_version %q: %w", it.ExpectedVersion, perr)
				}
				expVer = &v
			}
			var expHash *string
			if it.ExpectedContentHash != "" {
				h := it.ExpectedContentHash
				expHash = &h
			}
			items = append(items, contextasm.PackItemInput{
				RecordExternalID:    it.ExternalID,
				ChunkID:             cid,
				ExpectedVersion:     expVer,
				ExpectedContentHash: expHash,
				ExpandNeighbors:     it.ExpandNeighbors,
				IncludeParent:       it.IncludeParent,
				MaxParentDepth:      it.MaxParentDepth,
			})
		}
		res, err := ctxAsm.Pack(ctx, col, contextasm.PackRequest{
			Items:           items,
			ExpandNeighbors: in.ExpandNeighbors,
			IncludeParent:   in.IncludeParent,
			MaxParentDepth:  in.MaxParentDepth,
			MaxTokens:       in.MaxTokens,
			Dedupe:          in.Dedupe,
			MandatoryFilter: dec.MandatoryFilter,
		})
		if err != nil {
			return nil, nil, err
		}
		for _, it := range res.Items {
			if it.Status == contextasm.StatusResolved {
				recordContextOpen(ctx, col.ID, in.SearchID, it.RecordExternalID)
			}
		}
		b, _ := json.MarshalIndent(res, "", "  ")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
		}, nil, nil
	})

	type sqlSchemaInput struct {
		Collection string `json:"collection,omitempty" jsonschema:"Optional collection name for single-collection SQL schema; omit to inspect cross-collection SQL schema across all readable collections."`
	}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "sql_schema",
		Description: "Inspect virtual SQL tables, columns, types, and example queries (including delphi_score(...) hybrid search macros) available to the caller.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in sqlSchemaInput) (*mcp.CallToolResult, any, error) {
		var info sqlquery.SchemaInfo
		if in.Collection != "" {
			col, err := store.GetCollection(ctx, in.Collection)
			if err != nil {
				return nil, nil, fmt.Errorf("collection %q: %w", in.Collection, err)
			}
			dec, err := resolveRead(ctx, col)
			if err != nil {
				return nil, nil, err
			}
			ac := sqlquery.AuthorizedCollection{
				Collection:      col,
				MandatoryFilter: dec.MandatoryFilter,
				ScopeHash:       dec.ScopeHash,
			}
			info = sqlquery.BuildSingleCollectionCatalog(ac, []sqlquery.AuthorizedCollection{ac}).Schema()
		} else {
			readable, err := listReadable(ctx)
			if err != nil {
				return nil, nil, err
			}
			info = sqlquery.BuildCrossCollectionCatalog(readable).Schema()
		}
		b, _ := json.MarshalIndent(info, "", "  ")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
		}, nil, nil
	})

	type sqlQueryInput struct {
		Collection string                    `json:"collection,omitempty" jsonschema:"Optional collection name for single-collection SQL (exposes 'records' and 'links'). Omit for cross-collection SQL across all readable collections."`
		SQL        string                    `json:"sql" jsonschema:"Read-only PostgreSQL SELECT/WITH query (supports typed :name parameters and delphi_score(...) hybrid search macros)."`
		Params     map[string]sqlquery.Param `json:"params,omitempty" jsonschema:"Typed named parameters bound natively via PostgreSQL $N placeholders."`
		MaxRows    int                       `json:"max_rows,omitempty" jsonschema:"Max rows to return (default 500, max 2000)."`
		TimeoutMs  int                       `json:"timeout_ms,omitempty" jsonschema:"Statement timeout in milliseconds (default 2000, max 5000)."`
	}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "sql_query",
		Description: "Run safe read-only analytical PostgreSQL SELECT/WITH queries over authorized Delphi collections (with aggregations, window functions, CTEs, JOINs, and delphi_score(...) hybrid search macros).",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in sqlQueryInput) (*mcp.CallToolResult, any, error) {
		readable, err := listReadable(ctx)
		if err != nil {
			return nil, nil, err
		}
		qreq := sqlquery.QueryRequest{
			SQL:       in.SQL,
			Params:    in.Params,
			MaxRows:   in.MaxRows,
			TimeoutMs: in.TimeoutMs,
		}
		var res *sqlquery.Result
		if in.Collection != "" {
			col, err := store.GetCollection(ctx, in.Collection)
			if err != nil {
				return nil, nil, fmt.Errorf("collection %q: %w", in.Collection, err)
			}
			dec, err := resolveRead(ctx, col)
			if err != nil {
				return nil, nil, err
			}
			ac := sqlquery.AuthorizedCollection{
				Collection:      col,
				MandatoryFilter: dec.MandatoryFilter,
				ScopeHash:       dec.ScopeHash,
			}
			res, err = sqlExec.QueryCollection(ctx, ac, readable, qreq)
			if err != nil {
				return nil, nil, err
			}
		} else {
			res, err = sqlExec.QueryCrossCollection(ctx, readable, qreq)
			if err != nil {
				return nil, nil, err
			}
		}
		payload := map[string]any{
			"columns":    res.Columns,
			"rows":       res.ToMapRows(),
			"row_count":  res.RowCount,
			"truncated":  res.Truncated,
			"exhaustive": res.Exhaustive,
			"coverage":   res.Coverage,
			"timing_ms":  res.TimingMs,
		}
		b, _ := json.MarshalIndent(payload, "", "  ")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
		}, nil, nil
	})

	type matchFieldInput struct {
		Collection    string  `json:"collection" jsonschema:"Target collection name."`
		Field         string  `json:"field" jsonschema:"Indexed metadata field name (e.g. sender_aliases)."`
		Query         string  `json:"query" jsonschema:"Prefix, substring, exact, or fuzzy text to resolve."`
		MatchMode     string  `json:"match_mode,omitempty" jsonschema:"auto (default), exact, prefix, substring, or trigram."`
		Threshold     float64 `json:"threshold,omitempty" jsonschema:"Optional pg_trgm similarity threshold (0.05..1.0)."`
		Deduplicate   bool    `json:"deduplicate,omitempty" jsonschema:"Collapse matching aliases per canonical entity ID."`
		Limit         int     `json:"limit,omitempty" jsonschema:"Max matches to return (default 20, max 100)."`
		Cursor        string  `json:"cursor,omitempty" jsonschema:"Deterministic pagination cursor from previous response."`
	}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "match_field",
		Description: "Field-scoped fuzzy lexical matching, autocomplete, and canonical entity resolution across indexed record metadata and aliases.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in matchFieldInput) (*mcp.CallToolResult, any, error) {
		col, err := store.GetCollection(ctx, in.Collection)
		if err != nil {
			return nil, nil, fmt.Errorf("collection %q: %w", in.Collection, err)
		}
		dec, err := resolveRead(ctx, col)
		if err != nil {
			return nil, nil, err
		}
		fe := fuzzy.NewEngine(store, nil)
		if eng != nil && eng.Fuzzy != nil {
			fe = eng.Fuzzy
		}
		var cur *string
		if in.Cursor != "" {
			c := in.Cursor
			cur = &c
		}
		res, err := fe.MatchField(ctx, col, fuzzy.MatchRequest{
			Field:           in.Field,
			Query:           in.Query,
			MatchMode:       in.MatchMode,
			Threshold:       in.Threshold,
			Deduplicate:     in.Deduplicate,
			Limit:           in.Limit,
			Cursor:          cur,
			MandatoryFilter: dec.MandatoryFilter,
		})
		if err != nil {
			return nil, nil, err
		}
		b, _ := json.MarshalIndent(res, "", "  ")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
		}, nil, nil
	})

	type rankCandidatesInput struct {
		Query        string             `json:"query,omitempty" jsonschema:"Decision query describing what to pick."`
		Candidates   []rank.Candidate   `json:"candidates" jsonschema:"Transient unindexed candidates (text, images, structured attributes; max 128). Never persisted."`
		Preferences  *rank.Preferences  `json:"preferences,omitempty" jsonschema:"Caller-supplied personal preferences and positive/negative examples."`
		Rubric       *rank.Rubric       `json:"rubric,omitempty" jsonschema:"Weighted rubric criteria and deterministic attribute dealbreakers."`
		Provider     string             `json:"provider,omitempty" jsonschema:"Ranking provider (defaults to local_rerank)."`
		EgressPolicy string             `json:"egress_policy,omitempty" jsonschema:"local_only (default) or allow_external (requires global admin)."`
		Limit        int                `json:"limit,omitempty" jsonschema:"Max ranked items to return."`
		DeadlineMs   int                `json:"deadline_ms,omitempty" jsonschema:"Deadline in milliseconds (100-30000)."`
		MaxTokens    int                `json:"max_tokens,omitempty" jsonschema:"Token budget for model scoring."`
		AbstainBelow *float64           `json:"abstain_below,omitempty" jsonschema:"Abstain when top score is below this threshold (0-1)."`
		MinMargin    *float64           `json:"min_margin,omitempty" jsonschema:"Abstain when top-1 minus top-2 score margin is below this threshold (0-1)."`
		OnFailure    string             `json:"on_failure,omitempty" jsonschema:"abstain (default) or error."`
	}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "rank_candidates",
		Description: "Statelessly rank arbitrary unindexed candidates (text, images, structured attributes) against personal preferences and a typed rubric. Zero persistence, NoCache=true, explicit egress controls, per-item scores/uncertainty/explanations, and graceful abstention.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in rankCandidatesInput) (*mcp.CallToolResult, any, error) {
		if rankEng == nil {
			return nil, nil, fmt.Errorf("transient ranking engine not configured")
		}
		callerCanEgress := false
		if authz == nil {
			callerCanEgress = true
		} else {
			p, ok := auth.PrincipalFromContext(ctx)
			if !ok {
				return nil, nil, auth.ErrUnauthenticated
			}
			callerCanEgress = p.IsAdmin
		}
		res, err := rankEng.Rank(ctx, rank.Request{
			Query:           in.Query,
			Candidates:      in.Candidates,
			Preferences:     in.Preferences,
			Rubric:          in.Rubric,
			Provider:        in.Provider,
			EgressPolicy:    in.EgressPolicy,
			CallerCanEgress: callerCanEgress,
			Limit:           in.Limit,
			DeadlineMs:      in.DeadlineMs,
			MaxTokens:       in.MaxTokens,
			AbstainBelow:    in.AbstainBelow,
			MinMargin:       in.MinMargin,
			OnFailure:       in.OnFailure,
		})
		if err != nil {
			return nil, nil, err
		}
		b, _ := json.MarshalIndent(res, "", "  ")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
		}, nil, nil
	})

	return mcp.NewStreamableHTTPHandler(func(_ *http.Request) *mcp.Server {
		return srv
	}, &mcp.StreamableHTTPOptions{
		Stateless: true,
	})
}
