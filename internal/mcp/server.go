package delphimcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/contextasm"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/search"
	"github.com/shedrachokonofua/delphi/internal/sqlquery"
)

// NewHandler creates the read-only Streamable HTTP MCP handler registered at /mcp.
// Never exposes write or admin tools to agents; enforces per-caller OIDC collection grants
// and row-level scope_filter predicates on every tool.
func NewHandler(store *db.Store, authz *auth.Authorizer, ing *ingest.Service, eng *search.Engine, ctxAsm *contextasm.Assembler, optSQL ...*sqlquery.Executor) http.Handler {
	var sqlExec *sqlquery.Executor
	if len(optSQL) > 0 && optSQL[0] != nil {
		sqlExec = optSQL[0]
	} else {
		sqlExec = sqlquery.NewExecutor(store, eng)
	}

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

	type searchInput struct {
		Collection  string   `json:"collection,omitempty" jsonschema:"Single target collection name (e.g. orion.notes)."`
		Collections []string `json:"collections,omitempty" jsonschema:"Multiple collections for federated search (e.g. [notes, docs])."`
		Query       string   `json:"query" jsonschema:"Search query text."`
		Profile     string   `json:"profile,omitempty" jsonschema:"Named query profile (defaults to default)."`
		Filter      string   `json:"filter,omitempty" jsonschema:"Optional filter expression string."`
		Limit       int      `json:"limit,omitempty" jsonschema:"Max hits to return (default 10, max 25)."`
		GraphHops   int      `json:"graph_hops,omitempty" jsonschema:"Optional associative graph hops (0-2)."`
	}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "search",
		Description: "Search one or multiple authorized Delphi collections using hybrid BM25 + semantic retrieval + optional associative graph boost. Returns compact token-lean hits and honest execution metadata.",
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
			Query:           &q,
			Limit:           lim,
			View:            "compact",
			MandatoryFilter: dec.MandatoryFilter,
			ScopeHash:       dec.ScopeHash,
		}
		if in.Filter != "" {
			f := in.Filter
			sreq.FilterExpr = &f
		}
		if in.GraphHops > 0 {
			sreq.Graph = &search.GraphSpec{Hops: min(2, in.GraphHops)}
		}
		resp, err := eng.Search(ctx, col, sreq)
		if err != nil {
			return nil, nil, err
		}
		b, _ := json.MarshalIndent(resp, "", "  ")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
		}, nil, nil
	})

	type getRecordInput struct {
		Collection string `json:"collection" jsonschema:"Collection name."`
		ExternalID string `json:"external_id" jsonschema:"Record external_id to fetch."`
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
		b, _ := json.MarshalIndent(rec, "", "  ")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
		}, nil, nil
	})

	type getContextInput struct {
		Collection      string `json:"collection" jsonschema:"Collection name."`
		ExternalID      string `json:"external_id" jsonschema:"Record external_id to expand."`
		ChunkID         string `json:"chunk_id,omitempty" jsonschema:"Optional center chunk_id."`
		ExpandNeighbors int    `json:"expand_neighbors,omitempty" jsonschema:"Adjacent chunks ±k to include (0-5, default 1)."`
		IncludeParent   bool   `json:"include_parent,omitempty" jsonschema:"Walk parent_external_id hierarchy (default true)."`
		MaxTokens       int    `json:"max_tokens,omitempty" jsonschema:"Max token budget (default 2000)."`
	}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "get_context",
		Description: "Assemble tree-aware surrounding chunks and parent document headers fitted to max_tokens.",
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
		res, err := ctxAsm.Assemble(ctx, col, contextasm.Request{
			RecordExternalID: in.ExternalID,
			ChunkID:          cid,
			ExpandNeighbors:  max(1, in.ExpandNeighbors),
			IncludeParent:    in.IncludeParent,
			MaxTokens:        in.MaxTokens,
			MandatoryFilter:  dec.MandatoryFilter,
		})
		if err != nil {
			return nil, nil, err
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
		Collection string `json:"collection,omitempty" jsonschema:"Optional collection name for single-collection SQL (exposes 'records' and 'links'). Omit for cross-collection SQL across all readable collections."`
		SQL        string `json:"sql" jsonschema:"Read-only PostgreSQL SELECT/WITH query (supports delphi_score(...) hybrid search macros)."`
		MaxRows    int    `json:"max_rows,omitempty" jsonschema:"Max rows to return (default 500, max 2000)."`
		TimeoutMs  int    `json:"timeout_ms,omitempty" jsonschema:"Statement timeout in milliseconds (default 2000, max 5000)."`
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
			"columns":   res.Columns,
			"rows":      res.ToMapRows(),
			"row_count": res.RowCount,
			"truncated": res.Truncated,
			"timing_ms": res.TimingMs,
		}
		b, _ := json.MarshalIndent(payload, "", "  ")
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
