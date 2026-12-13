package delphimcp

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"gitlab.home.shdr.ch/so/delphi/internal/auth"
	"gitlab.home.shdr.ch/so/delphi/internal/db"
	"gitlab.home.shdr.ch/so/delphi/internal/ingest"
	"gitlab.home.shdr.ch/so/delphi/internal/search"
)

// NewHandler creates the read-only Streamable HTTP MCP handler registered at /mcp.
// Never exposes write or admin tools to agents; enforces per-caller OIDC collection grants.
func NewHandler(store *db.Store, authz *auth.Authorizer, ing *ingest.Service, eng *search.Engine) http.Handler {
	srv := mcp.NewServer(&mcp.Implementation{
		Name:    "delphi",
		Version: "0.1.0",
	}, nil)

	type listInput struct{}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "list_collections",
		Description: "List Delphi search collections the caller is authorized to read, with field schemas, profiles, and write watermarks.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, _ listInput) (*mcp.CallToolResult, any, error) {
		cols, err := store.ListCollections(ctx)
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
		var out []item
		for i := range cols {
			c := &cols[i]
			if authz != nil {
				if err := authz.RequireCollection(ctx, c, "read"); err != nil {
					continue
				}
			}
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
		Collection string `json:"collection" jsonschema:"Target collection name (e.g. orion.notes, mnemo.messages)."`
		Query      string `json:"query" jsonschema:"Search query text."`
		Profile    string `json:"profile,omitempty" jsonschema:"Named query profile (defaults to default)."`
		Filter     string `json:"filter,omitempty" jsonschema:"Optional filter expression string."`
		Limit      int    `json:"limit,omitempty" jsonschema:"Max hits to return (default 10, max 25)."`
		GraphHops  int    `json:"graph_hops,omitempty" jsonschema:"Optional associative graph hops (0-2)."`
	}
	mcp.AddTool(srv, &mcp.Tool{
		Name:        "search",
		Description: "Search an authorized Delphi collection using hybrid BM25 + semantic retrieval + optional associative graph boost. Returns compact token-lean hits and honest execution metadata.",
	}, func(ctx context.Context, _ *mcp.CallToolRequest, in searchInput) (*mcp.CallToolResult, any, error) {
		col, err := store.GetCollection(ctx, in.Collection)
		if err != nil {
			return nil, nil, fmt.Errorf("collection %q: %w", in.Collection, err)
		}
		if authz != nil {
			if err := authz.RequireCollection(ctx, col, "read"); err != nil {
				return nil, nil, err
			}
		}
		lim := in.Limit
		if lim <= 0 {
			lim = 10
		}
		if lim > 25 {
			lim = 25
		}
		q := in.Query
		sreq := search.Request{
			Profile: in.Profile,
			Query:   &q,
			Limit:   lim,
			View:    "compact", // token-lean default for LLM/MCP agents!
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
		if authz != nil {
			if err := authz.RequireCollection(ctx, col, "read"); err != nil {
				return nil, nil, err
			}
		}
		rec, err := ing.GetRecord(ctx, col, in.ExternalID)
		if err != nil {
			return nil, nil, err
		}
		b, _ := json.MarshalIndent(rec, "", "  ")
		return &mcp.CallToolResult{
			Content: []mcp.Content{&mcp.TextContent{Text: string(b)}},
		}, nil, nil
	})

	return mcp.NewStreamableHTTPHandler(func(_ *http.Request) *mcp.Server {
		return srv
	}, nil)
}
