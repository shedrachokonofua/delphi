package e2e_test

import (
	"context"
	"fmt"
	"math"
	"net/http/httptest"
	"os"
	"reflect"
	"testing"

	"github.com/shedrachokonofua/delphi/internal/api"
	"github.com/shedrachokonofua/delphi/internal/auth"
	"github.com/shedrachokonofua/delphi/internal/db"
	"github.com/shedrachokonofua/delphi/internal/ingest"
	"github.com/shedrachokonofua/delphi/internal/search"
)

// Exercise the public API with no embedder, queue worker or judge configured.
func TestProvidedRecordVectors(t *testing.T) {
	if os.Getenv("DELPHI_TEST_DSN") == "" {
		t.Skip("requires a disposable PostgreSQL database")
	}
	ctx := context.Background()
	store, err := db.Open(ctx, os.Getenv("DELPHI_TEST_DSN"), 8)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	const issuer = "https://vectors.example.test"
	verifier, err := auth.NewMultiIssuerVerifier(ctx, nil, map[string]bool{issuer + "|admin": true}, true)
	if err != nil {
		t.Fatal(err)
	}
	srv := &api.Server{Store: store, Auth: &auth.Authorizer{Store: store, Verifier: verifier},
		Ingest: ingest.NewService(store), Search: search.NewEngine(store, nil)}
	h, _ := srv.Handler()
	ts := httptest.NewServer(h)
	defer ts.Close()
	type obj = map[string]any
	call := func(subject, method, path string, input obj, status int) obj {
		t.Helper()
		res, body := doJSON(t, ts, method, "/v1/collections/"+path, fmt.Sprintf("dev:%s|%s", issuer, subject), input)
		if res.StatusCode != status {
			t.Fatalf("%s %s got HTTP %d, want %d (%v)", method, path, res.StatusCode, status, body["detail"])
		}
		return body
	}
	for _, metric := range []string{"inner_product", "cosine"} {
		t.Run(metric, func(t *testing.T) {
			name := "example.vectors_" + metric
			_ = store.DeleteCollection(ctx, name)
			spec := obj{"source": "provided", "dimensions": 3, "metric": metric}
			schema := obj{"team": obj{"type": "keyword", "filterable": true, "slot": "slot_k1"}}
			create := obj{"source_epoch": "one", "vector": spec, "field_schema": schema, "valid_time_default": "current"}
			info := call("admin", "PUT", name, create, 200)
			if info["active_generation"] != "0" || info["vector"].(obj)["metric"] != metric {
				t.Fatal("wrong vector space")
			}
			call("admin", "PUT", name, obj{"source_epoch": "one", "field_schema": schema, "valid_time_default": "current"}, 200)
			call("admin", "PUT", name, obj{"vector": obj{"source": "provided", "dimensions": 4, "metric": metric}}, 422)
			col, err := store.GetCollection(ctx, name)
			if err != nil {
				t.Fatal(err)
			}
			if col.Vector == nil || col.Vector.Dimensions != 3 || col.HasManagedVectors() {
				t.Fatal("space lost or managed generations enabled")
			}
			if _, err := store.CreateGeneration(ctx, col, "unused", "unused", "v1"); err == nil {
				t.Fatal("created managed generation")
			}
			listed, err := store.ListCollections(ctx)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, c := range listed {
				if c.ID == col.ID {
					found = reflect.DeepEqual(c.Vector, col.Vector)
				}
			}
			if !found {
				t.Fatal("list did not return vector space")
			}
			call("admin", "PUT", name+"/grants", obj{"issuer": issuer, "principal_type": "subject", "principal_value": "member", "permission": "read", "scope_filter": obj{"field": "team", "op": "eq", "string_value": "green"}}, 200)
			record := func(id, version, team string, vec []float32) obj {
				return obj{"external_id": id, "source_epoch": "one", "version": version,
					"content_hash": "same", "meta_hash": "same", "fields": obj{"team": team}, "text": "cold workshop " + id, "vector": vec}
			}
			put := func(id, version string, vec []float32, code int) obj {
				t.Helper()
				return call("admin", "POST", name+"/records/upsert", record(id, version, "green", vec), code)
			}
			put("a", "1", []float32{3, 4}, 422)
			bad := record("bad", "1", "green", nil)
			delete(bad, "vector")
			call("admin", "POST", name+"/records/upsert", bad, 422)
			if metric == "cosine" {
				put("a", "1", []float32{0, 0, 0}, 422)
			}
			first := put("a", "1", []float32{3, 4, 0}, 200)
			if first["semantic_status"] != "ready" {
				t.Fatal("write did not complete synchronously")
			}
			item := call("member", "GET", name+"/records/a", nil, 200)
			if _, exposed := item["vector"]; exposed || item["embedded_count"] != float64(1) {
				t.Fatal("record should report one embedding without returning its coordinates")
			}
			replay := put("a", "1", []float32{3, 4, 0}, 200)
			if replay["status"] != "unchanged" || replay["write_seq"] != first["write_seq"] {
				t.Fatal("replay changed sequence")
			}
			put("a", "1", []float32{1, 1, 1}, 409)
			expired := record("old", "1", "green", []float32{-100, 100, 1})
			expired["valid_until"] = "2000-01-01T00:00:00Z"
			batch := call("admin", "POST", name+"/records/batch", obj{"items": []obj{
				record("b", "1", "green", []float32{1, 0, 0}),
				record("other", "1", "red", []float32{-50, 50, 0}),
				expired, record("invalid", "1", "green", []float32{1, 2}),
			}}, 200)
			for i, st := range batch["results"].([]any) {
				want := float64(202)
				if i == 3 {
					want = 422
				}
				if st.(obj)["http_status"] != want {
					t.Fatalf("wrong result at batch index %d", i)
				}
			}
			query := func(subject string, params obj) []any {
				t.Helper()
				result := call(subject, "POST", name+"/search", params, 200)
				if result["execution"].(obj)["vector_path"] != "record_exact" {
					t.Fatal("wrong vector path")
				}
				return result["hits"].([]any)
			}
			q := obj{"vector_query": []float32{-2, 1, 0}, "explain": true}
			hits := query("member", q)
			if len(hits) != 2 {
				t.Fatalf("expected 2 visible rows, got %d", len(hits))
			}
			want := -2.
			if metric == "cosine" {
				want /= 5 * math.Sqrt(5)
			}
			if hits[0].(obj)["record_external_id"] != "a" || math.Abs(hits[0].(obj)["vector_score"].(float64)-want) > 1e-6 {
				t.Fatalf("wrong signed score or tie break: got %v", hits[0].(obj)["vector_score"])
			}
			if got := query("admin", q); len(got) != 3 || got[0].(obj)["record_external_id"] != "other" {
				t.Fatal("admin/valid-time selection failed")
			}
			q["where"] = obj{"field": "team", "op": "eq", "string_value": "red"}
			if got := query("member", q); len(got) != 0 {
				t.Fatal("where widened the grant")
			}
			delete(q, "where")
			q["limit"] = 1
			if got := query("member", q); len(got) != 1 || got[0].(obj)["record_external_id"] != "a" {
				t.Fatal("limit applied before scope")
			}
			put("b", "2", []float32{-1, 1, 0}, 200)
			if got := put("b", "1", []float32{1, 0, 0}, 200); got["status"] != "ignored_stale" {
				t.Fatal("stale vector accepted")
			}
			if got := query("member", q); got[0].(obj)["record_external_id"] != "b" {
				t.Fatal("newer vector with same hash was missed")
			}
			call("member", "POST", name+"/search", obj{"similar_to": obj{"record_external_id": "other"}}, 422)
			sim := query("member", obj{"similar_to": obj{"record_external_id": "a", "exclude_self": true}})
			if len(sim) != 1 || sim[0].(obj)["record_external_id"] != "b" {
				t.Fatal("reference/exclusion failed")
			}
			q["query"] = "workshop"
			if result := query("member", q); len(result) != 1 {
				t.Fatal("hybrid search failed")
			}
			call("member", "POST", name+"/search", obj{"vector_query": []float32{1}}, 422)
			call("member", "POST", name+"/search", obj{"mode": "semantic", "query": "cannot embed"}, 422)
			call("admin", "POST", name+"/records/delete", obj{"source_epoch": "one", "external_id": "b", "version": "3"}, 200)
			var count int
			if err := store.Pool.QueryRow(ctx, "SELECT count(*) FROM "+col.RecordVectorsTable()).Scan(&count); err != nil || count != 3 {
				t.Fatalf("delete: vectors=%d, error=%v", count, err)
			}
			if err := store.Pool.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE collection_id=$1 AND job_kind='embed'", col.ID).Scan(&count); err != nil || count != 0 {
				t.Fatal("unexpected embedding job")
			}
			if err := store.DeleteCollection(ctx, name); err != nil {
				t.Fatal(err)
			}
			var removed bool
			if err := store.Pool.QueryRow(ctx, "SELECT to_regclass($1) IS NULL", col.RecordVectorsTable()).Scan(&removed); err != nil || !removed {
				t.Fatal("orphan vector table")
			}
		})
	}
}
