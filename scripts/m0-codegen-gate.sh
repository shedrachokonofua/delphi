#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SPEC="$ROOT/api/openapi-3.0.json"
OUT="$ROOT/clients/generated"
PORT=18091

rm -rf "$OUT"
mkdir -p "$OUT"/{go,ts,python,rust,elixir}

echo "==> Starting delphi-stub on 127.0.0.1:${PORT} for live roundtrip tests"
go run "$ROOT/cmd/delphi-stub" --addr "127.0.0.1:${PORT}" >/tmp/delphi-stub.log 2>&1 &
STUB_PID=$!
trap 'kill "$STUB_PID" 2>/dev/null || true' EXIT

for _ in $(seq 1 50); do
  if curl -fsS "http://127.0.0.1:${PORT}/openapi-3.0.json" >/dev/null 2>&1; then
    break
  fi
  sleep 0.1
done

echo "==> [1/5] Go (oapi-codegen)"
cat > "$OUT/go/cfg.yaml" <<'YAML'
package: delphiclient
output: client.gen.go
generate:
  models: true
  client: true
YAML
(cd "$OUT/go" && oapi-codegen -config cfg.yaml "$SPEC" && go mod init delphiclient-gate >/dev/null 2>&1 && go get github.com/oapi-codegen/runtime@v1.10.0 >/dev/null 2>&1)
cat > "$OUT/go/roundtrip_test.go" <<EOF
package delphiclient

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
)

func TestRoundtrip(t *testing.T) {
	c, err := NewClientWithResponses("http://127.0.0.1:${PORT}")
	if err != nil {
		t.Fatal(err)
	}
	bFalse := false
	q := "dentist appointment"
	req := SearchRequest{
		Query: &q,
		Where: &FilterNode{
			And: &[]FilterNode{
				{Field: ptr("is_bulk"), Op: ptr(FilterNodeOpEq), BoolValue: &bFalse},
				{Field: ptr("source_kind"), Op: ptr(FilterNodeOpIn), Strings: &[]string{"email", "matrix"}},
			},
		},
	}
	resp, err := c.SearchCollectionWithResponse(context.Background(), "orion.notes", req, func(_ context.Context, r *http.Request) error {
		r.Header.Set("Authorization", "Bearer test-jwt")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode() != 200 || resp.JSON200 == nil {
		t.Fatalf("unexpected status=%d body=%s", resp.StatusCode(), string(resp.Body))
	}
	if resp.JSON200.Execution.Freshness.IndexedWriteSeq != "9007199254740995" {
		t.Fatalf("precision lost on write_seq: %s", resp.JSON200.Execution.Freshness.IndexedWriteSeq)
	}
	// Verify RFC 9457 422 when both filter and where are sent
	f := "is_bulk = false"
	req.Filter = &f
	errResp, err := c.SearchCollectionWithResponse(context.Background(), "orion.notes", req)
	if err != nil {
		t.Fatal(err)
	}
	if errResp.StatusCode() != 422 {
		t.Fatalf("expected 422, got %d", errResp.StatusCode())
	}
	var raw map[string]any
	if err := json.Unmarshal(errResp.Body, &raw); err != nil {
		t.Fatal(err)
	}
}

func ptr[T any](v T) *T { return &v }
EOF
(cd "$OUT/go" && go test -v ./...)
echo "PASS [1/5] Go"

echo "==> [2/5] TypeScript (openapi-typescript + openapi-fetch)"
(
  cd "$OUT/ts"
  cat > package.json <<'JSON'
{
  "name": "delphi-ts-gate",
  "private": true,
  "type": "module",
  "dependencies": {
    "openapi-fetch": "^0.13.0"
  },
  "devDependencies": {
    "openapi-typescript": "^7.6.0",
    "typescript": "^5.8.0",
    "@types/node": "^22.0.0"
  }
}
JSON
  npm install --no-audit --no-fund --silent
  npx openapi-typescript "$SPEC" -o schema.d.ts
  cat > test.ts <<EOF
import createClient from "openapi-fetch";
import type { paths } from "./schema.d.ts";

const client = createClient<paths>({
  baseUrl: "http://127.0.0.1:${PORT}",
  headers: { Authorization: "Bearer test-jwt" },
});

const { data, error } = await client.POST("/v1/collections/{col}/search", {
  params: { path: { col: "orion.notes" } },
  body: {
    query: "dentist appointment",
    where: {
      and: [
        { field: "is_bulk", op: "eq", bool_value: false },
        { field: "source_kind", op: "in", strings: ["email", "matrix"] },
      ],
    },
  },
});

if (error || !data) {
  throw new Error("search failed: " + JSON.stringify(error));
}
if (data.execution.freshness.indexed_write_seq !== "9007199254740995") {
  throw new Error("write_seq mismatch: " + data.execution.freshness.indexed_write_seq);
}
console.log("TS roundtrip ok:", data.hits[0]?.record_external_id, data.execution.freshness.indexed_write_seq);
EOF
  npx tsc --noEmit --target ES2022 --module NodeNext --moduleResolution NodeNext --strict test.ts
  node --experimental-strip-types test.ts
)
echo "PASS [2/5] TypeScript"

echo "==> [3/5] Python (openapi-python-client)"
(
  cd "$OUT/python"
  uvx --from openapi-python-client openapi-python-client generate --path "$SPEC" --output-path ./pkg --overwrite >/dev/null
  cat > test_roundtrip.py <<EOF
import sys
sys.path.insert(0, "./pkg")
from delphi_search_rag_api_client import AuthenticatedClient
from delphi_search_rag_api_client.api.search import search_collection
from delphi_search_rag_api_client.models import FilterNode, FilterNodeOp, SearchRequest

client = AuthenticatedClient(base_url="http://127.0.0.1:${PORT}", token="test-jwt")
req = SearchRequest(
    query="dentist appointment",
    where=FilterNode(
        and_=[
            FilterNode(field="is_bulk", op=FilterNodeOp.EQ, bool_value=False),
            FilterNode(field="source_kind", op=FilterNodeOp.IN, strings=["email", "matrix"]),
        ]
    ),
)
resp = search_collection.sync_detailed(col="orion.notes", client=client, body=req)
assert resp.status_code == 200, f"got {resp.status_code}"
assert resp.parsed.execution.freshness.indexed_write_seq == "9007199254740995"
print("Python roundtrip ok:", resp.parsed.hits[0].record_external_id, resp.parsed.execution.freshness.indexed_write_seq)
EOF
  uv run --with ./pkg python3 test_roundtrip.py
)
echo "PASS [3/5] Python"

echo "==> [4/5] Rust (progenitor)"
(
  cd "$OUT/rust"
  cp "$SPEC" openapi-3.0.json
  cat > Cargo.toml <<'TOML'
[package]
name = "delphi-rust-gate"
version = "0.1.0"
edition = "2021"

[dependencies]
progenitor = "0.11"
reqwest = { version = "0.12", features = ["json"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
chrono = { version = "0.4", features = ["serde"] }
regress = "0.10"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
TOML
  mkdir -p src
  cat > src/main.rs <<EOF
progenitor::generate_api!(spec = "openapi-3.0.json");

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::new("http://127.0.0.1:${PORT}");
    let col: types::SearchCollectionCol = "orion.notes".parse()?;
    let req = types::SearchRequest {
        query: Some("dentist appointment".to_string()),
        where_: Some(types::FilterNode {
            and: Some(vec![
                types::FilterNode {
                    field: Some("is_bulk".to_string()),
                    op: Some(types::FilterNodeOp::Eq),
                    bool_value: Some(false),
                    ..Default::default()
                },
                types::FilterNode {
                    field: Some("source_kind".to_string()),
                    op: Some(types::FilterNodeOp::In),
                    strings: Some(vec!["email".to_string(), "matrix".to_string()]),
                    ..Default::default()
                },
            ]),
            ..Default::default()
        }),
        ..Default::default()
    };
    let resp = client.search_collection(&col, &req).await?;
    let body = resp.into_inner();
    assert_eq!(body.execution.freshness.indexed_write_seq, "9007199254740995");
    println!("Rust roundtrip ok: {} {}", body.hits[0].record_external_id, body.execution.freshness.indexed_write_seq);
    Ok(())
}
EOF
  cargo run --quiet
)
echo "PASS [4/5] Rust (progenitor)"

echo "==> [5/5] Elixir (oapi_generator)"
(
  cd "$OUT/elixir"
  mkdir -p config lib
  cat > mix.exs <<'EXS'
defmodule DelphiElixirGate.MixProject do
  use Mix.Project
  def project do
    [
      app: :delphi_elixir_gate,
      version: "0.1.0",
      elixir: "~> 1.18",
      deps: [
        {:oapi_generator, "~> 0.2.0", only: :dev, runtime: false},
        {:jason, "~> 1.4"}
      ]
    ]
  end
  def application, do: [extra_applications: [:logger, :inets, :ssl]]
end
EXS
  cat > config/config.exs <<'EXS'
import Config
config :oapi_generator,
  default: [
    output: [
      base_module: DelphiClient,
      location: "lib/delphi_client"
    ]
  ]
EXS
  mix local.hex --force --if-missing >/dev/null
  mix local.rebar --force --if-missing >/dev/null
  mix deps.get >/dev/null
  mix api.gen default "$SPEC"
  mix compile --warnings-as-errors
  mix run -e "
    Code.ensure_loaded!(DelphiClient.SearchRequest)
    Code.ensure_loaded!(DelphiClient.FilterNode)
    IO.puts(\"Elixir codegen + strict compile ok: #{inspect(DelphiClient.SearchRequest.__struct__())}\")
  "
)
echo "PASS [5/5] Elixir (oapi_generator)"
echo "ALL 5 LANGUAGES PASSED M0 CONTRACT GATE!"
