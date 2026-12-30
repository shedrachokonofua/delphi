# delphi

**Self-hosted hybrid search, agent retrieval, analytical SQL, associative graph, Decision-Model Judge, and recommendations — in one Go binary and PostgreSQL 18.**

[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
[![Go 1.26+](https://img.shields.io/badge/go-1.26%2B-00ADD8)](https://go.dev)
[![OpenAPI 3.0.3 & 3.1](https://img.shields.io/badge/openapi-3.0.3%20%26%203.1-6BA539)](api/openapi-3.0.json)

**322.6 MiB** PG steady state (259k passages) · **37.8 ms** vector p95 · **99.6%** Recall@10 (25k real vectors)

[Quickstart](#quickstart) · [Why Delphi](#why-delphi) · [Benchmarks](#benchmarks) · [API](#api) · [Clients](#clients) · [Architecture](#architecture) · [Testing](#development--testing)

---

**Self-hosted hybrid search and agent retrieval in one Go binary, backed by PostgreSQL 18. Search immediately with BM25 while embeddings build asynchronously.**

Delphi combines `pg_textsearch` BM25, physically split binary-quantized `pgvector` retrieval, associative graph traversal, pluggable local reranking or Decision-Model judging, personalized recommendations, safe AST-compiled analytical SQL, multi-tenant delegated authz, and Streamable HTTP MCP behind one typed HTTP API.

---

## Quickstart

Start Delphi and PostgreSQL 18 (`pgvector` + `pg_textsearch 1.6.1`) with the **development-only** Docker Compose stack (`DELPHI_INSECURE_DEV_AUTH=true` — never enable dev auth in production). Lexical BM25 search works immediately with zero external model dependencies.

```bash
git clone https://github.com/shedrachokonofua/delphi.git
cd delphi
docker compose up -d --build

export DELPHI_URL="http://localhost:8080"
export DELPHI_TOKEN="dev:https://auth.example.com|admin|admin"

until curl -fsS "$DELPHI_URL/readyz" >/dev/null; do sleep 1; done
```

### 1. Create a collection

```bash
curl --fail-with-body -sS -X PUT "$DELPHI_URL/v1/collections/notes" \
  -H "Authorization: Bearer $DELPHI_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "description": "Engineering notes and runbooks",
    "field_schema": {
      "category": {"type": "keyword", "facetable": true},
      "archived": {"type": "bool"}
    }
  }'
```

### 2. Index a document

Record fields are typed strings (`map[string]string`), and `skip_embedding: true` keeps this quickstart model-free:

```bash
curl --fail-with-body -sS -X POST "$DELPHI_URL/v1/collections/notes/records/upsert" \
  -H "Authorization: Bearer $DELPHI_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "external_id": "notes/postgres-split-bits.md",
    "source_epoch": "epoch-1",
    "version": "1",
    "content_hash": "sha256:demo-v1",
    "meta_hash": "sha256:meta-v1",
    "title": "Splitting Binary Vectors in PostgreSQL 18",
    "text": "Moving 1024-d binary quantized fingerprints into a dedicated 68 MB heap beats binary HNSW by 11.6x at 5% filter selectivity.",
    "fields": {"category": "databases", "archived": "false"},
    "skip_embedding": true
  }'
```

### 3. Search it immediately

```bash
curl --fail-with-body -sS -X POST "$DELPHI_URL/v1/collections/notes/search" \
  -H "Authorization: Bearer $DELPHI_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "query": "binary vectors postgres selectivity",
    "mode": "lexical",
    "facets": [{"field": "category"}],
    "explain": true
  }'
```

Open **`http://localhost:8080/`** for the embedded Search / Recommend / Eval Playground, or **`http://localhost:8080/docs`** for the interactive OpenAPI reference.

> **Enable semantic search, reranking, and Decision Models:** set `DELPHI_LITELLM_BASE_URL` and `DELPHI_LITELLM_API_KEY` to any OpenAI/LiteLLM-compatible gateway serving a **1024-dimensional** embedding model (e.g. `qwen3-embedding:0.6b`), an optional reranker (`qwen3-reranker-4b`), and optional Decision Models (`POST /v1/decisions`).

---

## Why Delphi?

Most teams end up gluing together a separate search cluster, a vector database, a hand-rolled RAG chunker, a recommendation script, and an MCP wrapper — each with its own sync bugs and memory budget. Delphi unifies them around six principles:

- **Instant lexical writes, async semantic indexing.** Every upsert commits the record, its passages, its associative links, and its `pg_textsearch` BM25 tokens in **one PostgreSQL ACID transaction**. Embeddings run asynchronously on a CAS-leased priority queue (`P0` query, `P1` live ingest, `P2` backfill/eval) so slow model servers never block writes. Metadata-only updates reuse existing embeddings with zero re-embed work, text that a collection has embedded before (another version of the same document, say) is never sent to the model again, and `skip_embedding: true` commits record-only BM25 rows without writing duplicate passages.
- **Physically split binary quantization + two-phase hydration (zero HNSW in v1).** Instead of maintaining HNSW graphs that starve under metadata filters, Delphi splits 1024-d binary fingerprints (`bit(1024)`) into a narrow `passage_bits` table (`68 MB` heap / `189 MB` including indexes at 259k rows) and rescores the top candidates (`default depth=160`, configurable up to `960`) from a separate FP16 `passage_vectors` table. Retrieval legs fetch IDs and scores only (reusing `pg_textsearch` BM25 index scores directly without detoasting bodies), hydrating text strictly for top winners—or skipping text altogether on `view: "ids_only"`.
- **Metadata filters inside both indexes.** Every field and tag is stored as a hashed token in the same BM25 index entry as the passage text, and beside each vector under a GIN index. A filtered search therefore intersects posting lists, or compares only the vectors that match, instead of ranking the whole collection and discarding what the filter rejects. There is nothing to declare per field. Tokens only narrow the scan: the exact SQL predicate, `scope_filter` included, still runs on the record of every row that a search returns. Ranges, negations, prefix and fuzzy matches are applied by that predicate alone, so combine them with an exact filter when one is available.
- **Observable retrieval via `execution`.** Every search response reports which vector path ran, whether fallback/degradation occurred, freshness (`indexed_write_seq`), calibration state, router decisions, and judge counts. No silent degradation.
- **Associative graph retrieval.** Records declare typed directed edges (`links: [{target_collection, target_external_id, relation}]`). Queries can opt into 2-hop Personalized PageRank (`graph: {hops: 2, ppr_alpha: 0.15}`) fused with BM25 and dense vectors.
- **Decision-Model Pre-Retrieval Routing & Pluggable Judge.** Split collection profiles into zero-egress `fast` UI typeahead vs `rag` agent retrieval. Rerank locally (`local_rerank` with query-embedded `Instruct:` steering), or opt specific collections into single-pass Decision Models via LiteLLM's native `POST /v1/decisions` (`gemini/gemini-decision-1`, TypeSafe Jev, or any `/v1/decisions` model) for both **pre-retrieval query routing** (dynamically choosing lexical/hybrid/semantic, recency, 2-hop graph, and judge gating) and **calibrated passage judging**, strictly gated behind admin-only `egress_allowed = true`.
- **Multi-issuer OIDC, delegated namespaces, row-level `scope_filter`, & Streamable HTTP MCP.** Verifies JWTs across static issuers (`DELPHI_OIDC_ISSUERS`) and dynamic issuer templates (`DELPHI_OIDC_ISSUER_PATTERNS`, e.g. `https://app.example.com/orgs/{org}|delphi`), supports per-collection and prefix-delegated grants (`namespace_grants` with `max_egress_allowed` caps so multi-tenant services lazily provision/delete isolated collections without global admin), enforces fail-closed row-level `scope_filter` JSONB predicates bound to verified `${jwt.*}` / `${iss.*}` claims across every read/SQL/cache path, enables CORS for direct browser instant-search, and serves read-only `/mcp` (`list_collections`, `search`, `get_record`, `get_context`, `sql_schema`, `sql_query`).
- **Safe analytical SQL + `delphi_score()` macros (zero CGO).** A pure-Go AST-allowlist PostgreSQL `SELECT`/`WITH` compiler exposes each collection's logical `field_schema` + `links` (never raw `records_cN` / `passage_bits_gN` partitions) on `POST /v1/collections/{col}/sql` and cross-collection `POST /v1/sql`, baking in `deleted = false` and mandatory `scope_filter` predicates, executing inside read-only transactions with `statement_timeout` + row/byte caps, and letting queries invoke `delphi_score(...)` backed by Delphi's own hybrid + Judge engine via `MATERIALIZED unnest()` CTEs.

---

## Benchmarks

### Storage & memory measurements

| Measurement | Result | Scope & caveats |
|---|---:|---|
| Benchmark PostgreSQL steady state | **322.6 MiB** | 259,000 synthetic passages + 10 populated BM25 partitions inside a 2 GiB cgroup cap |
| Split binary table (`passage_bits`) | **68 MB heap** *(189 MB w/ indexes)* | `56 kB` TOAST; fits comfortably inside `shared_buffers = 256MB` |
| Separate FP16 vector heap (`passage_vectors`) | **675 MB** | Touched only for top-K exact cosine rescoring (default `depth=160`; benchmarked at `480`) |
| Binary HNSW index storage avoided | **107 MB** | Eliminated along with HNSW build time and filter starvation |
| Idle Kubernetes pod baseline | **8–16 MiB Go + 98 MiB PG 18** | Observed via `kubectl top` on an empty cluster before corpus load; external inference excluded |

> **Production PostgreSQL RAM sizing (`pg_textsearch` compaction):** The 259k synthetic benchmark above runs inside a 2 GiB PG container (`322.6 MiB` steady state), and small/medium corpora run comfortably at 2 GiB. For large real-world full-text BM25 corpora whose `pg_textsearch` index exceeds ~1 GB (e.g. 250k–400k full emails or long documents), provision **4 GiB PostgreSQL RAM** (`shared_buffers=512MB`, `effective_cache_size=3GB`, `pg_textsearch.memory_limit=64MB`) so `pg_textsearch`'s background segment compaction has headroom to merge large L1/L2 segments without OOMing.

### PostgreSQL 18 vector showdown (259,000 synthetic passages · 2 vCPU · 2 GiB RAM)

```text
  Query embedding ──▶ Binary quantization ──▶ passage_bits (68 MB heap, Hamming + SQL filters)
                                                        │ top 480 candidates
                                                        ▼
                                              passage_vectors (FP16 exact cosine rescore) ──▶ Ranked hits
```

Measured with `cmd/m0-bench` (12 queries per selectivity bucket) on a hard-capped 2 vCPU / 2 GiB PostgreSQL 18 container across 10 partitioned collections ([full benchmark report](docs/m0-benchmark-report.md)):

| Vector stage latency (p95) | Co-located table | Split + Binary HNSW | **Delphi Split Exact (zero HNSW)** |
|---|---:|---:|---:|
| Unfiltered (100% eligible) | 562.6 ms | 54.5 ms | **37.8 ms** *(38.7 ms cold restart)* |
| 5% filter selectivity | 496.3 ms | 252.5 ms | **21.8 ms** *(11.6× faster than HNSW)* |
| 1% filter selectivity | 703.1 ms | 18.7 ms | **13.7 ms** |
| 0.1% filter selectivity | 849.2 ms | **3.2 ms** | 3.3 ms |
| 0.01% filter selectivity | — | **3.0 ms** | 28.9 ms |
| 4 concurrent queries (p50 / p95) | — | **32.0 ms** / 101.5 ms | 77.0 ms / **94.5 ms** |

Additional measured results:
- **Real-vector recall (separate dataset):** **99.60% Recall@10** and **96.10% Recall@120** at `depth=480` (**100.00% / 98.68%** at `depth=960`), measured on 25,000 deduplicated real 1024-d `qwen3-embedding:0.6b` vectors.
- **BM25 (`pg_textsearch 1.6.1`):** **2.7 ms p50 / 3.5 ms p95** across 10 populated partitions (`pg_textsearch.memory_limit=64MB`, `plan_cache_mode=force_custom_plan`).
- **Filtered BM25 (263,000 passages, PostgreSQL 19, warm, Apple silicon):** p50 against the same search on a text-only index, through Delphi's search engine. Reproduce with [`cmd/filter-bench`](cmd/filter-bench).

  | Records the filter matches | Text-only index | Filter tokens in the index |
  |---|---|---|
  | no filter | 14.4 ms | 14.0 ms |
  | 30,741 | 16.4 ms | 17.1 ms |
  | 6,384 | 57.5 ms | 17.2 ms |
  | 1,000 | 198 ms | 1.3 ms |
  | 49 | 1,217 ms | 0.9 ms |
  | 0 | 1,184 ms | 0.4 ms |

- **Facets & partition lifecycle:** **36 ms** faceted count aggregation; **112 ms** blue/green partition drop (`DETACH CONCURRENTLY + DROP TABLE`).

> *Methodology note:* Vector latencies measure the PostgreSQL retrieval stage only; embedding inference, cross-encoder/decision judging, and network hops add their own latency depending on model hardware.

---

## API

### Search caller-provided record vectors

Declare a vector space on collection creation to supply one vector per
record. The HTTP service stores it atomically with the record in a separate
pgvector table. It runs exact filtered search in PostgreSQL with no embedding
requests or model generation. [Write, query and versioning examples](docs/record-vectors.md)
cover cosine, signed inner products, hybrid fusion and scoped reference rows.
Collections created without this option keep their existing behavior.

### Search with observable `execution`

```bash
curl --fail-with-body -sS -X POST "$DELPHI_URL/v1/collections/notes/search" \
  -H "Authorization: Bearer $OIDC_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "query": "binary quantization recall",
    "mode": "hybrid",
    "target": "passages",
    "limit": 10,
    "where": {"field": "archived", "op": "eq", "bool_value": false},
    "facets": [{"field": "category"}],
    "explain": true
  }'
```

A hybrid search waits at most 5 s for query embeddings, in total for all its `queries`. After that it returns the keyword results with `degraded: true`, `degraded_reason: "embed_unavailable"` and, unless a judge abstains, `outcome: "degraded"`. A search whose mode ends up `semantic`, by request or by the query router, has no such limit and fails if embedding fails. A search whose caller cancels the request is answered and counted as `499`.

*Abbreviated response excerpt (unjudged hybrid search; full schema in [`api/openapi-3.0.json`](api/openapi-3.0.json)):*

```json
{
  "hits": [
    {
      "record_external_id": "notes/postgres-split-bits.md",
      "title": "Splitting Binary Vectors in PostgreSQL 18",
      "snippet": "Moving 1024-d binary quantized fingerprints...",
      "score": 0.894
    }
  ],
  "execution": {
    "outcome": "unjudged",
    "mode": "hybrid",
    "vector_path": "split_bits_exact",
    "degraded": false,
    "calibration_state": "none",
    "judged_count": 0,
    "freshness": {
      "indexed_write_seq": "1"
    }
  }
}
```

<details>
<summary><strong>Advanced search: typed filter AST, 2-hop associative graph, grouping, and profile-pinned Judge</strong></summary>

Configure `judge_provider` (`"local_rerank"`, `"decision"`, `"gemini_decision"`, or `"typesafe_jev"`) on a collection profile (`PUT /v1/collections/{col}`), then invoke that profile with per-query judge parameters:

```json
{
  "query": "snapshot isolation anomalies",
  "profile": "default",
  "mode": "hybrid",
  "target": "passages",
  "limit": 10,
  "where": {
    "and": [
      {"field": "archived", "op": "eq", "bool_value": false},
      {"field": "category", "op": "in", "strings": ["databases", "architecture"]}
    ]
  },
  "facets": [{"field": "category"}],
  "group_by": {"field": "record_external_id", "max_per_group": 2},
  "graph": {"hops": 2, "ppr_alpha": 0.15},
  "judge": {
    "mode": "answerability",
    "criteria": "Prefer passages citing concrete isolation levels or benchmarks",
    "max_candidates": 40,
    "deadline_ms": 4000
  }
}
```

</details>

### Decision Models via LiteLLM (`POST /v1/decisions`)

Delphi integrates with any LiteLLM-hosted Decision Model (`gemini/gemini-decision-1`, `typesafe/jev-latest`, OpenAI `luna`, etc.) through one unified provider-agnostic client ([`internal/judge/litellm_decision.go`](internal/judge/litellm_decision.go)):

- **Single-pass pre-retrieval query routing:** enable `use_router: true` on a collection profile (`PUT /v1/collections/{col}`) to classify each query before retrieval in one `/v1/decisions` call — dynamically selecting `lexical` vs `hybrid` vs `semantic`, turning on recency decay or 2-hop associative graph expansion when needed, and skipping the judge on clear exact-identifier matches. Hybrid queries overlap BM25 execution with query embedding, and router timeouts fail open to the profile's default mode.
- **Calibrated retrieval judging:** evaluates up to 128 candidate passages in a single forward pass with **zero generated output tokens**, returning calibrated `predicate` probabilities (`0..1`) or rubric `score` ratings. Split collections into a zero-egress `fast` profile (local hybrid + `ids_only` for sub-100ms UI typeahead) and a `rag` profile (routed + judged for AI agents and answer pipelines).
- **Declarative async `derived.*` auto-taggers:** `PUT /v1/collections/{col}/taggers` classifies newly indexed records in the background (`choice` or `predicate` questions), writing strictly into `records.derived` with rubric/model provenance without ever mutating source fields.
- **Strict egress boundary:** collections default to `egress_allowed = false`. External routers or judges on non-egress collections — and federated searches requesting an external `global_judge` when any contributing collection has `egress_allowed = false` — are rejected with `422`.

### Multi-Tenant Authz: Delegated Prefixes, Row-Level `scope_filter`, & Issuer Patterns

Delphi supports three composable authorization layers beyond static collection grants:

- **Delegated prefix grants (`PUT /v1/namespace-grants`):** Grant `read`, `write`, or `admin` (plus a `max_egress_allowed` cap) on a delimiter-terminated collection prefix (e.g. `daimyo.`). A delegated `admin` service can lazily provision (`PUT /v1/collections/daimyo.<org>.memory`) and tear down (`DELETE /v1/collections/daimyo.<org>.memory`) per-tenant collections with physical partition and BM25 IDF isolation — without global admin privileges or manual Terraform per tenant.
- **Fail-closed row-level `scope_filter`:** Attach an optional `scope_filter` (`FilterNode` AST) to any collection or namespace grant using verified JWT claim placeholders (`${jwt.sub}`, `${jwt.iss}`, `${jwt.roles}`, `${jwt.<claim>}`, `${iss.<param>}`). Missing or mismatched claims fail closed (`403`). Delphi unconditionally intersects `AND(scope_filter, req.Where)` across `search`, `federated`, `get_record` (`404` out-of-scope), `context`, `recommend`, `sql`, and MCP, and hashes the resolved scope into search/routing caches.
- **Dynamic OIDC issuer patterns (`DELPHI_OIDC_ISSUER_PATTERNS`):** Match per-tenant issuers such as `https://daimyo.home.shdr.ch/orgs/{org}|delphi` with single-segment path validation, lazy cached OIDC discovery, and `${iss.org}` claim binding.

```bash
# Delegate the `daimyo.` prefix (with per-org egress allowed) to a Kubernetes ServiceAccount:
curl --fail-with-body -sS -X PUT "$DELPHI_URL/v1/namespace-grants" \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "prefix": "daimyo.",
    "issuer": "https://oidc.k8s.home.shdr.ch",
    "principal_type": "subject",
    "principal_value": "system:serviceaccount:daimyo:daimyo",
    "permission": "admin",
    "max_egress_allowed": true
  }'

# Grant direct scoped reads where callers only see their own records:
curl --fail-with-body -sS -X PUT "$DELPHI_URL/v1/collections/daimyo.personal.recall/grants" \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "issuer": "https://auth.example.com/realms/main",
    "principal_type": "role",
    "principal_value": "member",
    "permission": "read",
    "scope_filter": {"field": "owner", "op": "eq", "string_value": "${jwt.sub}"}
  }'
```

### Safe Analytical SQL + `delphi_score()`

Run single-collection (`POST /v1/collections/{col}/sql`) or cross-collection (`POST /v1/sql`) read-only analytical SQL with `GROUP BY`, `DATE_TRUNC`, `JOIN`, CTEs, window functions, and hybrid search macros — compiled by a zero-CGO pure-Go AST allowlist over declared logical `field_schema` columns and `links` (never raw physical partitions):

```bash
# Inspect virtual tables, mapped field_schema columns, and example queries:
curl -sS "$DELPHI_URL/v1/collections/notes/sql/schema" \
  -H "Authorization: Bearer $OIDC_TOKEN"

# Single-collection aggregation combined with Delphi's hybrid/Judge search engine:
curl --fail-with-body -sS -X POST "$DELPHI_URL/v1/collections/notes/sql" \
  -H "Authorization: Bearer $OIDC_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT category, COUNT(*) AS hits, ROUND(AVG(delphi_score('\''binary vector selectivity'\''))::numeric, 3) AS avg_score FROM records WHERE delphi_score('\''binary vector selectivity'\'') > 0.4 GROUP BY category ORDER BY hits DESC LIMIT 10"
  }'
```

Every SQL query runs inside a `READ ONLY` PostgreSQL transaction (optionally routed to `DELPHI_READONLY_DATABASE_URL`) with mandatory `collection_id` + `deleted = false` + resolved `scope_filter` CTEs, `SET LOCAL statement_timeout` (default `2000ms`, max `5000ms`), strict AST/join/CTE/macro caps (max 3 distinct `delphi_score(...)` calls per query), and `max_rows` (cap `2000`) / `240 KiB` truncation.

### Agent RAG, Recommendations, Evals, and Generations

| Surface | Endpoint | What it does |
|---|---|---|
| **Namespace Grants** | `GET/PUT/DELETE /v1/namespace-grants` | Admin-managed prefix delegation (`daimyo.`) with `max_egress_allowed` caps and optional row-level `scope_filter`. |
| **Collection Lifecycle** | `PUT/DELETE /v1/collections/{col}` | Provision or cleanly drop partitioned collections (global admin or delegated prefix/collection `admin`). |
| **Analytical SQL** | `POST /v1/collections/{col}/sql`, `GET .../sql/schema`, `POST /v1/sql` | Zero-CGO AST-compiled read-only SQL over logical `field_schema` + `links` with `delphi_score(...)` macros and mandatory `scope_filter`. |
| **Federated Search** | `POST /v1/search/federated` | Cross-collection weighted RRF with per-collection reserves, `max_per_collection` diversity, and `egress_allowed` intersection on external `global_judge`. |
| **Tree-Aware Context** | `POST /v1/collections/{col}/context` | Expands hit chunks with neighboring chunks and parent records (`parent_external_id`, cycle-safe up to depth 4), fitted to `max_tokens`. |
| **Recommendations** | `POST /v1/collections/{col}/recommend` | Stateless seeds (`positive_external_ids`/`negative_external_ids`) or durable `feedback_events` Rocchio profiles + MMR diversity + novelty + optional `taste_rubric` Judge. |
| **Feedback & Evals** | `POST /v1/feedback`, `POST /v1/collections/{col}/eval` | Deduplicated interaction signals and server-side golden-set evaluation (`Recall@10`, `Recall@120`, `nDCG@10`, `MRR`, `zero_hit_rate`, `p50`/`p95`). |
| **Blue/Green Generations** | `POST /v1/collections/{col}/generations` | Dual-writes new embedding models into separate partitions, backfills at `P2`, atomically flips `/promote` (retaining the prior generation for rollback until `DELETE`), and retires old partitions via `DETACH CONCURRENTLY`. |
| **Sync Reconcile** | `POST /v1/collections/{col}/reconcile/sessions` | Write-sequence fenced, `COLLATE C` paged range-diff with `expected_count` and mass-delete guard. |
| **Streamable HTTP MCP** | `POST /mcp` | Read-only `list_collections`, `search`, `get_record`, `get_context`, `sql_schema`, and `sql_query` for MCP-compatible AI agents. |

---

## Clients

For in-process retrieval over application-owned immutable arrays, use the
[delphi-vectors Rust crate](native/delphi-vectors/). It provides signed
inner products, batched projections, filtered top-k, grouped selection and
optional quantized candidate generation. It runs without a server or database.
The Go server and HTTP clients build independently of the crate.

### One API. Five languages. Zero hand-maintained SDKs.

Delphi commits both its [OpenAPI 3.0.3 client-generation spec](api/openapi-3.0.json) (normalized: zero `oneOf`/`prefixItems`, decimal-string 64-bit fences for JavaScript safety, explicit error schemas) and its [OpenAPI 3.1 native spec](api/openapi-3.1.json), also served live at `/openapi-3.0.json`, `/openapi.json`, `/openapi.yaml`, and `/docs`.

| Language | Generator | Contract gate verification (`task m0:codegen`) |
|---|---|---|
| **Go** | `oapi-codegen` | Codegen + compile + live HTTP roundtrip |
| **TypeScript** | `openapi-typescript` + `openapi-fetch` | Codegen + strict `tsc --noEmit` + live HTTP roundtrip |
| **Python** | `openapi-python-client` | Codegen + wheel build + live HTTP roundtrip |
| **Rust** | `progenitor` | Codegen + `cargo` compile + live HTTP roundtrip |
| **Elixir** | `oapi_generator` | Codegen + strict compile + struct/module checks |

```bash
nix develop --command task m0:codegen
```

---

## Architecture

```mermaid
flowchart LR
  Clients["Apps · Browsers (OIDC+CORS) · MCP Agents"] --> Server

  subgraph Server["Delphi — Single Go Binary"]
    API["Huma HTTP/OpenAPI + Embedded UI (/)"]
    MCP["Streamable HTTP /mcp"]
    Auth["Multi-Issuer OIDC + Namespace Grants + Row scope_filter"]
    Search["Hybrid BM25 + Split-Bits + 2-Hop PPR + Recommend"]
    SQL["Pure-Go AST-Allowlist SQL + delphi_score() Macros"]
    Judge["Pre-Retrieval Router & Judge (local_rerank | LiteLLM /v1/decisions)"]
    Worker["CAS-Leased Worker (P0/P1/P2 Embed · Taggers · Eval)"]
  end

  Server --> PG["PostgreSQL 18\npg_textsearch BM25 · passage_bits (68 MB heap) · passage_vectors (FP16)\nLIST Partitions · Blue/Green Generations"]
  Server -. "optional mTLS" .-> NATS["NATS\ndelphi.record.indexed.<collection>"]
  Server -. "single API key" .-> GW["LiteLLM / OpenAI Gateway\n1024-d Embeddings · Reranker · /v1/decisions"]
```

- **Database isolation & zero-downtime swaps:** Collections and embedding generations use PostgreSQL `LIST` partitioning with leaf-level foreign keys so dropping a collection or retiring an old embedding generation is a fast `DETACH PARTITION CONCURRENTLY` + `DROP TABLE`.
- **Postgres tables become searchable with one SQL call:** [`pg_delphi`](extensions/pg_delphi/README.md) maps rows inside the writing transaction and publishes them through `pg_jetstream` onto the `delphi.ingest.*` / `delphi.control.*` JetStream contract. Postgres stays the source of truth, Delphi a rebuildable read model; outages only add lag. Producers set `Delphi-Source`, `Delphi-Produced-At` and `traceparent` headers, which feed `delphi_nats_ingest_lag_seconds{collection,source}` and continue the trace.
- **Event-driven workflows stay decoupled:** When `DELPHI_NATS_URL` is set, Delphi publishes `delphi.record.indexed.<collection>` messages to NATS (with optional mTLS) so downstream apps can build alerting, notifications, or percolator pipelines in the application layer.

---

## Deployment

- **Docker Compose (local dev):** [`docker-compose.yml`](docker-compose.yml) builds both Delphi and PostgreSQL 18 (`pgvector` + `pg_textsearch 1.6.1`).
- **Kubernetes + CloudNativePG (HA-ready):** [`chart/`](chart/) ships a hardened non-root (`UID 65532`, read-only rootfs, dropped capabilities) Helm chart with optional `replicaCount: 2+`, `podDisruptionBudget`, `podAntiAffinity`, `strategy`, and a private pod-only Prometheus metrics listener (`metrics.enabled: true`, `DELPHI_METRICS_ADDR=":9090"`, never exposed on the HTTP `Service`). Delphi pods are safe to run multi-replica: `/mcp` runs in stateless Streamable HTTP mode, startup migrations and partition DDL (`UpsertCollection`/`DeleteCollection`/`CreateGeneration`/`RetireGeneration`) serialize across replicas via PostgreSQL advisory locks, async workers coordinate with `FOR UPDATE SKIP LOCKED` + CAS leases, `delphi_readonly` least-privilege grants are reconciled automatically when that role exists, and `DELPHI_READONLY_DATABASE_URL` tolerates standby scaling/switchovers by falling back transparently to a primary `READ ONLY` transaction when the standby has zero ready endpoints. [`ops/postgres/Dockerfile`](ops/postgres/Dockerfile) builds a checksum-pinned CloudNativePG PostgreSQL 18 image with `pgvector` and `pg_textsearch 1.6.1`. Size PostgreSQL at `2 GiB` RAM for small/medium corpora, or `4 GiB` (`shared_buffers=512MB`, `pg_textsearch.memory_limit=64MB`) when hosting `1+ GB` `pg_textsearch` BM25 indexes (e.g. 250k+ full-text emails) to give background segment compaction ample headroom.

<details>
<summary><strong>Environment variables (binary defaults vs Docker Compose overrides)</strong></summary>

| Variable | Binary default | Purpose |
|---|---|---|
| `DELPHI_LISTEN_ADDR` | `:8080` | HTTP listen address |
| `DELPHI_METRICS_ADDR` | *(empty — disabled)* | Optional private Prometheus `/metrics` listen address (e.g. `:9090`; never served on `DELPHI_LISTEN_ADDR`) |
| `DELPHI_DATABASE_URL` | `postgres://delphi:delphi@127.0.0.1:5432/delphi?sslmode=disable` | PostgreSQL 18 DSN |
| `DELPHI_READONLY_DATABASE_URL` | *(empty — uses primary pool in `READ ONLY` tx)* | Optional dedicated read-only standby pool for analytical SQL (auto-falls back to primary `READ ONLY` tx if standby is unreachable) |
| `DELPHI_LITELLM_BASE_URL` | `http://localhost:4000` | OpenAI/LiteLLM-compatible gateway URL (`docker-compose.yml` defaults to `http://host.docker.internal:4000`) |
| `DELPHI_LITELLM_API_KEY` | *(empty)* | Scoped gateway key for embeddings, reranking, and `/v1/decisions` |
| `DELPHI_EMBED_MODEL` | `qwen3-embedding:0.6b` | 1024-d embedding model name on gateway |
| `DELPHI_RERANK_MODEL` | `qwen3-reranker-4b` | Local reranker model name on gateway |
| `DELPHI_DECISION_MODEL` | `gemini/gemini-decision-1` | Default Decision Model name for `POST /v1/decisions` |
| `DELPHI_OIDC_ISSUERS` | *(empty)* | Comma-separated `issuer\|audience` pairs for JWT verification |
| `DELPHI_OIDC_ISSUER_PATTERNS` | *(empty)* | Comma-separated `<issuer-template>\|<audience>` patterns (e.g. `https://daimyo.home.shdr.ch/orgs/{org}\|delphi`) for dynamic OIDC discovery |
| `DELPHI_ADMIN_PRINCIPALS` | *(empty)* | Comma-separated `issuer\|sub` or `role:<name>` admin principals |
| `DELPHI_CORS_ORIGINS` | *(empty)* | Comma-separated browser origins allowed for direct OIDC search |
| `DELPHI_NATS_URL` | *(empty)* | Optional NATS URL (`tls://...`) + `DELPHI_NATS_TLS_{CERT,KEY,CA}` |
| `DELPHI_NATS_INGEST_ENABLED` | `true` | Consume `delphi.ingest.<collection>.upsert\|delete` from JetStream stream `DELPHI_INGEST` (DLQ `DELPHI_INGEST_DLQ`) |
| `DELPHI_NATS_INGEST_CONCURRENCY` | `8` | Ingest workers; version fencing makes concurrent apply order-independent |
| `DELPHI_NATS_CONTROL_ENABLED` | `false` | Consume `delphi.control.<collection>.upsert\|delete\|reconcile` (stream `DELPHI_CONTROL`, serial): collection lifecycle and fenced reconcile from [pg_delphi](extensions/pg_delphi/README.md). Lets NATS-authorized publishers create collections |
| `OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | *(empty — tracing off)* | OTLP/HTTP trace export. HTTP server spans named by route, one span per search and per search step (`search.lexical`, `search.vector`, `search.judge`, …), per MCP tool call and per model request (which continues the trace), without query text, and one consumer span per JetStream message continuing the producer's `traceparent`, and `trace_id`/`span_id` on every log line. Standard `OTEL_*` variables apply |
| `DELPHI_FILTER_INDEX_INTERVAL` | `1m` | How often written records are checked into the filtered BM25 index. The first pass after an upgrade backfills existing collections and builds the index concurrently; searches use the previous index until it is ready. `0` disables |
| `DELPHI_INSECURE_DEV_AUTH` | `false` | Local dev only (`true` in `docker-compose.yml`); accepts `dev:<iss>\|<sub>\|<roles>[\|<json-claims>]` tokens |

</details>

---

## Development & Testing

All build, lint, benchmark, and codegen tools are pinned in [`flake.nix`](flake.nix) and exposed via [`Taskfile.yml`](Taskfile.yml):

```bash
# Run unit tests with race detector
nix develop --command task test

# Run the full 17-stage live PostgreSQL 18 integration test suite (Docker)
nix develop --command task test:e2e

# pg_delphi: SQL suites on PG19, and PG19 -> NATS 2.15 -> Delphi end to end
nix develop --command task pg-delphi:test
nix develop --command task pg-delphi:e2e

# Regenerate OpenAPI 3.0.3 & 3.1 specs and run the 5-language codegen gate
nix develop --command task m0:codegen

# Reproduce the 259k-passage PG 18 benchmark in a disposable 2 vCPU / 2 GiB container
nix develop --command task m0:bench
```

The live PostgreSQL 18 integration suite ([`internal/e2e/delphi_test.go`](internal/e2e/delphi_test.go)) runs in CI (GitHub Actions + GitLab CI) and verifies OIDC authz (`401`/`403`), collection & delegated `namespace_grants`, fail-closed row-level `scope_filter` + `${jwt.*}` / `${iss.*}` claim binding, dynamic issuer patterns, partitions & `DELETE /v1/collections/{col}`, slash-path IDs, version fencing, metadata-only zero-embed reuse, hybrid + 2-hop PPR graph + facets + Judge, keyset pagination, concurrent-write-safe reconcile, embedded UI, `/context`, `/feedback` + `/eval`, blue/green `/generations`, LiteLLM `/v1/decisions` + `derived.*` taggers, `/search/federated` + `egress_allowed` intersection (`422`), `/recommend`, single-collection and cross-collection analytical `/sql` + `delphi_score(...)` + security rejections, `/docs` + OpenAPI endpoints, and Streamable HTTP `/mcp` (including `sql_schema` and `sql_query`).

---

## License

[Apache-2.0](LICENSE)
