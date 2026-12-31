# delphi

**Self-hosted hybrid search, transient ranking, agent retrieval, analytical SQL, associative graph, change feeds, Decision-Model Judge, and recommendations — in one Go binary and PostgreSQL 18.**

[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
[![Go 1.26+](https://img.shields.io/badge/go-1.26%2B-00ADD8)](https://go.dev)
[![OpenAPI 3.0.3 & 3.1](https://img.shields.io/badge/openapi-3.0.3%20%26%203.1-6BA539)](api/openapi-3.0.json)

**322.6 MiB** PG steady state (259k passages) · **37.8 ms** vector p95 · **99.6%** Recall@10 (25k real vectors)

[Quickstart](#quickstart) · [Why Delphi](#why-delphi) · [Benchmarks](#benchmarks) · [API](#api) · [Clients](#clients) · [Architecture](#architecture) · [Testing](#development--testing)

---

**Self-hosted hybrid search and agent retrieval in one Go binary, backed by PostgreSQL 18. Search immediately with BM25 while embeddings build asynchronously.**

Delphi combines `pg_textsearch` BM25, physically split binary-quantized `pgvector` retrieval, caller-provided record vectors, field-scoped fuzzy/canonical matching, stateless transient candidate ranking, associative graph traversal with edge evidence, pluggable local reranking or Decision-Model judging, dimensional preference feedback & personalized recommendations, pure-Go regularized LTR, safe parameterized AST-compiled analytical SQL, honest semantic coverage reporting, cursor-resumable SSE change feeds, selective cancellable tagger backfills, multi-tenant delegated authz, and 17 Streamable HTTP MCP tools behind one typed HTTP API.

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
- **Strict, version-aware citations & honest coverage.** `context` and `context/pack` execute inside a single-statement MVCC snapshot (zero `BEGIN`/`ROLLBACK` overhead) and distinguish omitted `chunk_id` (document-level context), supplied-but-missing `chunk_id` (`status: "missing_passage"`), mismatched `expected_version`/`expected_content_hash` (`status: "stale_version"`), and center chunks evicted by budget (`status: "budget_exceeded"`). Every semantic operation (search, recommend, graph, SQL macros, and standalone `GET /v1/collections/{col}/coverage`) reports eligible, processed, excluded, unembedded, and capped counts so callers never mistake samples for exhaustive answers.
- **Multi-issuer OIDC, delegated namespaces, row-level `scope_filter`, & Streamable HTTP MCP.** Verifies JWTs across static issuers (`DELPHI_OIDC_ISSUERS`) and dynamic issuer templates (`DELPHI_OIDC_ISSUER_PATTERNS`, e.g. `https://app.example.com/orgs/{org}|delphi`), supports per-collection and prefix-delegated grants (`namespace_grants` with `max_egress_allowed` caps so multi-tenant services lazily provision/delete isolated collections without global admin), enforces fail-closed row-level `scope_filter` JSONB predicates bound to verified `${jwt.*}` / `${iss.*}` claims across every read/SQL/graph/change-feed/cache path, rejects path-traversal media URIs, enables CORS for direct browser instant-search, and serves 17 tools on stateless `/mcp` (read-only retrieval/SQL/graph/ranking/changes plus explicit permissioned feedback actions).
- **Safe parameterized analytical SQL + `delphi_score()` macros (zero CGO).** A pure-Go AST-allowlist PostgreSQL `SELECT`/`WITH` compiler exposes each collection's logical `field_schema` + `links` (never raw `records_cN` / `passage_bits_gN` partitions) on `POST /v1/collections/{col}/sql` and cross-collection `POST /v1/sql`, baking in `deleted = false` and mandatory `scope_filter` predicates, supporting typed `:name` native parameter binds (preserving PostgreSQL `::` casts and `kind: "null"` timestamp filters, rejecting missing/unused/mistyped params), executing inside read-only transactions with `statement_timeout` + row/byte caps, and letting queries invoke `delphi_score(...)` backed by Delphi's own hybrid + Judge engine via `MATERIALIZED unnest()` CTEs.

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

### Transient candidate ranking (`POST /v1/rank`)

Rank up to 128 arbitrary, unindexed candidates (text, inline base64 images, structured attributes) against personal preferences, weighted rubric criteria, and deterministic dealbreakers without creating a collection:

- **Zero persistence & zero cache:** candidates are never written to PostgreSQL and model calls force `NoCache = true`.
- **Explicit egress & media controls:** defaults to `egress_policy: "local_only"` (`allow_external` requires global admin), accepts inline base64 images only (rejecting caller-supplied `image_uri` to prevent cross-tenant SSRF/credentialed fetch), and sets a `24 MiB` body limit.
- **Honest per-item decisions:** validates rubric limits/dealbreaker ops (failing closed on unparseable values), checks `Judge.SupportsImages()` before attaching images, abstains candidates with no usable content, and supports `abstain_below`, `min_margin`, and `on_failure: "abstain" | "error"`.

```bash
curl --fail-with-body -sS -X POST "$DELPHI_URL/v1/rank" \
  -H "Authorization: Bearer $OIDC_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "query": "waterproof winter chelsea boots",
    "provider": "local_rerank",
    "candidates": [
      {"id": "boot-a", "title": "Matte Black Chelsea", "text": "Waterproof lug sole", "attributes": {"price": "420"}},
      {"id": "boot-b", "title": "Suede Slip-On", "text": "Fair weather sole", "attributes": {"price": "590"}}
    ],
    "rubric": {
      "criteria": [{"name": "price", "weight": 1}],
      "dealbreakers": [{"field": "price", "op": "gt", "value": "500"}]
    }
  }'
```

### Safe Analytical SQL + `delphi_score()`

Run single-collection (`POST /v1/collections/{col}/sql`) or cross-collection (`POST /v1/sql`) read-only analytical SQL with typed `:name` parameters, `GROUP BY`, `DATE_TRUNC`, `JOIN`, CTEs, window functions, and hybrid search macros — compiled by a zero-CGO pure-Go AST allowlist over declared logical `field_schema` columns and `links` (never raw physical partitions):

```bash
# Inspect virtual tables, mapped field_schema columns, and example queries:
curl -sS "$DELPHI_URL/v1/collections/notes/sql/schema" \
  -H "Authorization: Bearer $OIDC_TOKEN"

# Parameterized query (native $N binds, preserves :: casts, supports NULL timestamp filters):
curl --fail-with-body -sS -X POST "$DELPHI_URL/v1/collections/notes/sql" \
  -H "Authorization: Bearer $OIDC_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sql": "SELECT category, COUNT(*) AS hits, ROUND(AVG(delphi_score('\''binary vector selectivity'\''))::numeric, 3) AS avg_score FROM records WHERE (:since IS NULL OR updated_at >= :since) AND category = :cat GROUP BY category ORDER BY hits DESC LIMIT 10",
    "params": {
      "since": {"kind": "null"},
      "cat": {"kind": "string", "string_value": "databases"}
    }
  }'
```

Every SQL query runs inside a `READ ONLY` PostgreSQL transaction (optionally routed to `DELPHI_READONLY_DATABASE_URL`) with mandatory `collection_id` + `deleted = false` + resolved `scope_filter` CTEs, native `$N` parameter binding (rejecting missing, unused, or mistyped parameters while keeping identifiers outside parameterization), `SET LOCAL statement_timeout` (default `2000ms`, max `5000ms`), strict AST/join/CTE/macro caps (max 3 distinct `delphi_score(...)` calls per query), `max_rows` (cap `2000`) / `240 KiB` truncation, and per-macro coverage disclosure (`eligible`, `processed`, `excluded`, `unembedded`, `capped`, `exhaustive`).

### Full API Surface

| Surface | Endpoint | What it does |
|---|---|---|
| **Health & Specs** | `GET /healthz`, `GET /readyz`, `GET /openapi-3.0.json`, `GET /openapi.json`, `GET /openapi.yaml`, `GET /docs`, `GET /` | Liveness/DB readiness probes, OpenAPI 3.0.3/3.1 specs (including SSE change stream), Stoplight Elements reference, and embedded playground UI. |
| **Namespace Grants** | `GET/PUT/DELETE /v1/namespace-grants` | Admin-managed prefix delegation (`daimyo.`) with `max_egress_allowed` caps and optional row-level `scope_filter`. |
| **Collection Lifecycle** | `GET /v1/collections`, `GET/PUT/DELETE /v1/collections/{col}`, `GET .../grants`, `POST/DELETE .../grants`, `GET .../epochs` | List/inspect/provision/drop partitioned collections, manage collection grants & `scope_filter`, and inspect source epochs. |
| **Records & Reconcile** | `POST .../records/upsert`, `POST .../records/batch`, `POST .../records/lookup`, `GET/DELETE .../records/{external_id}`, `POST .../records/delete`, `POST .../reconcile/sessions`, `POST .../{session_id}/pages`, `POST .../{session_id}/commit` | Version-fenced single/batch writes (optional `chunks` with unique producer-supplied `chunk_id`, `links` with `evidence`, caller-provided record vectors, `skip_embedding`), lookups, tombstones, and `COLLATE C` paged range-diff reconcile with mass-delete guard. |
| **Search & Ranking** | `POST .../search`, `POST /v1/search/federated`, `POST /v1/rank`, `POST .../recommend` | Hybrid BM25 + split-bits + optional `query_media`/image-as-query + `include_media` + `modalities` + `typo_tolerance`/`prefix` + `stance` + `mmr_diversity`/`max_per_source` + scoped/disjunctive `facets` + `group_by` + `explain`; federated weighted RRF with `egress_allowed` intersection; stateless transient candidate ranking; dimensional taste recommendations. |
| **Strict Context & Packing** | `POST .../context`, `POST .../context/pack` | Single-hit and batch (up to 50 hits) context assembly in a single-statement MVCC snapshot with cross-hit chunk/ancestor dedupe, center-first reservation, exact `chunk_id` resolution, version/hash fences, and explicit `resolved \| missing_passage \| stale_version \| not_found \| budget_exceeded` statuses. |
| **Coverage & Analytics** | `GET .../coverage`, `GET/POST .../analytics`, `GET /v1/stats`, `GET .../ingest-status`, `POST /v1/admin/ingest/dlq/redrive` | Freshness/embedding coverage (`exact=true\|false`, tenant-scoped for scoped callers, monotonic `indexed_write_seq`), search latency/zero-hit analytics, admin queue stats, per-collection JetStream ingest status, and DLQ redrive. |
| **Analytical SQL** | `POST .../sql`, `GET .../sql/schema`, `POST /v1/sql` | Zero-CGO AST-compiled read-only SQL with typed `:name` binds over logical `field_schema` + `links`, `delphi_score(...)` / neighbor macros, mandatory `scope_filter`, and coverage disclosure. |
| **Change Feed & SSE** | `POST .../changes`, `GET .../changes/stream` | Permission-aware, restore-safe cursor (`<epoch>:<txid>:<seq>`) change feed for `upsert`, `delete`, `semantic_ready`, `derived_updated`, and `rubric_invalidated`. `409 Conflict` on epoch mismatch; evaluates `pre_row` on deletes (full tombstones to owners, zero signal to foreign tenants); SSE honors `Last-Event-ID`, emits `event: cursor` on filtered pages so streams never stall on foreign traffic, and emits `event: stream_closed` on terminal conditions. |
| **Graph Exploration** | `POST /v1/graph/neighbors`, `POST /v1/graph/path`, `POST /v1/graph/subgraph` | Direct neighbor/backlink traversal, bounded shortest BFS path (`≤4` hops), and visualization-ready bounded subgraphs with edge provenance `evidence`, SQL-pushed per-hop `MandatoryFilter` on both endpoints (zero scan-budget exhaustion from hidden edges), and honest coverage. |
| **Fuzzy Fields & Entities** | `POST .../fields/{field}/match`, `POST .../entities/batch`, `DELETE .../entities/{field}/{canonical_id}`, `POST/GET .../fields/reindex`, `GET .../fields/reindex/{run_id}` | Field-scoped exact/prefix/substring/trigram matching with canonical alias resolution, cursor pagination, and online keyset field reindexing. |
| **Dimensional Feedback & LTR** | `POST /v1/feedback`, `PUT /v1/feedback/{interaction_id}`, `POST /v1/feedback/{interaction_id}/retract`, `POST .../ltr/train`, `GET .../ltr/models`, `POST .../ltr/models/{version}/promote` | Per-principal (`issuer, subject, interaction_id`) feedback ledger separated into `relevance \| taste \| intent \| outcome` with polarity validation, `context_tags`/`context_key`, expiration, atomic correction (`supersedes_id`), and audit-preserving retract; pure-Go regularized LTR trained on relevance signals with gated promotion. |
| **Evals & Generations** | `PUT .../eval/sets/{name}`, `POST/GET .../eval`, `GET .../eval/{run_id}`, `GET/POST .../generations`, `POST .../generations/{gen}/promote`, `DELETE .../generations/{gen}` | Golden-set evaluation (`Recall@10`, `Recall@120`, `nDCG@10`, `MRR`, `zero_hit_rate`, `p50`/`p95`) and blue/green embedding generation dual-writes, atomic `/promote`, rollback retention, and `DETACH CONCURRENTLY` retirement. |
| **Taggers & Backfills** | `PUT .../taggers`, `POST .../taggers/stale`, `POST/GET .../taggers/backfills`, `GET .../taggers/backfills/{run_id}`, `POST .../taggers/backfills/{run_id}/cancel`, `POST .../derived/override` | Declarative async `derived.*` taggers, stale detection (`rubric_rev`, `model_rev`, `source_version`, `source_epoch` — legacy rows without `source_epoch` stay fresh), selective cancellable backfills (`pending\|running\|retrying\|completed\|failed\|cancelled`), live `rubric_rev` superseding/publish fencing, and manual override protection (`source: "manual"`). |
| **Streamable HTTP MCP** | `POST /mcp` | 17 stateless tools: `list_collections`, `search` (including `query_media`, `facets`, `group_by`, `explain`, `stance`, `include_media`, `typo_tolerance`, `prefix`), `get_record`, `get_context`, `pack_context`, `sql_schema`, `sql_query`, `match_field`, `rank_candidates`, `recommend`, `collection_coverage`, `record_feedback`, `retract_feedback`, `list_changes`, `graph_neighbors`, `graph_path`, and `graph_subgraph`. Uses decimal-string `version` fields, preserves `expand_neighbors: 0`, and shares `"anonymous"` unauth fallback with HTTP. |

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
    API["Huma HTTP/OpenAPI + SSE + Embedded UI (/)"]
    MCP["Streamable HTTP /mcp (17 tools)"]
    Auth["Multi-Issuer OIDC + Namespace Grants + Row scope_filter"]
    Search["Hybrid BM25 + Split-Bits + Record Vectors + Fuzzy + Graph + Rank + Recommend + LTR"]
    SQL["Pure-Go AST-Allowlist Parameterized SQL + delphi_score() Macros"]
    Judge["Pre-Retrieval Router & Judge (local_rerank | LiteLLM /v1/decisions)"]
    Worker["CAS-Leased Worker (P0/P1/P2 Embed · Enrich · Taggers · Backfill · Reindex · Eval · LTR)"]
  end

  Server --> PG["PostgreSQL 18\npg_textsearch BM25 · passage_bits (68 MB heap) · passage_vectors (FP16)\nChange Feed · Feedback Ledger · LIST Partitions · Blue/Green Generations"]
  Server -. "optional mTLS + L2 KV" .-> NATS["NATS / JetStream\ndelphi.ingest.* · delphi.control.* · L2 Embed/Route Cache · delphi.record.indexed.*"]
  Server -. "single API key" .-> GW["LiteLLM / OpenAI Gateway\n1024-d Embeddings · Reranker · Vision/ASR · /v1/decisions"]
```

- **Database isolation & zero-downtime swaps:** Collections and embedding generations use PostgreSQL `LIST` partitioning with leaf-level foreign keys so dropping a collection or retiring an old embedding generation is a fast `DETACH PARTITION CONCURRENTLY` + `DROP TABLE`.
- **Postgres tables become searchable with one SQL call:** [`pg_delphi`](extensions/pg_delphi/README.md) maps rows inside the writing transaction and publishes them through `pg_jetstream` onto the `delphi.ingest.*` / `delphi.control.*` JetStream contract. Postgres stays the source of truth, Delphi a rebuildable read model; outages only add lag. Producers set `Delphi-Source`, `Delphi-Produced-At` and `traceparent` headers, which feed `delphi_nats_ingest_lag_seconds{collection,source}` and continue the trace.
- **Event-driven workflows stay decoupled:** When `DELPHI_NATS_URL` is set, Delphi publishes `delphi.record.indexed.<collection>` messages to NATS (with optional mTLS), optionally shares embed/route L2 caches over JetStream KV (`DELPHI_CACHE_KV_ENABLED`), and exposes a durable, cursor-resumable, permission-aware PostgreSQL change feed (`POST /v1/collections/{col}/changes`, `GET /v1/collections/{col}/changes/stream`) covering `upsert`, `delete`, `semantic_ready`, `derived_updated`, and `rubric_invalidated`.
- **Database migrations (`sql/0001`–`0020`):** Applied automatically on startup under PostgreSQL advisory locks. **Rollout notes for large existing databases:** migration `0013_passage_chunk_id_unique.sql` adds a unique constraint on `(collection_id, set_id, chunk_id)` and intentionally fails loudly on legacy duplicate `chunk_id` rows — verify zero duplicates and consider building unique indexes `CONCURRENTLY` per partition beforehand; migration `0020_graph_weight_indexes.sql` adds `record_links_{src,dst}_weight_idx` (consider `CREATE INDEX CONCURRENTLY` on very large `record_links` tables). Deploy updated workers before enabling `tagger_backfill` runs (unknown `job_kind` values now fail terminally rather than falling through to the embed path).
- **Auxiliary binaries & docs:** [`cmd/delphi`](cmd/delphi) (server + `--dump-openapi-30` / `--dump-openapi-31`), [`cmd/delphi-stub`](cmd/delphi-stub) (codegen contract stub), [`cmd/filter-bench`](cmd/filter-bench) (filtered BM25 benchmark), [`cmd/m0-bench`](cmd/m0-bench) (259k-passage PG 18 benchmark), [`cmd/m0-model-probe`](cmd/m0-model-probe) (live reranker/embedding probe), [`docs/ROADMAP.md`](docs/ROADMAP.md), [`docs/record-vectors.md`](docs/record-vectors.md), and [`docs/m0-benchmark-report.md`](docs/m0-benchmark-report.md).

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
| `DELPHI_DB_MAX_CONNS` | `16` | Maximum connections on primary PostgreSQL pool |
| `DELPHI_READONLY_DATABASE_URL` | *(empty — uses primary pool in `READ ONLY` tx)* | Optional dedicated read-only standby pool for analytical SQL (auto-falls back to primary `READ ONLY` tx if standby is unreachable) |
| `DELPHI_LITELLM_BASE_URL` | `http://localhost:4000` | OpenAI/LiteLLM-compatible gateway URL (`docker-compose.yml` defaults to `http://host.docker.internal:4000`) |
| `DELPHI_LITELLM_API_KEY` | *(empty)* | Scoped gateway key for embeddings, reranking, vision/ASR enrichment, and `/v1/decisions` |
| `DELPHI_EMBED_DIRECT_BASE_URL` | *(empty)* | Optional direct TEI/llama-swap URL bypassing LiteLLM for text-only bulk embeddings |
| `DELPHI_EMBED_DIRECT_MODELS` | *(empty)* | Comma-separated `alias=upstream_id` map for direct text-only embedding bypass |
| `DELPHI_EMBED_ENCODING_FORMAT` | *(empty)* | Optional `float` or `base64` embedding wire format (`base64` cuts payload size ~4×) |
| `DELPHI_EMBED_MODEL` | `qwen3-embedding:0.6b` | 1024-d embedding model name on gateway |
| `DELPHI_EMBED_MODEL_ID` | `qwen3-0.6b-q8-1024d-v1` | Persisted embedding model revision identifier used for generation/reuse scoping |
| `DELPHI_RERANK_MODEL` | `qwen3-reranker-4b` | Local reranker model name on gateway |
| `DELPHI_VISION_MODEL` | `qwen3.8-flash-next` | Optional vision model for async multimodal enrichment |
| `DELPHI_ASR_MODEL` | `qwen3-asr-0.6b` | Optional ASR model for async audio/video enrichment |
| `DELPHI_DECISION_MODEL` | `gemini/gemini-decision-1` | Default Decision Model name for `POST /v1/decisions` |
| `DELPHI_TYPESAFE_JEV_MODEL` | `typesafe/jev-latest` | Optional Decision Model alias (`typesafe_jev`) |
| `DELPHI_OIDC_ISSUERS` | *(empty)* | Comma-separated `issuer\|audience` pairs for JWT verification |
| `DELPHI_OIDC_ISSUER_PATTERNS` | *(empty)* | Comma-separated `<issuer-template>\|<audience>` patterns (e.g. `https://daimyo.home.shdr.ch/orgs/{org}\|delphi`) for dynamic OIDC discovery |
| `DELPHI_ADMIN_PRINCIPALS` | *(empty)* | Comma-separated `issuer\|sub` or `role:<name>` admin principals |
| `DELPHI_CORS_ORIGINS` | *(empty)* | Comma-separated browser origins allowed for direct OIDC search |
| `DELPHI_NATS_URL` | *(empty)* | Optional NATS URL (`tls://...`) + `DELPHI_NATS_TLS_{CERT,KEY,CA}` |
| `DELPHI_NATS_INGEST_ENABLED` | `true` | Consume `delphi.ingest.<collection>.upsert\|delete` from JetStream stream `DELPHI_INGEST` (DLQ `DELPHI_INGEST_DLQ`) |
| `DELPHI_NATS_INGEST_CONCURRENCY` | `8` | Ingest workers; version fencing makes concurrent apply order-independent |
| `DELPHI_NATS_CONTROL_ENABLED` | `false` | Consume `delphi.control.<collection>.upsert\|delete\|reconcile` (stream `DELPHI_CONTROL`, serial): collection lifecycle and fenced reconcile from [pg_delphi](extensions/pg_delphi/README.md). Lets NATS-authorized publishers create collections |
| `DELPHI_CACHE_KV_ENABLED` | `true` | Enable shared NATS JetStream KV L2 embed and route caches (when NATS is configured) |
| `DELPHI_CACHE_KV_REPLICAS` | `1` | Replication factor for JetStream KV L2 cache buckets (1–5) |
| `DELPHI_WORKER_ENABLED` | `true` | Enable background CAS-leased worker loop |
| `DELPHI_WORKER_POLL_MS` | `500` | Worker idle poll interval in milliseconds |
| `DELPHI_WORKER_CONCURRENCY` | `2` | Concurrent worker goroutines (1–16) |
| `DELPHI_WORKER_EMBED_BATCH_JOBS` | `16` | Max embedding jobs coalesced per batch call (1–64) |
| `DELPHI_ENRICH_CONCURRENCY` | `2` | Concurrent multimodal enrichment semaphore cap (1–8) |
| `DELPHI_MEDIA_ALLOWED_PREFIXES` | *(empty)* | Comma-separated URL prefixes permitted for server-side media fetching (dot-segments/`%2e`/`\` always rejected) |
| `DELPHI_MEDIA_MAX_BYTES` | `20971520` | Max fetched media size in bytes (20 MiB) |
| `DELPHI_MEDIA_AUTH_BEARER` | *(empty)* | Optional Bearer token sent to allowlisted media origins |
| `DELPHI_MAX_BATCH_BYTES` | `8388608` | Max request body size for `/records/batch` (8 MiB) |
| `DELPHI_BATCH_CONCURRENCY` | `6` | Parallel per-item workers inside `/records/batch` |
| `DELPHI_TTL_SWEEP_INTERVAL` | `15m` | Interval for automatic expired-record TTL sweeping (`0`/`off` disables) |
| `DELPHI_TTL_SWEEP_BATCH_SIZE` | `500` | Records tombstoned per TTL sweep batch (1–10000) |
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

# Formal verification (exhaustive Go model, rapid, fuzz seeds, Quint simulation + mutation checks)
nix develop --command task verify
nix develop --command task verify:deep   # nightly bound + Apalache BMC (requires JVM)

# pg_delphi: SQL suites on PG19, PG19 -> NATS 2.15 -> Delphi E2E, and reproducible tarball packaging
nix develop --command task pg-delphi:test
nix develop --command task pg-delphi:e2e
nix develop --command task pg-delphi:package

# Regenerate OpenAPI 3.0.3 & 3.1 specs and run the 5-language codegen gate
nix develop --command task m0:openapi
nix develop --command task m0:codegen

# Probe live LiteLLM / llama-swap reranker and multimodal embeddings
nix develop --command task m0:probe-models

# Reproduce the 259k-passage PG 18 benchmark in a disposable 2 vCPU / 2 GiB container
nix develop --command task m0:bench
```

The live PostgreSQL 18 integration suites ([`internal/e2e/delphi_test.go`](internal/e2e/delphi_test.go) and [`internal/e2e/improvements_test.go`](internal/e2e/improvements_test.go)) run in CI (GitHub Actions + GitLab CI) and verify OIDC authz (`401`/`403`), collection & delegated `namespace_grants`, fail-closed row-level `scope_filter` + `${jwt.*}` / `${iss.*}` claim binding, dynamic issuer patterns, partitions & `DELETE /v1/collections/{col}`, slash-path IDs, version fencing, metadata-only zero-embed reuse, hybrid + 2-hop PPR graph + facets + Judge, keyset pagination, concurrent-write-safe reconcile, embedded UI, strict `/context` + `/context/pack` (`missing_passage`, `stale_version`, `budget_exceeded`, center reservation, single-statement MVCC snapshot), honest `/coverage` (tenant-scoped, monotonic `indexed_write_seq`), dimensional `/feedback` (per-principal uniqueness, polarity, atomic correction, retract, expiry, taste isolation), `/eval`, blue/green `/generations`, LiteLLM `/v1/decisions` + `derived.*` taggers + stale detection + cancellable backfills + manual overrides + rubric publish fencing, `/search/federated` + `egress_allowed` intersection (`422`), `/recommend`, stateless `/v1/rank` (zero persistence, `NoCache=true`, egress control, no `image_uri`), parameterized single- and cross-collection `/sql` + `:name` binds + `NULL` timestamp filters + `delphi_score(...)`, cursor-resumable `/changes` + SSE `/changes/stream` (zero-leak foreign deletes, `>100` filtered page advance, `409` epoch mismatch), per-hop `/graph/{neighbors,path,subgraph}` with SQL pushdown, `/docs` + OpenAPI endpoints, and all 17 Streamable HTTP `/mcp` tools. Release binaries and client packages are built with [`scripts/build-release.sh`](scripts/build-release.sh) and [`scripts/publish-clients.sh`](scripts/publish-clients.sh).

---

## License

[Apache-2.0](LICENSE)
