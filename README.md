# delphi

**Unified Search, Agent RAG, Associative Graph, and Personal Recommendations — in one Go binary and one 2 GiB PostgreSQL 18 cluster.**

`delphi` is a self-hosted search and retrieval platform designed for applications that want **Algolia-grade instant search** (facets, snippets, sort, cursor pagination, direct browser OIDC access) **and** **2026/2027-class RAG** (hybrid BM25 + dense semantic retrieval, pluggable Decision-Model judging, associative graph traversal, and personal recommendations) — without paying a 12 GiB JVM tax or rewriting RAG pipelines across five languages.

---

## Why `delphi`?

| Problem in typical stacks | How `delphi` solves it |
|---|---|
| Re-implementing chunking, embeddings, BM25, and reranking in every app | **One OpenAPI 3.0.3 / 3.1 contract** with auto-generated typed clients for **Go, TypeScript, Python, Rust, and Elixir** — plus read-only **MCP**. |
| OpenSearch / Elasticsearch eating 10–12 GiB of JVM heap | **~323 MiB steady Postgres RAM** (`1.125 GiB req / 2.25 GiB lim` total envelope across Go + CNPG PG 18) with Barman S3 PITR. |
| HNSW graph indexes starving under filters and eating hundreds of MBs of RAM | **Physically split `passage_bits` (1-bit fingerprints, ~68 MB) + `passage_vectors` (FP16 rescore)** — **zero HNSW indexes in v1**, faster than HNSW on both unfiltered and filtered queries, with **99.6% exact Recall@10**. |
| Keyword search blocking on slow GPU embedding queues | **Single ACID write transaction:** `records` + `passage_sets` + `passages` + `jobs` commit together. BM25 keyword search is **live immediately on commit**; embeddings run asynchronously under strict P0/P1/P2 GPU backpressure. |
| Silent degradation and opaque relevance floats | Every response carries explicit **`execution` metadata** (`outcome`, `vector_path`, `calibration_state`, `degraded_reason`, `freshness`, per-stage timings) plus optional per-hit **`explain`**. |
| Uncalibrated cross-encoder cutoffs & agent hallucinations | Pluggable **`Judge` stage** supporting local `qwen3-reranker-4b` (default, zero egress, query-embedded `Instruct:` steering) and opt-in Decision Models (**`gemini-decision-1`**, **`typesafe_jev`**) gated behind admin-only `egress_allowed`. |
| Static API keys leaking in frontend instant-search UIs | **Multi-issuer OIDC JWT** (`go-oidc/v3`) with declarative `collection_grants` (`subject`/`role` × `read`/`write`/`admin`) + CORS for direct browser search. |

---

## Measured M0 Benchmarks (Real Hardware & Data)

Before writing v1 application code, every architectural bet was benchmarked on a **hard-capped `2 GiB RAM / 2 vCPU` PostgreSQL 18** instance (`pg_textsearch 1.6.1`, `pgvector 1.0.0`, `shared_buffers=256MB`, `max_parallel_workers_per_gather=0`, 10 populated partitions / 20 BM25 indexes, **259,000 passages**) and against **25,000 real deduplicated `qwen3-embedding:0.6b` vectors** ([full M0 report](docs/m0-benchmark-report.md)):

| Workload | Co-Located Control | **Delphi Split Exact (Zero HNSW)** | Split + Binary HNSW |
|---|---:|---:|---:|
| Vector heap / TOAST (259k rows) | 674 MB / 55 MB TOAST | **68 MB / 56 kB TOAST** | +107 MB index (7m 45s build) |
| 100% unfiltered vector leg (p95) | 562.6ms | **37.8ms** (38.7ms post-restart) | 54.5ms |
| 5% filtered vector leg (p95) | 496.3ms | **21.8ms** (**11× faster**) | 252.5ms |
| 1% / 0.1% filtered vector leg (p95) | 703ms / 849ms | **13.7ms / 3.3ms** | 18.7ms / 3.2ms |
| 4 concurrent queries (2 vCPU) | — | **p50 77.0ms / p95 94.5ms** | p50 32.0ms / p95 101.5ms |
| Real `qwen3-embedding:0.6b` Recall (`depth=480`) | — | **99.60% R@10 / 96.10% R@120** | — |
| `pg_textsearch 1.6.1` BM25 (10 partitions) | — | **p50 2.7ms / p95 3.5ms** | — |
| PG 18 container memory (steady) | — | **322.6 MiB / 2 GiB (15.8%)** | 551.9 MiB build peak |
| 5-language OpenAPI 3.0.3 codegen + roundtrip | — | **5/5 PASS** (Go, TS, Py, Rust, Elixir) | — |

---

## Architecture

```mermaid
flowchart LR
  subgraph callers["Callers"]
    apps["Backend SDKs<br/>(Go · TS · Python · Rust · Elixir)"]
    web["Browser Instant Search<br/>(OIDC JWT + CORS, Algolia-style)"]
    mcp["AI Agents<br/>(Read-Only /mcp via Meridian)"]
  end

  subgraph delphi["delphi (Go, Huma v2, 128Mi/256Mi)"]
    auth["Multi-Issuer OIDC + Collection Grants"]
    api["OpenAPI 3.0.3 / 3.1 HTTP + /mcp"]
    engine["Hybrid Engine<br/>BM25 · Split Bits · FP16 · RRF · PPR Graph"]
    judge["Pluggable Judge Stage<br/>(local_rerank | gemini_decision | typesafe_jev)"]
    worker["CAS-Leased Async Worker (P0/P1/P2)"]
  end

  subgraph pg["CNPG PostgreSQL 18 (1Gi/2Gi, ceph-rbd, Barman S3 PITR)"]
    parts["LIST Partitions (records · passage_sets · passages)<br/>Split passage_bits (68MB) + passage_vectors (675MB)<br/>record_links (Associative Graph)"]
  end

  subgraph models["Models & Events"]
    local["Local GPU (LiteLLM / llama-swap)<br/>qwen3-embedding:0.6b · qwen3-reranker-4b<br/>qwen3.8-flash-next (vision) · qwen3-asr-0.6b"]
    cloud["Opt-in Decision Models<br/>gemini-decision-1 · typesafe_jev<br/>(admin egress_allowed=true only)"]
    nats["NATS JetStream<br/>delphi.record.indexed"]
  end

  apps & web & mcp --> auth --> api
  api --> engine --> pg
  api --> judge
  judge -->|"default (zero egress)"| local
  judge -->|"opt-in"| cloud
  worker --> pg
  worker --> local
  worker -.->|"M1.5"| nats
```

---

## Core API Walkthrough

Every route authenticates via `Authorization: Bearer <OIDC-JWT>` and returns RFC 9457 `application/problem+json` errors.

### 1. Index a Record (Keyword-Live Immediately, Async Embeddings)
Supports both path-keyed (`/records/{id}`) and body-keyed (`/records/upsert`, ideal for file paths like `notes/health/dentist.md`):

```bash
curl -X POST https://delphi.home.shdr.ch/v1/collections/orion.notes/records/upsert \
  -H "Authorization: Bearer $OIDC_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "external_id": "notes/arch/search-postmortem.md",
    "source_epoch": "epoch-1",
    "version": "42",
    "content_hash": "sha256:9f86d08...",
    "meta_hash": "sha256:4b22777...",
    "title": "Why we moved off Meilisearch",
    "text": "LMDB mmap saturated Ceph OSD IOPS at 180ms p99...",
    "fields": { "source_kind": "note", "is_bulk": "false" },
    "tags": ["architecture", "postgres"],
    "links": [
      { "target_collection": "mnemo.messages", "target_external_id": "msg_991", "relation": "cites" }
    ]
  }'
```

- **Version fencing:** `version < stored` → `ignored_stale`; `version == stored` with matching hashes → `unchanged`; `version == stored` with differing `content_hash` → `409 Conflict`.
- **Zero wasted re-embeds:** Changing only `meta_hash` (e.g. toggling a tag or flag) updates `records` and `passage_bits` filter slots **without re-embedding**. Partial text edits reuse embeddings for unchanged chunks via `chunk_input_hash`.

### 2. Search (Zero-Boilerplate Default or Full Surgical Control)
Minimal call — inherits the collection's named profile defaults:
```json
POST /v1/collections/orion.notes/search
{ "query": "why did we remove meilisearch" }
```

Full power call — hybrid + typed `where` AST + disjunctive `refinements` facets + `sort` + `group_by` + 2-hop associative graph + steerable `judge` + `explain`:
```json
POST /v1/collections/mnemo.messages/search
{
  "profile": "rag",
  "query": "why did we remove meilisearch",
  "where": {
    "and": [
      { "field": "is_bulk", "op": "eq", "bool_value": false },
      { "field": "source_kind", "op": "in", "strings": ["email", "matrix"] }
    ]
  },
  "refinements": { "source_kind": ["email"] },
  "facets": [{ "field": "source_kind", "limit": 10, "disjunctive": true }],
  "group_by": { "field": "conversation_id", "max_per_group": 1 },
  "graph": { "hops": 2, "ppr_alpha": 0.15, "boost": 0.25 },
  "judge": {
    "mode": "answerability",
    "criteria": "Prefer engineering postmortems and measured benchmarks over passing mentions.",
    "max_candidates": 40,
    "max_tokens": 16000,
    "deadline_ms": 4000
  },
  "explain": true
}
```

### 3. Safe Sorted-Range Reconciliation (Zero Crash-Orphan Risk)
1. `POST /v1/collections/{col}/reconcile/sessions` — captures server `start_write_seq` fence.
2. `POST .../sessions/{id}/pages` — stream pages sorted by `external_id COLLATE "C"` (server diffs contiguous key ranges incrementally; idempotent via `page_digest`).
3. `POST .../sessions/{id}/commit` — validates `expected_count`, enforces `max_delete_pct` mass-delete guard, and tombstones **only** rows with `write_seq <= start_write_seq` (concurrent writes are never deleted).

### 4. Read-Only MCP (`/mcp`, Streamable HTTP)
Exposes `list_collections`, `search` (single-collection or federated, default `view: "compact"`), `get_record`, and `get_context` over Streamable HTTP with per-caller OIDC / RFC 8693 token exchange.

---

## Auto-Generated Clients & Package Registry (Zero Hand-Maintained SDKs)

`delphi` serves both `/openapi.json` (3.1) and `/openapi-3.0.json` (3.0.3-safe subset with zero `oneOf`/`prefixItems` and decimal-string 64-bit fences), and publishes versioned client artifacts to the GitLab Package Registry on every `vX.Y.Z` tag:

- **OpenAPI Spec:** GitLab Generic Package Registry (`delphi-openapi/<ver>/openapi-3.0.json`)
- **TypeScript (Node & Browser):** `@so/delphi-client` on GitLab npm Registry (`openapi-typescript` + `openapi-fetch`)
- **Python:** `delphi-client` on GitLab PyPI Registry (`openapi-python-client`)
- **Go:** Native Go module + `oapi-codegen`
- **Rust (`progenitor`) & Elixir (`oapi_generator`):** Generate directly from the versioned OpenAPI 3.0.3 spec

Run `nix develop --command task m0:codegen` to regenerate, strictly compile/typecheck, and live-roundtrip all five clients in one command.

---

## Platform Status

All core capabilities are implemented and verified end-to-end against live PG 18 (`go test -race ./internal/e2e` — 15 stages, `1.4s`) and the 5-language OpenAPI contract gate:

- **M0 Benchmarks & Contract (Done):** 5-language OpenAPI 3.0.3 codegen gate (`Go`, `TypeScript`, `Python`, `Rust`, `Elixir`), live LiteLLM/`llama-swap` reranker + steering probes, 259k-row PG 18 3-way showdown (`37.8ms` split exact, `99.6%` real `qwen3-embedding:0.6b` Recall@10, `3.5ms` BM25, `322 MiB` RAM).
- **Core Search, Ingest & Authz (Done):** Multi-issuer OIDC + `collection_grants` + CORS, LIST partition & leaf-FK controller, versioned ingest/batch/reconcile + metadata-only zero-embed reuse + chunker + CAS-leased P0/P1/P2 worker, hybrid search + filter compiler + facets + `group_by` + 2-hop PPR graph + `local_rerank` `Judge`, read-only `/mcp`, Helm chart.
- **Decision Models, Eval, Context, Events & UI (Done):** Single-gateway LiteLLM passthrough for opt-in Decision-Model `Judge` & `Classifier` plugins (`gemini-decision-1` + `typesafe_jev`, strictly gated by admin `egress_allowed`), `delphi.record.indexed.<collection>` `aether-nats` JetStream events (`step-ca` mTLS), durable `/feedback` + async `/eval`, tree-aware `/context`, and embedded Search Playground / Recommend / Eval UI at `/`.
- **Generations, Federated Search, Auto-Taggers & Recommend (Done):** Blue/green `/generations` lifecycle (`create` + P2 backfill + atomic `/promote` + instant `DETACH PARTITION CONCURRENTLY`), `/v1/search/federated` with `egress_allowed` intersection, `derived.*` auto-taggers, and unified `/recommend` (Rocchio + MMR + novelty + optional taste rubric).
- **Next:** Aether OpenTofu provisioning (`tofu/identity` + `tofu/k8s-apps/delphi.tf` + LiteLLM passthrough & virtual key) and workload migrations (`x-bridge` → `orion` Notes → `pharos` → `mnemo`).

---

## Local Development

All tooling is provided by `flake.nix` (Nix + `go-task`):

```bash
# Dump OpenAPI 3.0.3 and 3.1 specs
nix develop --command task m0:openapi

# Run the 5-language codegen + compile + live roundtrip gate
nix develop --command task m0:codegen

# Build the local PG 18 + pgvector 1.0.0 + pg_textsearch 1.6.1 test image
nix develop --command task m0:pg-build

# Run the 259k-row PG 18 3-way showdown benchmark
nix develop --command task m0:bench
```
