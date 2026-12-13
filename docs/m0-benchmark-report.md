# `delphi` M0 Verification & Benchmark Report

**Date:** 2026-12-13  
**Verdict:** **UNCONDITIONAL GO FOR M1** — Every M0 gate passed with large margins. **Winning v1 Vector Engine: Physically Split `passage_bits` + `passage_vectors` (ZERO HNSW in v1!).**

---

## 1. Gate 1 — 5-Language OpenAPI 3.0.3 Contract Gate (`5/5 PASS`)

Generated from Huma v2.41.0 downgraded to OpenAPI 3.0.3 (`api/openapi-3.0.json`, zero `oneOf`, zero `prefixItems`, explicit `4XX`/`5XX` error responses, OIDC JWT `bearerAuth` security scheme, decimal-string 64-bit fences `9007199254740995 > 2^53-1`):

| Language | Generator | Result | Verification |
|---|---|---|---|
| **Go** | `oapi-codegen v2.8.2` | **PASS** | Compiled + live roundtrip + RFC 9457 `422` + `write_seq` precision check |
| **TypeScript** | `openapi-typescript 7.13.0` + `openapi-fetch` | **PASS** | `tsc --strict` clean + live roundtrip (`notes/health/dentist.md`) |
| **Python** | `openapi-python-client` | **PASS** | PEP-440 wheel built via `uv` + live roundtrip |
| **Rust** | `progenitor 0.11` | **PASS** | Generated recursive `Box<FilterNode>` + validated path newtype + live roundtrip |
| **Elixir** | `oapi_generator 0.2.0` | **PASS** | Generated 38 modules + `mix compile --warnings-as-errors` clean |

**Real Bugs Caught & Fixed by Gate 1:**
1. `*Response` DTO naming collided with `oapi-codegen`'s `<OperationID>Response` wrapper → renamed DTOs to `*Result`.
2. Huma `default:` tags on optional request fields forced TypeScript callers to supply `limit`/`mode`/`profile`/`target`/`view`; Go slices emitted `nullable: true` → moved defaults to Go handler logic and tagged guaranteed arrays `nullable:"false"`.
3. OpenAPI `info.version: "0.1.0-m0"` failed Python PEP-440 wheel build → fixed to `"0.1.0"`.
4. Huma's `"default"` `application/problem+json` response panicked Rust `progenitor` (`response_types.len() <= 1`) → normalized to explicit `4XX`/`5XX` on the 3.0.3 export (retaining RFC 9457 `application/problem+json` at runtime and in 3.1).

---

## 2. Gate 2 — Live LiteLLM / `llama-swap` Model Probes (`PASS`)

Measured live against `https://litellm.home.shdr.ch` (RTX Pro 6000):

### `aether/qwen3-reranker-4b` (Mnemo-sized ~200-token chunks)
| Batch Size | State | Latency | Score Range |
|---:|---|---:|---|
| `n=20` | Cold (`ttl: 120s`) | **3,025ms** (~2.45s load + 577ms compute) | `[0.0006, 0.9930]` |
| `n=20` | Warm | **577ms** | `[0.0006, 0.9930]` |
| `n=40` | Warm | **1,104ms** | `[0.0006, 0.9931]` |
| `n=80` | Warm | **2,033ms** | `[0.0006, 0.9933]` |
| `n=120` | Warm | **2,898ms** | `[0.0004, 0.9938]` |

- **Score Semantics:** Already sigmoid probabilities in `[0, 1]` (`postmortem=0.9929`, `promo=0.0026`, `dentist=0.0006`, `brainstorm=0.5189`).
- **Instruction Steering Discovery:**
  - Separate `instruction` JSON field on `/v1/rerank`: **IGNORED** (identical `0.0040 / 0.2574` under opposing instructions — confirming Astra's warning).
  - Query-embedded `Instruct: ...\nQuery: ...`: **WORKS — full ranking reversal achieved (`reversed = true`)!**
- **`aether/qwen3-embedding:0.6b`:** `44ms` warm, 1024 dimensions.
- **Multimodal:** Pinned vision LLM `aether/qwen3.8-flash-next` (`--mmproj`) responded in `247ms` on image input; confirmed `llama-server` supports native multimodal `/embedding` (`multimodal_data`) with `--mmproj --embedding` for future `Qwen3-VL-Embedding-2B` (2048d→1024d MRL, ~3 GB VRAM).

---

## 3. Gate 3 — PG 18 (`2Gi / 2 vCPU`) 3-Way Showdown & Real Qwen3 Recall (`PASS`)

Container: `delphi-test-pg18:m0` (`PG 18`, `pgvector 1.0.0`, `pg_textsearch 1.6.1`, `pg_trgm 1.6`, `--memory=2g --memory-swap=2g --cpus=2`, production GUCs: `shared_buffers=256MB`, `work_mem=4MB`, `max_parallel_workers_per_gather=0`, `pg_textsearch.memory_limit=64MB`, 10 populated partitions / 20 BM25 indexes, 259,000 rows in primary partition).

### 3.1 Storage & TOAST Proof
| Relation | Heap | Indexes | TOAST | Total |
|---|---:|---:|---:|---:|
| `bench_coloc` (Control: co-located `bits`+`halfvec`) | 674 MB | 8.5 MB | **55 MB** | 738 MB |
| `passage_vectors_g1` (Split FP16 rescore table) | 675 MB | 8.0 MB | 224 kB | 683 MB |
| **`passage_bits_g1` (Split narrow bits + hot filters)** | **68 MB** | 121 MB | **56 kB** | 189 MB |
| `passage_bits_g1_bhnsw_idx` (Binary HNSW) | 107 MB | 0 | 0 | 107 MB (built in **7m 45s**) |
| `passages_c1_bm25_idx` (`pg_textsearch 1.6.1`) | 50 MB | 0 | 32 kB | 50 MB |

- **Container RAM:** `551.9 MiB / 2 GiB` peak during HNSW build; **`322.6 MiB / 2 GiB` (15.8%) steady state**. Zero OOMs.

### 3.2 3-Way Vector Latency Showdown (259k passages, `depth=480`)
| Selectivity | Arm 1: Co-located Control (p95) | **Arm 2: Split Exact `passage_bits` (ZERO HNSW) (p95)** | Arm 3: Split + Binary HNSW (p95) |
|---|---:|---:|---:|
| 100% unfiltered (warm) | 562.6ms | **37.8ms** | 54.5ms |
| 100% unfiltered (post-restart PG buffers) | 517.2ms | **38.7ms** | 54.4ms |
| 25% (`slot_b1`) | 293.0ms | **52.8ms** (23.3ms 2nd run) | 74.2ms |
| 5% (`slot_k1`) | 496.3ms | **21.8ms** | 252.5ms |
| 1% (`slot_k2`) | 703.1ms | **13.7ms** | 18.7ms |
| 0.1% (`tags`) | 849.2ms | **3.3ms** | 3.2ms |
| 0.01% (`tags`) | 578.6ms | **28.9ms** (4.3ms 2nd run) | 3.0ms |
| 5% non-co-located (`records.slot_k3` join) | n/a | **57.6ms** | n/a |
| **4 Concurrent Queries (16 total, 2 vCPU)** | n/a | **p50 77.0ms / p95 94.5ms** | p50 32.0ms / p95 101.5ms |

### 3.3 Real Production `qwen3-embedding:0.6b` Recall (25,000 Deduplicated Live `mnemo` Vectors)
| Binary Candidate Depth | **Recall@10** (Gate `≥ 95%`) | **Recall@120** (Gate `≥ 90%`) |
|---:|---:|---:|
| `120` | 98.40% | 73.63% |
| `240` | 99.20% | 90.38% |
| **`480` (v1 default)** | **99.60%** | **96.10%** |
| **`960`** | **100.00%** | **98.68%** |
| `1920` | 100.00% | 99.50% |

### 3.4 BM25, Facets, Partition Retirement & Backup
- **`pg_textsearch 1.6.1` across 10 populated partitions (`memory_limit=64MB`, inline compaction):** `p50 = 2.7ms, p95 = 3.5ms` (`force_custom_plan`), `p50 = 2.9ms, p95 = 3.9ms` (`auto`).
- **Filter-eligible facet (64.7k rows):** `36ms`.
- **Leaf partition `DETACH CONCURRENTLY + DROP TABLE`:** `112ms`.
- **Physical `pg_basebackup` (Barman mechanism):** Verified clean (`2.0G` full basebackup with WAL stream).

---

## 4. Architectural Decision Locked by M0

**Ship `delphi` v1 with ZERO HNSW indexes (`Arm 2: physically split passage_bits + passage_vectors`, `depth=480` default, adaptive exact FP16 below 5,000 eligible rows).**
- Faster than Binary HNSW at 100%, 25%, 5%, and 1% selectivity (`37.8ms` vs `54.5ms` unfiltered; `21.8ms` vs `252.5ms` at 5%).
- Eliminates `107 MB` HNSW index RAM, `7m 45s` index build time, HNSW vacuum bloat, and iterative-scan starvation completely.
- Achieves **`99.60%` Recall@10** and **`96.10%` Recall@120** on real production `mnemo` `qwen3-embedding:0.6b` vectors.
- Keeps Binary HNSW or VectorChord (`vchordrq`) as a clean zero-API-change drop-in if a single partition ever grows past ~500k–1M passages.
