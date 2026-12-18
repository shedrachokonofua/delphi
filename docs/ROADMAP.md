# Delphi Roadmap

Last updated: 2026-12-18.

Delphi is Aether's single-binary Go + PostgreSQL retrieval, RAG, associative graph, analytical SQL, and recommendation platform. Every milestone preserves Delphi's core bar: **zero-CGO Go binary**, **all indexes/state in PostgreSQL** (`aether-postgres/bm25:19.0`), **single OpenAI/LiteLLM-compatible model gateway**, **fail-closed `scope_filter` + `egress_allowed`**, **5-language OpenAPI 3.0.3 SDK codegen**, and **live PostgreSQL E2E verification**.

---

## Foundation: Baseline Fixes & `aether-postgres:19.0` Adoption

### Baseline Correctness Fixes (Pre-Pillar 1)
- **`/eval` fidelity (`internal/eval/service.go`):** Request `Limit: 120` (not `100`) and `View: "compact"` (or honor profile judge mode) so `/eval` actually measures `Recall@120` and reranking/judging.
- **Safe generation promotion (`internal/db/generations.go`):** Block promoting a `building` generation unless coverage is 100% (or an explicit `force` override is passed).
- **Re-embed stale enriched passages (`internal/worker/worker.go`):** Compare `passage_vectors.chunk_input_hash` against `passages.chunk_input_hash` (not only `v.passage_id IS NULL`) so async OCR/caption/ASR enrichment automatically refreshes vectors.
- **Record-level BM25 (`internal/search/engine.go`):** Ensure passages with caller captions and async `derived_text` are searchable via `passages.index_text`.

### `aether-postgres:19.0` (`so/aether-postgres/bm25:19.0`)
- **Day-1 zero-rewrite ops & query stability:**
  - `pg_prewarm` to pin hot `passage_bits_gN` partitions in `shared_buffers`.
  - PG19 `pg_plan_advice` / `pg_stash_advice` to lock Stage-2 PK `Index Scan` on `passage_vectors_gN` (preventing cold `Seq Scan` regressions).
  - `pg_stat_statements` + `pg_otel` / `pg_stat_ch` for per-query latency/plan telemetry.
  - `pg_repack` + `pg_cron` (auto-`ANALYZE` on generation cutover, online churn cleanup) + `pg_ttl_index` (`reconcile_sessions` expiry & `feedback_events` retention).
- **Keep as-is (do not rewrite):** `jobs` table (`SKIP LOCKED` + cross-record coalescing), `record_links` HippoRAG-2 PPR (`2–9 ms`), Stage-1 `MandatoryFilter` pushdown, and `internal/sqlquery/` AST compiler.

---

## Five-Pillar Roadmap

### Pillar 1 — Full Multimodal & Visual Evidence Retrieval *(In Progress)*
- **Unified passage model (`sql/0005_multimodal.sql`):** Modality-typed passages (`text`, `image`, `pdf_page`, `audio_segment`, `video_segment`), `records.media_modalities`, `passage_bits.modality` (zero-join Stage-1 modality filter), `passages.derived_text` + `index_text` (BM25-indexed on commit from caller captions/transcripts, updated asynchronously by `enrich`), and `locator` JSONB (page, bbox, timestamps).
- **Single-gateway multimodal stack (zero provider sprawl):**
  - Dense multimodal embed via `POST /v1/embeddings` (`aether/wemm-embedding-omni-9b` via LiteLLM `llama_mm`, or cloud `gemini/gemini-embedding-2` when `egress_allowed = true`).
  - Multimodal VL reranking via `POST /v1/rerank` (`aether/qwen3-vl-reranker-8b`) and cloud `/v1/decisions` (`egress_allowed = true`).
  - Async `enrich` worker (isolated `enrichSem` yielding to P0 interactive search) for Vision OCR/caption (`POST /v1/chat/completions`) and timestamped ASR (`POST /v1/audio/transcriptions`).
- **SSRF-safe `internal/media` fetcher:** Origin allowlist (`DELPHI_MEDIA_ALLOWED_PREFIXES`), streaming byte caps, SHA-256 verification, deterministic pure-Go image downscaling, zero PDF rendering in Go (pages supplied upstream).
- **Search, Recommend, Context, SQL, MCP, UI:** `query_media` (flat OpenAPI 3.0.3), `modalities` filter, multimodal seeds & thumbnails, ±k page / ±Δt audio `/context` expansion, `media` logical SQL table, MCP `ImageContent`/`ResourceLink` blocks, and Playground image dropzone.
- **Follow-on benchmark gate (`cmd/m2-mm-bench`):** Empirically compare `sign` vs. `rotated_sign` (FWHT) and dense+VL-rerank vs. top-32 MaxSim + spatial `evidence_boxes` before committing multi-vector storage.

### Pillar 2 — First-Class Lexical Parity
- **Replace Elastic/Meilisearch across the rack:**
  - Typo tolerance (`pg_trgm`) + prefix/autocomplete (`fast` profile).
  - Phrase and proximity queries (`"term a" NEAR/n "term b"`).
  - Identifier-aware tokenization (`pg_stat_statements`, `CamelCase`, `k8s-pod-name`, error codes).
  - Field-weighted BM25 (`title` > `body` > `derived_text`) and collection synonym/acronym dictionaries.
  - Per-collection query-embed `singleflight` deduplication so concurrent collection searches (e.g., `orion-notes` + `orion-threads`) embed once.

### Pillar 3 — Exhaustive Semantic SQL & Adaptive `derived.*`
- **Lift the 250-result cap on `delphi_score()`** for exhaustive analytical queries across 388k+ record corpora (`mnemo`, `acta`).
- **Expand semantic SQL primitives:** `delphi_match()`, `delphi_similar()`, `delphi_cluster()`, `delphi_classify()`, `delphi_extract()`, `delphi_neighbors()`, `delphi_recommend()`, `delphi_deduplicate()`.
- **Adaptive metadata (`pg_lattice` on `aether-postgres:19.0`):** Keep `slot_k1/k2/b1` on `passage_bits_gN` for Stage-1 isolation; hand secondary `records.fields` and filterable/backfillable `records.derived` keys to `pg_lattice` for auto-discovered typed views, expression stats, and concurrent B-tree/GIN indexes.
- **Optional reactive views (`pg_ivm` / `pg_trickle` + `kyber`):** Incremental rollups and live smart folders over `derived.*` without building a Go Percolator engine.

### Pillar 4 — Agent-Native Retrieval & Deterministic Cross-Collection Graph
- **Cross-collection 2-hop PPR:** Lift the single-collection wall on `record_links.dst_collection_id` with strict `scope_filter` + `egress_allowed` enforcement at every hop.
- **Deterministic inferred links (`provenance = 'inferred'`):** Canonical URL matching (`x-bridge` ↔ `acta` ↔ `orion-notes`), email `Message-ID`/`Thread-ID`, GitLab repo/MR/issue IDs—strictly separated from authored links.
- **Agent-native retrieval primitives:**
  - Inline `expand` on `/search` (±1 neighboring chunks/turns/pages in one round-trip).
  - In-memory **MMR diversity** + `max_per_source` on top-K FP16 vectors (`<1 ms`).
  - **Calibrated answerability / abstention** extending `CalibrationState`.
  - Stable versioned citations `(collection, external_id, version, chunk_id, locator)` (+ optional `temporal_tables` / `pg_json_diff` for `AS OF` snapshots).
  - Opt-in query-time `stance` / `coverage` scoring over diverse top-K hits (replacing fragile pre-computed contradiction graphs).
- **Defense-in-depth multi-tenant isolation:** Layer `pg_cedar` (`FORCE RLS` + audit) underneath `records` / SQL views for Pop SSO site indexing and Daimyo delegated recall.

### Pillar 5 — Lightweight Pure-Go Learning-to-Rank (LTR)
- **~15-feature regularized pairwise ranker in pure Go (`<0.1 ms` inference, zero Python):** Trains on signals Delphi already computes (`bm25_title/body/derived`, `fp16_cosine`, `rerank_score`, `ppr_score`, `recency_decay`, `exact_phrase`, `lexical_coverage`, `modality_match`, `click_prior`), regularized toward hand-tuned defaults so 50–200 judgments per collection safely learn per-collection weights.
- **Three feedback sources:**
  1. Human `/feedback` (clicks, saves, opens, skips in Orion, X-Bridge, Pharos).
  2. **Agent utility signals** (hits cited or fetched via `get_context`/`get_record` by Daimyo/Meridian/Orion agents).
  3. **Offline teacher distillation** from `gemini-decision-2` / `qwen3-vl-reranker-8b` into the `<1 ms` first-stage ranker (`profile: "fast"`).
- **Closed loop:** `pg_parquet` feature export + pure-Go L-BFGS/coordinate-ascent trainer + `/eval` statistical gate (`nDCG@10` up, zero `p95`/`zero_hit_rate` regression) + instant `profile_version` rollback.

---

## Explicit Non-Goals / Cuts
- No PDF rendering inside the Go binary (callers render pages upstream; keeps distroless/zero-CGO purity).
- No custom human search query DSL (filter strings, typed `where` AST, SQL, and MCP cover all cases).
- No fuzzy cross-corpus entity auto-merging into authored graph hubs (keep LLM-extracted entities in `derived.entities` / `pg_lattice`).
- No pre-computed corpus-wide contradiction graphs (use opt-in query-time stance over diverse top-K).
- No unbenchmarked quantization/FDE claims shipped before passing `cmd/m2-mm-bench`.
