# delphi

Aether's unified Search, Agent RAG, Associative Graph, and Personal Recommendation platform (`delphi.home.shdr.ch`).

## Stack
- **API & MCP Server:** Go + Huma v2 (OpenAPI 3.0.3 + 3.1, zero `oneOf`/`prefixItems`, multi-issuer OIDC JWT `bearerAuth`, Streamable HTTP read-only `/mcp`)
- **Storage Engine:** CloudNativePG PostgreSQL 18 (`1Gi req / 2Gi lim`, `pgvector 1.0.0`, `pg_textsearch 1.6.1`, `pg_trgm`, LIST-partitioned with physically split `passage_bits` and `passage_vectors`, Barman S3 PITR)
- **Models:** Local LiteLLM / `llama-swap` (`aether/qwen3-embedding:0.6b`, `aether/qwen3-reranker-4b`, `aether/qwen3.8-flash-next` vision, `qwen3-asr-0.6b`) + opt-in decision models (`gemini-decision-1` / `typesafe_jev` behind admin `egress_allowed: true`)

## M0 Verification Gates
```bash
nix develop --command task m0:codegen      # 5-language OpenAPI 3.0.3 codegen + compile + roundtrip
nix develop --command task m0:probe-models # Live LiteLLM / llama-swap reranker & multimodal probe
nix develop --command task m0:pg-build     # Build PG 18 + pgvector 1.0 + pg_textsearch 1.6.1 test image
nix develop --command task m0:bench        # 259k-row PG 18 3-way showdown + BM25 + facets benchmark
```
