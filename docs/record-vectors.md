# Caller-provided record vectors

Use a provided vector collection when a producer already owns the coordinates.
Each record has exactly one vector. The producer chooses the space and the
metric at creation. All writes, filters, grants and record version fences use
the ordinary collection APIs. The service never embeds the supplied array.

## Create a space

Send `PUT /v1/collections/design.parts` with this body.

```json
{
  "source_epoch": "revision-a",
  "storage_class": "full",
  "vector": {"source": "provided", "dimensions": 3, "metric": "inner_product"},
  "field_schema": {
    "material": {"type": "keyword", "filterable": true, "slot": "slot_k1"}
  }
}
```

Dimensions range from 1 through 16,000. Metrics are `inner_product` and
`cosine`, both higher-is-better. Choose the former when weight magnitude or
negative coordinates carry information. For unit-length documents against
arbitrary weights, normalize the documents before writing and keep the query
unscaled. Cosine normalizes both operands and rejects a zero vector.

The configuration is immutable. Omitting it when updating a collection
preserves its space. Create a new collection to change spaces. Without this
option the standard storage classes, managed generations, embedding jobs and
passage search keep their existing behavior.

## Write a record

Send `POST /v1/collections/design.parts/records/upsert`.

```json
{
  "external_id": "bracket-4",
  "source_epoch": "revision-a",
  "version": "1",
  "content_hash": "v1-body",
  "meta_hash": "v1-fields",
  "text": "Corner bracket",
  "fields": {"material": "steel"},
  "vector": [3, 4, 0]
}
```

Every upsert in this space includes the full vector. Single writes, batch
items and NATS record messages use the same field. Coordinates must be finite
float32 values with a representable squared norm. A successful write makes
the row and its vector visible together and reports `semantic_status=ready`.
No managed generation is created. A vector change needs a higher version,
even if the text and metadata hashes stay the same. A conflicting replay
returns HTTP 409. A stale write cannot replace a newer vector. Deletion and
expiry remove the vector inside the tombstone transaction.

## Query

Send `POST /v1/collections/design.parts/search`.

```json
{
  "vector_query": [-2, 1, 0],
  "where": {"field": "material", "op": "eq", "string_value": "steel"},
  "limit": 10
}
```

The raw `vector_score` for the example row is −2. The normal `score` stays
the relevance score, including reciprocal rank fusion and any later ranking
steps. `execution.vector_path` reports `record_exact` when the database leg
runs. The service applies mandatory access scopes, valid time, filters and
refinements before bounding candidates. Ties break by ascending record ID.
The vector itself is never included in the search response.

- A vector alone selects semantic retrieval. Add `query` or `queries` for
  hybrid fusion against record BM25. Text alone defaults to lexical search.
- Use `"similar_to": {"record_external_id": "bracket-4", "exclude_self": true}`
  in place of `vector_query` to look up a permitted reference. A hidden,
  deleted or expired reference behaves like a missing one.
- Raw vector searches use record relevance order. A passage target, media
  query, modality constraint, explicit sort, cursor, automatic route or
  passage diversity is incompatible. Managed embedding generations,
  passage-based recommendations and semantic SQL macros remain separate.

## Execution choices

The HTTP path stores one pgvector `vector(D)` in a separate per-collection
table, with a foreign key to the record partition. A full scan reads
`4 × D` coordinate bytes per eligible record before tuple overhead. The
database computes the exact dot product or cosine and returns bounded
candidates. It creates no ANN index. The migration adds one nullable column
to the collection metadata. It does not rewrite existing vector data.

For a locally owned immutable byte matrix, the independent
[embedded Rust crate](../native/delphi-vectors/) uses `D + 4` bytes per row
for int8 coordinates and a divisor. It has no credentials or access to this
HTTP service. Applications supply the storage, version lifecycle and
authorization policy. The two paths have separate performance envelopes.
