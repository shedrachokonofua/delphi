# delphi-vectors

Use this library to run retrieval inside an application that already owns an
immutable array. It has no I/O, global configuration, background tasks or
required database. A caller can lend slices, transfer a mapping or supply any
immutable storage implementing `AsRef<[u8]>` and `AsRef<[f32]>`.

## Data contract

- A matrix has `N` rows of `D` consecutive two's-complement bytes. A parallel
  slice provides `N` finite positive f32 divisors. Decoded coordinates are
  `row[j] as i8 as f32 / divisor`. Use all ones for raw inner product or the
  row L2 norms for unit-length rows, with a divisor of one for a zero row.
- An `Affine<D>` carries signed f32 weights and an intercept. A single
  projection evaluates `dot(row, weights) + bias`. Weights keep their original
  magnitude. For cosine, normalize both operands. For multiple projections
  the output is log-sum-exp. `logits` also returns the first maximizing index.
- `project` fills one score per row in a contiguous range. The caller may
  issue parallel, disjoint ranges in a private Rayon pool. AVX2 dispatch
  checks CPU features and row width at runtime. Wider query batches use a
  bounded scratch block per worker. No full-size float matrix is built.
- `Stats` computes population moments in fixed block order. `top_k` accepts
  an eligibility predicate, returns the eligible count and orders ties by
  physical row. `top_groups` takes a parent column and a permutation grouped
  by parent. It orders parents by the mean of their best K eligible members,
  then by parent index. NaN marks missing scores.
- `linear_candidates` changes f32 rounding by applying the divisor after the
  dot product. `r4` implements optional four-bit directional encoding using a
  caller-supplied orthonormal rotation. `rescore` evaluates the retained rows
  in storage order, then restores score order. It cannot recover excluded
  candidates. Use `project` over every eligible row when membership must be
  exhaustive. Different SIMD and BLAS reductions may differ in the last bits.

Treat row ordinals as local to a single immutable generation. Validate data
provenance, row identity, filter columns, finite weights, dimensions and the
parent permutation on publication. Keep the data alive throughout a query.
The library has no knowledge of identifiers, access policies or transport.
Enforce access rules before exposing any scores, moments or counts.

## Build and verify

Pin the repository revision in the consuming Cargo manifest and lockfile.
See the [executable example in the crate root](lib.rs). Run these commands
in this directory to check the example and the portable and native kernels.

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked --release
```
