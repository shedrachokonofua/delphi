//! Dense, row-major retrieval primitives. The caller supplies storage,
//! identity, filters and a Rayon pool. A scan never consults external state.
//!
//! `i8` coordinates are stored as two's complement bytes. A positive divisor
//! per row supports unit-normalized rows, raw rows (all divisors one) and
//! arbitrary positive per-row scales. Queries are signed, unquantized f32.
//!
//! ```
//! use delphi_vectors::{Affine, Int8Matrix, top_k};
//! let index = Int8Matrix::<3, _, _>::new(
//!     [3, 4, 0, 255, 0, 0], [5., 1.],
//! ).unwrap();
//! let mut scores = [0.; 2];
//! let query = Affine { weights: [-2., 0., 1.], bias: 0.25 };
//! index.project(0..2, &[query], &mut scores);
//! let (matched, best) = top_k(&scores, 1, |_| true);
//! assert_eq!((matched, best[0].row, best[0].score), (2, 1, 2.25));
//! ```
#[cfg(target_arch = "x86_64")]
mod avx2;
pub mod r4;
mod ranking;
pub use ranking::{Group, Hit, Stats, rescore, top_groups, top_k};
use rayon::prelude::*;
use std::ops::Range;

/// An unnormalized linear functional plus a scalar intercept.
#[derive(Clone, Debug)]
pub struct Affine<const D: usize> {
    pub weights: [f32; D],
    pub bias: f32,
}

/// An immutable view over owned or borrowed arrays. No imposed storage format
/// beyond row-major bytes and one aligned f32 divisor for each row.
pub struct Int8Matrix<const D: usize, V, N> {
    data: V,
    divisors: N,
}

impl<const D: usize, V: AsRef<[u8]> + Sync, N: AsRef<[f32]> + Sync> Int8Matrix<D, V, N> {
    /// Validate shapes and divisors, leaving the potentially large row store cold.
    pub fn new(data: V, divisors: N) -> Result<Self, &'static str> {
        let n = divisors.as_ref();
        if D == 0 || D > i32::MAX as usize || n.len().checked_mul(D) != Some(data.as_ref().len()) {
            return Err("invalid vector matrix shape");
        }
        if n.iter().any(|d| !d.is_finite() || *d <= 0.) {
            return Err("invalid vector divisor");
        }
        Ok(Self { data, divisors })
    }

    pub fn len(&self) -> usize {
        self.divisors.as_ref().len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Decode one row. Panics for an out-of-bounds row, like slice indexing.
    #[inline]
    pub fn row(&self, i: usize) -> [f32; D] {
        let norm = self.divisors.as_ref()[i];
        let src = &self.data.as_ref()[i * D..(i + 1) * D];
        std::array::from_fn(|j| src[j] as i8 as f32 / norm)
    }

    /// Project rows onto signed weights. Multiple projections combine by
    /// log-sum-exp. Ranges let a caller use distinct functions on disjoint
    /// submatrices without copying vectors. The output is in physical order.
    /// Panics on a bad range, wrong output size or empty projection list.
    pub fn project(&self, range: Range<usize>, planes: &[Affine<D>], out: &mut [f32]) {
        assert!(!planes.is_empty());
        self.check_range(&range, out);
        #[cfg(target_arch = "x86_64")]
        if D.is_multiple_of(16) && is_x86_feature_detected!("avx2") {
            match planes {
                [a] => return self.avx::<1, false>(range, std::array::from_ref(a), out),
                [_, _] => return self.avx::<2, false>(range, planes.try_into().unwrap(), out),
                [_, _, _] => return self.avx::<3, false>(range, planes.try_into().unwrap(), out),
                [_, _, _, _] => {
                    return self.avx::<4, false>(range, planes.try_into().unwrap(), out);
                }
                _ => {}
            }
        }
        if planes.len() == 1 {
            self.single::<false>(range, &planes[0], out);
        } else {
            self.multi(range.start, planes, out);
        }
    }

    /// Fast affine candidates. Dividing after a dot instead of per component
    /// changes f32 rounding. Use `project` for final scores or tight cutoffs.
    pub fn linear_candidates(&self, range: Range<usize>, q: &Affine<D>, out: &mut [f32]) {
        self.check_range(&range, out);
        #[cfg(target_arch = "x86_64")]
        if D.is_multiple_of(16) && is_x86_feature_detected!("avx2") {
            return self.avx::<1, true>(range, std::array::from_ref(q), out);
        }
        self.single::<true>(range, q, out);
    }

    fn single<const LINEAR: bool>(&self, range: Range<usize>, q: &Affine<D>, out: &mut [f32]) {
        let bytes = &self.data.as_ref().as_chunks::<D>().0[range.clone()];
        let norms = &self.divisors.as_ref()[range];
        let size = if LINEAR { 2048 } else { 1024 };
        out.par_chunks_mut(size).enumerate().for_each(|(k, chunk)| {
            let start = k * size;
            for ((v, row), norm) in chunk.iter_mut().zip(&bytes[start..]).zip(&norms[start..]) {
                let dot = if LINEAR {
                    signed_dot(row, &q.weights) / norm
                } else {
                    dot_lanes(row, &q.weights, |x| x as i8 as f32 / norm)
                };
                *v = dot + q.bias;
            }
        });
    }

    fn check_range(&self, range: &Range<usize>, out: &[f32]) {
        assert!(range.start <= range.end && range.end <= self.len());
        assert_eq!(range.len(), out.len());
    }

    #[cfg(target_arch = "x86_64")]
    fn avx<const COUNT: usize, const LINEAR: bool>(
        &self,
        range: Range<usize>,
        planes: &[Affine<D>; COUNT],
        out: &mut [f32],
    ) {
        let raw = &self.data.as_ref().as_chunks::<D>().0[range.clone()];
        let norms = &self.divisors.as_ref()[range];
        out.par_chunks_mut(2048).enumerate().for_each(|(i, block)| {
            let start = i * 2048;
            let end = start + block.len();
            // SAFETY: both call sites check AVX2 and the row width. The
            // kernel rechecks all shape invariants before pointer arithmetic.
            unsafe {
                avx2::score::<D, COUNT, LINEAR>(&raw[start..end], &norms[start..end], planes, block)
            }
        });
    }

    fn multi(&self, start: usize, planes: &[Affine<D>], part: &mut [f32]) {
        // Bound scratch in both dimensions, including non-SIMD widths.
        assert!(planes.len() <= i32::MAX as usize);
        let block_rows = (131072 / D.max(planes.len())).clamp(1, 512);
        let weights: Vec<_> = planes.iter().map(|p| p.weights).collect();
        part.par_chunks_mut(block_rows)
            .enumerate()
            .with_min_len(8)
            .for_each_init(
                || {
                    (
                        vec![[0.; D]; block_rows],
                        vec![0.; block_rows * weights.len()],
                    )
                },
                |(rows, logits), (i, block)| {
                    let offset = start + i * block_rows;
                    let x = &mut rows[..block.len()];
                    for (j, dest) in x.iter_mut().enumerate() {
                        *dest = self.row(offset + j)
                    }
                    let z = &mut logits[..block.len() * weights.len()];
                    matmul(x, &weights, z);
                    for (score, v) in block.iter_mut().zip(z.chunks_exact_mut(weights.len())) {
                        let mut max = f32::NEG_INFINITY;
                        for (val, plane) in v.iter_mut().zip(planes) {
                            *val += plane.bias;
                            max = max.max(*val)
                        }
                        *score = logsum(v, max);
                    }
                },
            );
    }
}

/// Signed integer coordinates dotted with arbitrary floating-point weights.
#[inline]
pub fn signed_dot<const D: usize>(bytes: &[u8; D], w: &[f32; D]) -> f32 {
    dot_lanes(bytes, w, |x| x as i8 as f32)
}

/// Dot product with a fixed lane reduction, including a partial final lane.
#[inline]
pub fn dot<const D: usize>(x: &[f32; D], y: &[f32; D]) -> f32 {
    dot_lanes(x, y, std::convert::identity)
}

// Expose the independent accumulators to the compiler in each full
// block. Fold a short tail into its original lanes before reducing, so
// all widths preserve the same order of floating-point operations.
#[inline]
fn dot_lanes<T: Copy, const D: usize>(x: &[T; D], y: &[f32; D], decode: impl Fn(T) -> f32) -> f32 {
    let mut accum = [0.; 16];
    let (rows, tail) = x.as_chunks::<16>();
    let (weights, rest) = y.as_chunks::<16>();
    for (a, b) in rows.iter().zip(weights) {
        for i in 0..16 {
            accum[i] += decode(a[i]) * b[i];
        }
    }
    for i in 0..tail.len() {
        accum[i] += decode(tail[i]) * rest[i];
    }
    accum.iter().sum()
}

/// Return the log-sum-exp of projected values and the first maximizing index.
/// `product` supports both ordinary rows and alternative packed encodings.
#[inline]
pub fn logits<const D: usize>(
    planes: &[Affine<D>],
    mut product: impl FnMut(&[f32; D]) -> f32,
) -> (f32, usize) {
    assert!(!planes.is_empty());
    if planes.len() == 1 {
        return (product(&planes[0].weights) + planes[0].bias, 0);
    }
    let mut inline = [0.; 16];
    let mut overflow;
    let v = if planes.len() <= inline.len() {
        &mut inline[..planes.len()]
    } else {
        overflow = vec![0.; planes.len()];
        &mut overflow[..]
    };
    let mut arg = 0;
    for (j, p) in planes.iter().enumerate() {
        v[j] = product(&p.weights) + p.bias;
        if v[j] > v[arg] {
            arg = j
        }
    }
    let peak = v[arg];
    (logsum(v, peak), arg)
}
fn logsum(v: &mut [f32], peak: f32) -> f32 {
    if peak.is_infinite() {
        return peak;
    }
    for x in &mut *v {
        *x = (*x - peak).exp()
    }
    peak + pairwise(v).ln()
}
// NumPy's power-of-eight reduction for short float32 arrays.
fn pairwise(a: &[f32]) -> f32 {
    if a.len() < 8 {
        return a.iter().sum();
    }
    if a.len() > 128 {
        let split = (a.len() / 2) & !7;
        return pairwise(&a[..split]) + pairwise(&a[split..]);
    }
    let mut sums: [f32; 8] = a[..8].try_into().unwrap();
    let (blocks, rest) = a[8..].as_chunks::<8>();
    for row in blocks {
        for k in 0..8 {
            sums[k] += row[k]
        }
    }
    let left = (sums[0] + sums[1]) + (sums[2] + sums[3]);
    let right = (sums[4] + sums[5]) + (sums[6] + sums[7]);
    rest.iter().fold(left + right, |x, y| x + y)
}

// Pack the right operand once for a block of query projections.
fn matmul<const D: usize>(rows: &[[f32; D]], weights: &[[f32; D]], out: &mut [f32]) {
    let (m, n) = (rows.len(), weights.len());
    assert!(
        [m, n, D]
            .into_iter()
            .all(|v| (1..=i32::MAX as usize).contains(&v))
    );
    assert_eq!(m.checked_mul(n), Some(out.len()));
    // SAFETY: sources are contiguous m x D and n x D. C is a disjoint,
    // initialized m x n buffer. The right operand is transposed.
    #[cfg(target_os = "macos")]
    unsafe {
        #[link(name = "Accelerate", kind = "framework")]
        unsafe extern "C" {
            fn cblas_sgemm(
                layout: i32,
                ta: i32,
                tb: i32,
                m: i32,
                n: i32,
                k: i32,
                alpha: f32,
                a: *const f32,
                lda: i32,
                b: *const f32,
                ldb: i32,
                beta: f32,
                c: *mut f32,
                ldc: i32,
            );
        }
        // CblasRowMajor, CblasNoTrans, CblasTrans
        cblas_sgemm(
            101,
            111,
            112,
            m as i32,
            n as i32,
            D as i32,
            1.,
            rows.as_ptr().cast(),
            D as i32,
            weights.as_ptr().cast(),
            D as i32,
            0.,
            out.as_mut_ptr(),
            n as i32,
        );
    }
    #[cfg(not(target_os = "macos"))]
    matmul_portable(rows, weights, out);
}

// Exercise the Linux implementation on the Mac development host as well.
#[cfg(any(test, not(target_os = "macos")))]
fn matmul_portable<const D: usize>(rows: &[[f32; D]], weights: &[[f32; D]], out: &mut [f32]) {
    let (m, n) = (rows.len(), weights.len());
    assert!(
        [m, n, D]
            .into_iter()
            .all(|v| (1..=i32::MAX as usize).contains(&v))
    );
    assert_eq!(m.checked_mul(n), Some(out.len()));
    // SAFETY: A and B are contiguous arrays of D floats. Only C is
    // writable and its length was checked before deriving its strides.
    unsafe {
        matrixmultiply::sgemm(
            m,
            D,
            n,
            1.,
            rows.as_ptr().cast(),
            D as isize,
            1,
            weights.as_ptr().cast(),
            1,
            D as isize,
            0.,
            out.as_mut_ptr(),
            n as isize,
            1,
        );
    }
}
#[cfg(test)]
mod tests;
