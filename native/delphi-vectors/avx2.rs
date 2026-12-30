use crate::Affine;
use std::arch::x86_64::*;
/// Evaluate up to four planes in one pass over a row. The sixteen partial
/// sums and their final order match `dot`. No integer dot product
/// or quantization of the weights (which may be arbitrary and signed).
#[target_feature(enable = "avx2")]
pub(super) fn score<const D: usize, const N: usize, const LINEAR: bool>(
    rows: &[[u8; D]],
    norms: &[f32],
    planes: &[Affine<D>; N],
    out: &mut [f32],
) {
    assert!(D.is_multiple_of(16) && N > 0);
    assert_eq!(rows.len(), norms.len());
    assert_eq!(rows.len(), out.len());
    for ((bytes, &norm), value) in rows.iter().zip(norms).zip(out) {
        let mut sums = [[_mm256_setzero_ps(); 2]; N];
        let divisor = _mm256_set1_ps(norm);
        for j in (0..D).step_by(16) {
            for lane in 0..2 {
                let offset = j + lane * 8;
                // SAFETY: the final 8-byte load starts at D - 8, and each
                // weight load below covers the same eight f32 coordinates.
                let bytes = unsafe { _mm_loadl_epi64(bytes.as_ptr().add(offset).cast()) };
                let mut x = _mm256_cvtepi32_ps(_mm256_cvtepi8_epi32(bytes));
                if !LINEAR {
                    x = _mm256_div_ps(x, divisor);
                }
                for (p, acc) in planes.iter().zip(&mut sums) {
                    let w = unsafe { _mm256_loadu_ps(p.weights.as_ptr().add(offset)) };
                    acc[lane] = _mm256_add_ps(acc[lane], _mm256_mul_ps(x, w));
                }
            }
        }
        let mut logits = [0_f32; N];
        for i in 0..N {
            let mut terms = [0_f32; 16];
            // SAFETY: both stores fit in the 16-element local array.
            unsafe {
                _mm256_storeu_ps(terms.as_mut_ptr(), sums[i][0]);
                _mm256_storeu_ps(terms.as_mut_ptr().add(8), sums[i][1]);
            }
            let sum = terms.into_iter().sum::<f32>();
            logits[i] = (if LINEAR { sum / norm } else { sum }) + planes[i].bias;
        }
        *value = if N == 1 {
            logits[0]
        } else {
            let peak = logits.iter().copied().fold(f32::NEG_INFINITY, f32::max);
            crate::logsum(&mut logits, peak)
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const D: usize = 96;
    type Plane = Affine<D>;
    type Row = [f32; D];
    use crate::{dot, logits, signed_dot};

    #[test]
    fn avx2_matches_signed_and_componentwise_scans() {
        if !is_x86_feature_detected!("avx2") {
            return;
        }
        let rows: Vec<[u8; D]> = (0usize..129)
            .map(|i| std::array::from_fn(|j| (i * (j + 39) + i * i) as u8))
            .collect();
        let norms: Vec<_> = rows
            .iter()
            .map(|r| {
                r.iter()
                    .map(|&x| (x as i8 as f32).powi(2))
                    .sum::<f32>()
                    .sqrt()
                    .max(1.)
            })
            .collect();
        let planes: [Plane; 4] = std::array::from_fn(|i| Plane {
            weights: std::array::from_fn(|j| ((13 * i + 17 * j) % 179) as f32 / 53. - 1.8),
            bias: i as f32 - 1.1,
        });
        let mut out = vec![0.; rows.len()];
        for n in 1..=4 {
            // SAFETY: feature checked above.
            unsafe {
                match n {
                    1 => score::<D, 1, false>(
                        &rows,
                        &norms,
                        planes[..1].try_into().unwrap(),
                        &mut out,
                    ),
                    2 => score::<D, 2, false>(
                        &rows,
                        &norms,
                        planes[..2].try_into().unwrap(),
                        &mut out,
                    ),
                    3 => score::<D, 3, false>(
                        &rows,
                        &norms,
                        planes[..3].try_into().unwrap(),
                        &mut out,
                    ),
                    _ => score::<D, 4, false>(&rows, &norms, &planes, &mut out),
                }
            }
            for (i, row) in rows.iter().enumerate() {
                let v: Row = row.map(|q| q as i8 as f32 / norms[i]);
                assert_eq!(out[i], logits(&planes[..n], |p| dot(&v, p)).0);
            }
        }
        // SAFETY: feature checked above.
        unsafe { score::<D, 1, true>(&rows, &norms, planes[..1].try_into().unwrap(), &mut out) };
        for (i, row) in rows.iter().enumerate() {
            assert_eq!(
                out[i],
                signed_dot(row, &planes[0].weights) / norms[i] + planes[0].bias
            );
        }
    }
}
