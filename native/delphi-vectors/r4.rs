//! Optional four-bit directional quantization for candidate selection.
//! The caller supplies a common random rotation and owns the packed index.
use crate::{Affine, logits, signed_dot};

// Exhaustive direction search. After each simultaneous group of crossings
// the odd coordinate magnitudes and hence the objective are constant.
/// Encode one already-rotated row into D/2 bytes and return the scalar
/// correcting its inner product. D must be positive and even. The low
/// nibble encodes the first coordinate. A zero row returns a zero scale.
pub fn encode<const D: usize>(z: &[f32; D], code: &mut [u8]) -> f32 {
    assert!(D > 0 && D.is_multiple_of(2) && code.len() == D / 2);
    assert!(z.iter().all(|v| v.is_finite()));
    let mut events = Vec::with_capacity(D * 7);
    let mut norm = 0.;
    let mut dot = 0.;
    for (i, x) in z.iter().enumerate() {
        let a = x.abs() as f64;
        if a == 0. {
            continue;
        }
        norm += a * a;
        dot += a;
        for j in 1..=7 {
            events.push((j as f64 / a, i, j))
        }
    }
    events.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)));
    let mut mag = D as f64;
    let mut best = (dot * dot / mag, dot, 0);
    for (k, &(t, i, j)) in events.iter().enumerate() {
        dot += 2. * z[i].abs() as f64;
        mag += 8. * j as f64;
        if events.get(k + 1).is_some_and(|e| e.0 == t) {
            continue;
        }
        let value = dot * dot / mag;
        if value > best.0 {
            best = (value, dot, k + 1)
        }
    }
    let mut d = [1i8; D];
    for &(_, i, _) in &events[..best.2] {
        d[i] += 2
    }
    let nibble = |i: usize| ((15 + if z[i] < 0. { -d[i] } else { d[i] }) / 2) as u8;
    for (i, byte) in code.iter_mut().enumerate() {
        *byte = nibble(i * 2) | (nibble(i * 2 + 1) << 4);
    }
    if best.1 == 0. {
        0.
    } else {
        (norm / best.1) as f32
    }
}

/// Right-multiply a block of rows or query weights by the same D x D
/// rotation. Its rows must form an orthonormal basis, validated separately.
pub fn rotate<const D: usize>(rows: &[[f32; D]], u: &[[f32; D]]) -> Vec<[f32; D]> {
    assert!(D > 0);
    if rows.is_empty() {
        return Vec::new();
    }
    assert_eq!(u.len(), D);
    let mut out = vec![[0.; D]; rows.len()];
    // SAFETY: three disjoint contiguous row-major matrices with shapes
    // rows.len() x D, D x D and rows.len() x D. C is fully initialized.
    unsafe {
        matrixmultiply::sgemm(
            rows.len(),
            D,
            D,
            1.,
            rows.as_ptr().cast(),
            D as isize,
            1,
            u.as_ptr().cast(),
            D as isize,
            1,
            0.,
            out.as_mut_ptr().cast(),
            D as isize,
            1,
        )
    }
    out
}
/// Expand the odd signed coordinates just once for all projections.
/// This produces a candidate score. Re-evaluate selected rows from their
/// original vectors whenever exact scores are required.
pub fn score<const D: usize>(code: &[u8], scale: f32, planes: &[Affine<D>]) -> f32 {
    let bytes = unpack::<D>(code);
    logits(planes, |w| signed_dot(&bytes, w) * scale).0
}

// Expand the two signed odd coordinates once per byte for all lanes.
// Writing a pair per iteration allows packed shifts and interleaved stores.
#[inline(always)]
fn unpack<const D: usize>(code: &[u8]) -> [u8; D] {
    assert!(D > 0 && D.is_multiple_of(2) && code.len() == D / 2);
    let mut odd = [0; D];
    for (pair, &b) in odd.as_chunks_mut::<2>().0.iter_mut().zip(code) {
        pair[0] = ((b & 15) << 1).wrapping_sub(15);
        pair[1] = ((b >> 4) << 1).wrapping_sub(15);
    }
    odd
}
#[cfg(test)]
fn packed_dot<const D: usize>(code: &[u8], w: &[f32; D]) -> f32 {
    signed_dot(&unpack(code), w)
}
#[cfg(test)]
mod tests {
    use super::*;
    const D: usize = 64;
    fn encode(x: &[f32; D]) -> ([u8; D / 2], f32) {
        let mut code = [0; D / 2];
        let scale = super::encode(x, &mut code);
        (code, scale)
    }
    #[test]
    fn scale_signs_and_breakpoints() {
        let z = std::array::from_fn(|i| ((i % 16) as f32 * 2. - 15.) / 128.);
        let (packed, scale) = encode(&z);
        assert_eq!(packed[..4], [0x10, 0x32, 0x54, 0x76]);
        assert_eq!(scale, 1. / 128.);
        assert_eq!(packed_dot(&packed, &z) * scale, crate::dot(&z, &z));
        assert_eq!(encode(&[0.; D]).1, 0.);
        let q = Affine {
            weights: z,
            bias: 2.,
        };
        assert_eq!(score(&packed, scale, &[q]), crate::dot(&z, &z) + 2.);
        assert_eq!(rotate(&[[1., -3.]], &[[0., 1.], [-1., 0.]]), [[3., 1.]]);
    }
    #[test]
    fn exhaustively_checks_odd_codes() {
        let mut x = [0.; D];
        x[..3].copy_from_slice(&[0.19, -0.24, 0.4]);
        let mut oracle = 0f64;
        for i in (1..16).step_by(2) {
            for j in (1..16).step_by(2) {
                for k in (1..16).step_by(2) {
                    let prod =
                        i as f64 * x[0] as f64 - j as f64 * x[1] as f64 + k as f64 * x[2] as f64;
                    oracle = oracle.max(prod * prod / (D - 3 + i * i + j * j + k * k) as f64);
                }
            }
        }
        let (c, _) = encode(&x);
        let mag: f64 = c
            .iter()
            .flat_map(|v| [v & 15, v >> 4])
            .map(|v| (2. * v as f64 - 15.).powi(2))
            .sum();
        assert!(((packed_dot(&c, &x) as f64).powi(2) / mag - oracle).abs() < 1e-6);
    }
}
