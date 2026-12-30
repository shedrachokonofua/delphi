use rayon::prelude::*;
use std::{cmp::Ordering, collections::BinaryHeap};
#[derive(Clone, Copy)]
pub struct Stats {
    pub mean: f32,
    pub sd: f32,
}
impl Stats {
    pub const IDENTITY: Self = Self { mean: 0., sd: 1. };
    /// Population statistics, skipping NaN entries. Use unit deviation for
    /// constant populations and the identity for empty populations.
    pub fn of(v: &[f32]) -> Self {
        let (sum, n) = v
            .par_chunks(8192)
            .map(|block| {
                let mut lanes = [0f64; 8];
                let mut n = 0usize;
                for (i, &x) in block.iter().enumerate() {
                    if !x.is_nan() {
                        lanes[i % 8] += x as f64;
                        n += 1
                    }
                }
                (lanes.iter().sum::<f64>(), n)
            })
            // Reduce in fixed block order independently of the worker count.
            .collect::<Vec<_>>()
            .into_iter()
            .fold((0., 0), |(a, b), (c, d)| (a + c, b + d));
        if n == 0 {
            return Self::IDENTITY;
        }
        let mean = (sum / n as f64) as f32;
        let sq = v
            .par_chunks(8192)
            .map(|block| {
                let mut lanes = [0f64; 8];
                for (i, &x) in block.iter().enumerate() {
                    if !x.is_nan() {
                        lanes[i % 8] += (x - mean).powi(2) as f64
                    }
                }
                lanes.iter().sum::<f64>()
            })
            .collect::<Vec<_>>()
            .into_iter()
            .sum::<f64>();
        let sd = ((sq / n as f64) as f32).sqrt();
        Self {
            mean,
            sd: if sd == 0. { 1. } else { sd },
        }
    }
    #[inline]
    pub fn z(self, x: f32) -> f32 {
        (x - self.mean) / self.sd
    }
    pub fn normalize(v: &mut [f32]) -> Self {
        let stats = Self::of(v);
        for x in v {
            *x = stats.z(*x)
        }
        stats
    }
}
// The heap root is the worst retained item. Resolve equal scores by row
// order everywhere, independently of the scheduling of parallel scans.
#[derive(Clone, Copy, Debug)]
pub struct Hit {
    pub score: f32,
    pub row: usize,
}
impl PartialEq for Hit {
    fn eq(&self, b: &Self) -> bool {
        self.cmp(b) == Ordering::Equal
    }
}
impl Eq for Hit {}
impl PartialOrd for Hit {
    fn partial_cmp(&self, b: &Self) -> Option<Ordering> {
        Some(self.cmp(b))
    }
}
impl Ord for Hit {
    fn cmp(&self, b: &Self) -> Ordering {
        b.score.total_cmp(&self.score).then(self.row.cmp(&b.row))
    }
}
fn retain<T: Ord>(best: &mut BinaryHeap<T>, item: T, cap: usize) {
    if best.len() < cap {
        best.push(item)
    } else if cap > 0 && item < *best.peek().unwrap() {
        *best.peek_mut().unwrap() = item
    }
}
/// Count all eligible, non-NaN scores and select the highest k. Ties
/// resolve by ascending physical row. Setting k to zero still counts hits.
pub fn top_k(
    scores: &[f32],
    cap: usize,
    eligible: impl Fn(usize) -> bool + Sync,
) -> (usize, Vec<Hit>) {
    let (matched, best) = scores
        .par_chunks(16384)
        .enumerate()
        .fold(
            || (0, BinaryHeap::new()),
            |(mut n, mut heap), (k, block)| {
                for (offset, &score) in block.iter().enumerate() {
                    let row = k * 16384 + offset;
                    if score.is_nan() || !eligible(row) {
                        continue;
                    }
                    n += 1;
                    retain(&mut heap, Hit { row, score }, cap);
                }
                (n, heap)
            },
        )
        .reduce(
            || (0, BinaryHeap::new()),
            |(n, mut a), (m, b)| {
                for hit in b {
                    retain(&mut a, hit, cap)
                }
                (n + m, a)
            },
        );
    (matched, best.into_sorted_vec())
}

/// A parent and the highest-scoring child rows contributing to its mean.
#[derive(Debug, PartialEq)]
pub struct Group {
    pub hit: Hit,
    pub members: Vec<Hit>,
}

/// Score parents by the mean of their best K eligible children. Count
/// matched children before applying the minimum group size. The caller
/// supplies a row permutation grouped by parent. Each parent must occupy
/// one contiguous run, and each index must address both input slices.
/// Panics on invalid indices, K == 0, or a zero minimum size.
pub fn top_groups<const K: usize>(
    scores: &[f32],
    order: &[u32],
    parents: &[u32],
    min_size: usize,
    cap: usize,
    eligible: impl Fn(usize) -> bool + Sync,
) -> (usize, Vec<Group>) {
    assert!(K > 0 && min_size > 0);
    let (matched, best) = order
        .par_chunk_by(|&i, &j| parents[i as usize] == parents[j as usize])
        .fold(
            || (0usize, BinaryHeap::new()),
            |(mut matched, mut best), group| {
                let mut top = [Hit {
                    row: usize::MAX,
                    score: f32::NEG_INFINITY,
                }; K];
                let mut size = 0;
                for &r in group {
                    let row = r as usize;
                    let score = scores[row];
                    if score.is_nan() || !eligible(row) {
                        continue;
                    }
                    matched += 1;
                    let hit = Hit { row, score };
                    if hit < top[K - 1] {
                        top[K - 1] = hit;
                        top.sort_unstable()
                    }
                    size += 1;
                }
                if size < min_size {
                    return (matched, best);
                }
                let size = size.min(K);
                let score = top[..size].iter().map(|v| v.score).sum::<f32>() / size as f32;
                retain(
                    &mut best,
                    (
                        Hit {
                            score,
                            row: parents[group[0] as usize] as usize,
                        },
                        top,
                        size,
                    ),
                    cap,
                );
                (matched, best)
            },
        )
        .reduce(
            || (0, BinaryHeap::new()),
            |(n, mut left), (m, right)| {
                for item in right {
                    retain(&mut left, item, cap);
                }
                (n + m, left)
            },
        );

    (
        matched,
        best.into_sorted_vec()
            .into_iter()
            .map(|(hit, top, n)| Group {
                hit,
                members: top[..n].to_vec(),
            })
            .collect(),
    )
}
/// Evaluate candidate rows in storage order, then restore score order.
/// Only candidate scores change. Eligibility and candidate depth belong
/// to the caller. Dropping NaN scores follows the same rule as top_k.
pub fn rescore(hits: &mut Vec<Hit>, k: usize, score: impl Fn(usize) -> f32 + Sync) {
    hits.sort_unstable_by_key(|h| h.row);
    hits.par_iter_mut().for_each(|h| h.score = score(h.row));
    hits.retain(|h| !h.score.is_nan());
    hits.sort_unstable();
    hits.truncate(k);
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn heap_tie_order_and_negative_scores() {
        let mut heap = BinaryHeap::new();
        for row in (0..10).rev() {
            retain(&mut heap, Hit { row, score: -1. }, 3)
        }
        assert_eq!(
            heap.into_sorted_vec()
                .into_iter()
                .map(|v| v.row)
                .collect::<Vec<_>>(),
            [0, 1, 2]
        );
    }
    #[test]
    fn z_ignores_missing_scores() {
        let s = Stats::of(&[1., f32::NAN, 3.]);
        assert_eq!(s.z(1.), -1.);
        assert_eq!(s.z(3.), 1.);
        assert_eq!(Stats::of(&[4., 4.]).z(4.), 0.);
    }
}
