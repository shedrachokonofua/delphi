use super::*;
#[test]
fn both_gemm_paths_match_direct_products_for_partial_blocks() {
    // Dyadic inputs keep every product and sum exactly representable.
    let inputs = |n: usize, k: usize| -> Vec<[f32; 113]> {
        (0..n)
            .map(|i| std::array::from_fn(|j| (((i * 11 + j * k) % 61) as f32 - 30.) / 64.))
            .collect()
    };
    let x = inputs(17, 3);
    for n in [1, 2, 3, 12, 377] {
        let w = inputs(n, 7);
        let expected: Vec<_> = x
            .iter()
            .flat_map(|v| w.iter().map(move |p| dot(v, p)))
            .collect();
        let mut y = vec![f32::NAN; expected.len()];
        matmul_portable(&x, &w, &mut y);
        assert_eq!(y, expected);
        y.fill(f32::NAN);
        matmul(&x, &w, &mut y);
        assert_eq!(y, expected);
    }
}

#[test]
fn validate_storage_and_empty_matrices() {
    assert!(Int8Matrix::<0, _, _>::new([], []).is_err());
    assert!(Int8Matrix::<3, _, _>::new([1; 5], [1.; 2]).is_err());
    for d in [0., -0., -1., f32::INFINITY, f32::NAN] {
        assert!(Int8Matrix::<2, _, _>::new([128, 255], [d]).is_err());
    }
    let view = Int8Matrix::<3, _, _>::new([], []).unwrap();
    assert!(view.is_empty());
    view.project(
        0..0,
        &[Affine {
            weights: [1.; 3],
            bias: 0.,
        }],
        &mut [],
    );
}

#[test]
fn portable_reductions_preserve_every_lane_and_tail_bit() {
    fn check<const D: usize>() {
        for offset in [0, 1, 47, 128, 255] {
            let x: [u8; D] = std::array::from_fn(|i| (offset + 37 * i) as u8);
            let w: [f32; D] = std::array::from_fn(|i| ((i * 53) % 89) as f32 / 29. - 2.);
            let divisor = 7.123 + offset as f32;
            let row = x.map(|v| v as i8 as f32 / divisor);
            let mut signed = [0.0_f32; 16];
            let mut scaled = [0.0_f32; 16];
            for j in 0..D {
                signed[j % 16] += x[j] as i8 as f32 * w[j];
                scaled[j % 16] += row[j] * w[j];
            }
            assert_eq!(
                signed_dot(&x, &w).to_bits(),
                signed.iter().sum::<f32>().to_bits()
            );
            assert_eq!(
                dot(&row, &w).to_bits(),
                scaled.iter().sum::<f32>().to_bits()
            );
            let plane = Affine {
                weights: w,
                bias: -0.1875,
            };
            let matrix = Int8Matrix::<D, _, _>::new(x, [divisor]).unwrap();
            let mut score = [0.0];
            matrix.project(0..1, std::array::from_ref(&plane), &mut score);
            assert_eq!(
                score[0].to_bits(),
                (scaled.iter().sum::<f32>() + plane.bias).to_bits()
            );
            matrix.linear_candidates(0..1, &plane, &mut score);
            assert_eq!(
                score[0].to_bits(),
                (signed.iter().sum::<f32>() / divisor + plane.bias).to_bits()
            );
        }
    }
    check::<1>();
    check::<15>();
    check::<16>();
    check::<17>();
    check::<31>();
    check::<32>();
    check::<33>();
    check::<256>();
    check::<383>();
}

#[test]
fn matrix_scan_matches_scalar_oracle() {
    // Use dyadic inputs for bitwise equality even on platforms using BLAS.
    fn check<const D: usize>(n: usize) {
        let raw: Vec<u8> = (0..D * n).map(|i| (i * 29 + 128) as u8).collect();
        let scales: Vec<_> = (0..n).map(|i| (1u32 << (i % 6)) as f32).collect();
        let index = Int8Matrix::<D, _, _>::new(&raw, &scales).unwrap();
        let planes: Vec<_> = (0..19)
            .map(|i| Affine {
                weights: std::array::from_fn(|j| (((i * 17 + j * 23) % 25) as f32 - 12.) / 64.),
                bias: (i as f32 - 8.) / 32.,
            })
            .collect();
        assert_eq!(index.len(), n);
        let mut out = vec![f32::NAN; n - 3];
        let range = 2..n - 1;
        for count in [1, 2, 3, 4, 5, 19] {
            let p = &planes[..count];
            index.project(range.clone(), p, &mut out);
            for (&actual, i) in out.iter().zip(range.clone()) {
                let x: [f32; D] = std::array::from_fn(|k| raw[i * D + k] as i8 as f32 / scales[i]);
                assert_eq!(
                    actual,
                    logits(p, |w| x.iter().zip(w).map(|(v, b)| v * b).sum()).0
                );
            }
            if count == 1 {
                let expected = out.clone();
                index.linear_candidates(range.clone(), &p[0], &mut out);
                assert_eq!(out, expected);
            }
        }
    }
    check::<3>(2131);
    check::<17>(519);
    check::<32>(4103);
    check::<256>(129);
    check::<384>(31);
}

#[test]
fn logits_stay_stable_and_break_ties_by_input_order() {
    let p = vec![
        Affine {
            weights: [1.; 7],
            bias: 900.
        };
        339
    ];
    assert_eq!(logits(&p, |_| 0.), (900. + 339f32.ln(), 0));
}

#[test]
fn worker_count_does_not_affect_rank_ties_counts_or_moments() {
    let scores: Vec<f32> = (0..104919)
        .map(|i| {
            if i % 7 == 0 {
                f32::NAN
            } else {
                -((i % 19) as f32) * 1.1 - 1.
            }
        })
        .collect();
    let allow = |i| i % 2 == 1;
    let mut reference: Vec<_> = scores
        .iter()
        .enumerate()
        .filter(|&(i, x)| allow(i) && !x.is_nan())
        .map(|(i, _)| i)
        .collect();
    reference.sort_by(|&a, &b| scores[b].total_cmp(&scores[a]));
    let mut first = None;
    for n in [1, 2, 5] {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(n)
            .build()
            .unwrap();
        pool.install(|| {
            let stats = Stats::of(&scores);
            assert_eq!(
                *first.get_or_insert((stats.mean, stats.sd)),
                (stats.mean, stats.sd)
            );
            for k in [0, 1, 20, 1031] {
                let (matched, actual) = top_k(&scores, k, allow);
                assert_eq!(matched, reference.len());
                assert_eq!(
                    actual.iter().map(|h| h.row).collect::<Vec<_>>(),
                    reference[..k]
                );
            }
        });
    }
}

#[test]
fn group_top_rows_respect_eligibility_and_count_before_having() {
    let scores = [2., 0., 5., -3., 1., f32::NAN, 100., -1., -4.];
    let parents = [8, 3, 8, 8, 3, 3, 3, 9, 9];
    let order = [1, 4, 5, 6, 3, 2, 0, 7, 8];
    let (n, best) = top_groups::<2>(&scores, &order, &parents, 2, 2, |i| i != 6 && i != 1);
    assert_eq!(n, 6);
    assert_eq!(best.len(), 2);
    assert_eq!(best[0].hit, Hit { row: 8, score: 3.5 });
    assert_eq!(
        best[1].hit,
        Hit {
            row: 9,
            score: -2.5
        }
    );
    assert_eq!(
        best[0].members.iter().map(|v| v.row).collect::<Vec<_>>(),
        [2, 0]
    );
    assert!(
        top_groups::<1>(&scores, &order, &parents, 1, 0, |_| true)
            .1
            .is_empty()
    );
}

#[test]
#[should_panic]
fn reject_out_of_bounds_slice() {
    let data = Int8Matrix::<32, _, _>::new([0; 32], [1.]).unwrap();
    data.project(
        0..2,
        &[Affine {
            weights: [1.; 32],
            bias: 0.,
        }],
        &mut [0.; 2],
    );
}

#[test]
fn rescore_removes_missing_scores_and_reorders_the_candidate_set() {
    let (_, mut best) = top_k(&[-1., 3., 1., 2., 4.], 4, |_| true);
    rescore(&mut best, 2, |i| [99., 1., 2., 2., f32::NAN][i]);
    assert_eq!(best, [Hit { score: 2., row: 2 }, Hit { score: 2., row: 3 }]);
}
