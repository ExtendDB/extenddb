// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `Score` of one `SearchVectors` hit, in the arithmetic Amazon `DynamoDB` uses.
//!
//! The service computes each score in single precision from the stored `f32`
//! components and answers the `f32` result. A sum of products here adds its terms
//! as the service does for the measured rows: fewer than 8 terms in double
//! precision, rounded once to `f32`; 8 or more in sixteen `f32` lanes, term `i`
//! fused into lane `i % 16` with one rounding, whose sums are then added in halves,
//! 16 to 8 to 4 to 2 to 1.
//!
//! Measured in us-east-1 on 2026-12-16 and 2026-12-17. The service does not always
//! give one answer in the last place: between two identical searches, or on another
//! table with the same items, some scores changed by one unit.

use extenddb_core::types::DistanceFunction;

/// Score one candidate under the index's distance function.
///
/// Cosine and Euclidean are distances, so smaller is more similar; dot product is
/// a similarity, so larger is. The caller must not compare scores across
/// functions, which is why the search output reports which one was used.
///
/// A Euclidean distance or a dot product beyond the `f32` range is answered as
/// `f32::MAX` with its sign, as the service answers it (measured 2026-12-16: `1e19`
/// against `-1e19` under Euclidean, `2e19` against `2e19` and `-2e19` under dot
/// product). Without the bound the score is an infinity, which `serde_json` renders as
/// `null` on a 200 response.
#[must_use]
#[allow(clippy::cast_possible_truncation)] // rounds to f32, as the service does
pub fn score(function: DistanceFunction, query: &[f32], candidate: &[f32]) -> f64 {
    let n = query.len().min(candidate.len());
    let score = match function {
        DistanceFunction::Cosine => cosine(query, candidate),
        DistanceFunction::Euclidean => sum_of_products(n, |i| {
            let d = query[i] - candidate[i];
            (d, d)
        })
        .sqrt(),
        DistanceFunction::DotProduct => {
            let dot = sum_of_products(n, |i| (query[i], candidate[i]));
            if dot.is_nan() {
                // An overflow to both infinities. Not measured: no vector whose score
                // can be NaN in the service is sent to it. The double-precision value
                // is a number, so the client gets one.
                dot_f64(query, candidate) as f32
            } else {
                dot
            }
        }
    };
    f64::from(score.clamp(-f32::MAX, f32::MAX))
}

/// The cosine distance `1 - qc / sqrt(qq * cc)` over the `f32` sums of products, with
/// the product, the root, the quotient and `1 - x` in double precision and rounded
/// once. `[1, 0, 0]` against `[-0.62366295, 0.97999024, 0.96611416]` answered
/// `1.4127854108810425` in 8 of 8 searches; with the quotient in `f32` it is
/// `1.412785291671753`.
///
/// Where a squared norm is zero in `f32`, the service answered `1` when that
/// vector's nonzero components all lie in its first `4 * (n / 4)` places, and
/// otherwise `0` or `2` by the sign of the inner product: the `f32` quotient is an
/// infinity, clamped. Measured 2026-12-17 at 3, 4, 5, 6, 8 and 16 dimensions with
/// `1e-30` and `2e-30` components on either side; at 3, 5 and 6 dimensions some
/// searches answered `1` where this gives `0` or `2`.
///
/// Below 4 dimensions, a squared norm that overflows `f32` next to a normal one
/// answered `1`, the `f32` result `1 - qc / inf`, for either sign of the inner
/// product (`[1]` and `[-1]` against `[3e19]`, `[1, 0, 0]` and `[-1, 0, 0]` against
/// `[3e19, 0, 0]` and `[-3e19, 0, 0]`). At 4, 5 and 8 dimensions it answered the true
/// distance, and so did `[3e-23, 0, 0]` against `[-3e19, 0, 0]`, whose query's squared
/// norm is subnormal (`2` in 12 of 12 searches). Those inputs, and any other input
/// whose squared norms are not both normal, take the double-precision cosine.
#[allow(clippy::cast_possible_truncation)] // rounds to f32, as the service does
fn cosine(query: &[f32], candidate: &[f32]) -> f32 {
    let n = query.len().min(candidate.len());
    let qq = sum_of_products(n, |i| (query[i], query[i]));
    let cc = sum_of_products(n, |i| (candidate[i], candidate[i]));
    let qc = sum_of_products(n, |i| (query[i], candidate[i]));
    if qq.is_normal() && cc.is_normal() {
        // Clamped because the quotient can exceed 1 for parallel vectors of different
        // lengths, which would report a NEGATIVE distance. Cosine distance has domain
        // [0, 2].
        let similarity = f64::from(qc) / (f64::from(qq) * f64::from(cc)).sqrt();
        return (1.0 - similarity.clamp(-1.0, 1.0)) as f32;
    }
    if qq == 0.0 || cc == 0.0 {
        let zero = if qq == 0.0 { query } else { candidate };
        if qc == 0.0 || zero[n - n % 4..n].iter().all(|x| *x == 0.0) {
            return 1.0;
        }
        return 1.0 - qc.signum();
    }
    let overflow = (qq.is_infinite() && cc.is_normal()) || (cc.is_infinite() && qq.is_normal());
    if n < 4 && overflow && qc.is_finite() {
        return 1.0;
    }
    cosine_f64(query, candidate) as f32
}

/// The cosine distance in double precision, for inputs whose `f32` norms do not fit.
fn cosine_f64(query: &[f32], candidate: &[f32]) -> f64 {
    let query_norm = norm(query);
    let candidate_norm = norm(candidate);
    if query_norm == 0.0 || candidate_norm == 0.0 {
        // Undefined angle. Reported as maximally distant rather than as an error,
        // matching how a zero vector is treated elsewhere.
        return 1.0;
    }
    1.0 - (dot_f64(query, candidate) / (query_norm * candidate_norm)).clamp(-1.0, 1.0)
}

/// The sum of `x * y` over the `n` pairs that `term` gives, added as the service
/// adds them: fewer than 8 in double precision, rounded once to `f32`; 8 or more in
/// sixteen `f32` lanes, each term fused into lane `i % 16` with one rounding
/// (`mul_add`), the lanes then added in halves.
///
/// With 16777216 and seven `1`s the sum is `16777222`, where a serial `f32` sum
/// gives `16777216` and the exact sum is `16777223` (issue #1952).
#[allow(clippy::cast_possible_truncation)] // rounds to f32, as the service does
fn sum_of_products(n: usize, term: impl Fn(usize) -> (f32, f32)) -> f32 {
    if n < 8 {
        return (0..n)
            .map(|i| {
                let (x, y) = term(i);
                f64::from(x) * f64::from(y)
            })
            .sum::<f64>() as f32;
    }
    let mut lanes = [0.0f32; 16];
    for i in 0..n {
        let (x, y) = term(i);
        lanes[i % 16] = x.mul_add(y, lanes[i % 16]);
    }
    let mut width = 8;
    while width > 0 {
        let (low, high) = lanes[..2 * width].split_at_mut(width);
        for (sum, other) in low.iter_mut().zip(high.iter()) {
            *sum += *other;
        }
        width /= 2;
    }
    lanes[0]
}

/// The Euclidean norm of a vector, in double precision.
///
/// Not the shared `vector_norm`, which returns an `f32` and is what the stored `nrm`
/// column holds: squaring an `f32` component in `f32` overflows above about 1.8e19
/// and underflows below about 1e-22, both well inside the range of components
/// validation accepts. Here each component is widened before it is squared, so the
/// result is finite over the whole valid domain (4096 components at `f32::MAX` sum
/// to 4.7e80) and zero only for a vector of zeros.
#[must_use]
pub fn norm(components: &[f32]) -> f64 {
    components
        .iter()
        .map(|x| f64::from(*x) * f64::from(*x))
        .sum::<f64>()
        .sqrt()
}

/// The inner product of two vectors, in double precision.
fn dot_f64(a: &[f32], b: &[f32]) -> f64 {
    a.iter()
        .zip(b)
        .map(|(x, y)| f64::from(*x) * f64::from(*y))
        .sum()
}

/// The best `k` hits offered so far, ordered by the index's distance function.
///
/// Both backends score every candidate of the partition and keep the best `k` here,
/// so an answer never leaves out a candidate that scores better than a hit it holds.
/// A hit whose score equals one already kept goes after it, so hits with equal scores
/// keep the order in which they were offered. A full sort of the partition would
/// dominate the scan for a large partition and is unnecessary: only `k` hits are ever
/// returned, and the common case after the first `k` candidates is a single
/// comparison against the current worst.
pub struct TopK<T> {
    k: usize,
    function: DistanceFunction,
    hits: Vec<(f64, T)>,
}

impl<T> TopK<T> {
    /// Keep at most `k` hits, ordered by `function`.
    #[must_use]
    pub fn new(k: usize, function: DistanceFunction) -> Self {
        Self {
            k,
            function,
            hits: Vec::with_capacity(k.saturating_add(1)),
        }
    }

    /// Offer one candidate with its score.
    pub fn offer(&mut self, score: f64, hit: T) {
        if self.k == 0 {
            return;
        }
        if self.hits.len() == self.k && !self.function.ranks_before(score, self.hits[self.k - 1].0)
        {
            return;
        }
        let pos = self
            .hits
            .iter()
            .position(|(s, _)| self.function.ranks_before(score, *s))
            .unwrap_or(self.hits.len());
        self.hits.insert(pos, (score, hit));
        self.hits.truncate(self.k);
    }

    /// The kept hits with their scores, most similar first.
    #[must_use]
    pub fn into_hits(self) -> Vec<(f64, T)> {
        self.hits
    }
}

#[cfg(test)]
#[allow(clippy::float_cmp, clippy::unreadable_literal)] // exact answers, as the service writes them
mod tests {
    use super::*;
    use extenddb_core::types::DistanceFunction::{Cosine, DotProduct, Euclidean};

    const MAX: f64 = f32::MAX as f64;

    /// `16777216` at position `p` of `N` components, and `1` in the others.
    const fn big_at<const N: usize>(p: usize) -> [f32; N] {
        let mut v = [1.0; N];
        v[p] = 16_777_216.0;
        v
    }

    /// Scores measured on Amazon `DynamoDB` in us-east-1, each the same in every
    /// search of it. The rows of issue #1952 (measured 13, 14 and 20 Nov 2026 and again
    /// on 2026-12-16) and the rows of each sum path (2026-12-16) came back the same in
    /// six searches; the bounds at the edge of the `f32` range (2026-12-16) and the
    /// cosine rows of 2026-12-17 in each of two to twelve. `16777217` and
    /// `1.000000059604644775390625`, as the issue writes them, narrow to `16777216`
    /// and `1` when they are stored.
    const MEASURED: &[(DistanceFunction, &[f32], &[f32], f64)] = &[
        (
            Cosine,
            &[1.0, 0.0, 0.0],
            &[0.6, 0.8, 0.0],
            0.3999999761581421,
        ),
        (Cosine, &[1.0, 0.0, 0.0], &[0.1, 16_777_216.0, 1.0], 1.0),
        (
            Euclidean,
            &[1.0, 0.0, 0.0],
            &[0.6, 0.8, 0.0],
            0.8944271802902222,
        ),
        (
            Euclidean,
            &[1.0, 0.0, 0.0],
            &[0.1, 16_777_216.0, 1.0],
            16_777_216.0,
        ),
        (
            DotProduct,
            &[1.0, 0.0, 0.0],
            &[0.6, 0.8, 0.0],
            0.6000000238418579,
        ),
        (
            DotProduct,
            &[1.0, 0.0, 0.0],
            &[0.1, 16_777_216.0, 1.0],
            0.10000000149011612,
        ),
        (DotProduct, &[1.0; 8], &big_at::<8>(0), 16_777_222.0),
        (DotProduct, &[1.0; 16], &big_at::<16>(0), 16_777_230.0),
        // Sixteen lanes, not eight.
        (DotProduct, &[1.0; 32], &big_at::<32>(0), 16_777_246.0),
        // Seven terms take the double-precision sum.
        (DotProduct, &[1.0; 7], &big_at::<7>(2), 16_777_222.0),
        // Three terms: a double-precision sum, rounded once.
        (
            DotProduct,
            &[0.848_180_7, 0.091_426_01, 0.034_545_07],
            &[1.471_196, -0.415_586_74, -24.483_309],
            0.364_067_018_032_074,
        ),
        (
            Euclidean,
            &[1.0, 0.0, 0.0],
            &[0.048_929_024, -0.212_856_44, 19.734_388],
            19.758_440_017_700_195,
        ),
        (
            Cosine,
            &[1.0, 0.0, 0.0],
            &[-0.504_023_2, 0.413_495_63, 0.149_452_78],
            1.753_572_106_361_389_2,
        ),
        // The quotient in double precision: in `f32` it gives `1.412785291671753`.
        (
            Cosine,
            &[1.0, 0.0, 0.0],
            &[-0.623_662_95, 0.979_990_24, 0.966_114_16],
            1.412_785_410_881_042_5,
        ),
        // The sums in `f32`: in double precision the cosine is `0.7077395915985107`.
        (
            Cosine,
            &[1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            &[
                0.457_435,
                -0.681_463_1,
                -0.128_792_6,
                0.785_502_43,
                0.002_486_144_2,
                -0.687_668_86,
                -0.814_118_2,
                -0.082_519_67,
            ],
            0.707_739_531_993_866,
        ),
        // The quotient passes 1 before the clamp.
        (
            Cosine,
            &[1.655_760_2, 8.194_081, -5.706_036_6, -8.281_055],
            &[11.590_322, 57.358_57, -39.942_257, -57.967_39],
            0.0,
        ),
        (
            Euclidean,
            &[-1e19, 0.0, 0.0, 0.0],
            &[1e19, 0.0, 0.0, 0.0],
            MAX,
        ),
        (
            Euclidean,
            &[-1e19, 0.0, 0.0, 0.0],
            &[0.0, 0.0, 0.0, 0.0],
            9.999999980506448e18,
        ),
        (
            Euclidean,
            &[-1e19, 0.0, 0.0, 0.0],
            &[1e18, 0.0, 0.0, 0.0],
            1.100000030841058e19,
        ),
        (
            DotProduct,
            &[2e19, 0.0, 0.0, 0.0],
            &[2e19, 0.0, 0.0, 0.0],
            MAX,
        ),
        (
            DotProduct,
            &[2e19, 0.0, 0.0, 0.0],
            &[1e19, 0.0, 0.0, 0.0],
            1.9999999360571385e38,
        ),
        (
            DotProduct,
            &[2e19, 0.0, 0.0, 0.0],
            &[-2e19, 0.0, 0.0, 0.0],
            -MAX,
        ),
        // Below 4 dimensions, a squared norm past the `f32` range next to a normal one
        // gives `1` whatever the sign of the inner product.
        (Cosine, &[1.0], &[3e19], 1.0),
        (Cosine, &[-1.0], &[3e19], 1.0),
        (Cosine, &[-1.0, 0.0, 0.0], &[3e19, 0.0, 0.0], 1.0),
        // Next to a subnormal squared norm, the true distance.
        (Cosine, &[3e-23, 0.0, 0.0], &[-3e19, 0.0, 0.0], 2.0),
        (Cosine, &[1.0, 0.0, 0.0, 0.0], &[3e19, 0.0, 0.0, 0.0], 0.0),
        (
            Cosine,
            &[1.0, 0.0, 0.0, 0.0],
            &[3.4e38, 1e38, 0.0, 0.0],
            0.04063449800014496,
        ),
        (Cosine, &[3.4e38, 0.0, 0.0, 0.0], &[1.0, 0.0, 0.0, 0.0], 0.0),
        (
            Cosine,
            &[1.0, 0.0, 0.0, 0.0, 0.0],
            &[3e19, 0.0, 0.0, 0.0, 0.0],
            0.0,
        ),
        (
            Cosine,
            &[1.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            &[3e19, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            0.0,
        ),
        // A squared norm that is zero in `f32`: `1` while the vector's nonzero
        // components lie in its first `4 * (n / 4)` places, else `0` or `2` by the
        // sign of the inner product.
        (
            Cosine,
            &[1.0, 0.5, 0.25, 1.0, 0.5, 0.25, 1.0, 0.5],
            &[2e-30, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            1.0,
        ),
        (
            Cosine,
            &[1e-30, 0.0, 0.0, 0.0, 0.0],
            &[0.6, 0.8, 0.0, 0.0, 0.0],
            1.0,
        ),
        (Cosine, &[1.0, 0.5, 0.25, 1.0, 0.5], &[2e-30; 5], 0.0),
        (Cosine, &[-1.0, -0.5, -0.25, -1.0, -0.5], &[2e-30; 5], 2.0),
        (Cosine, &[1.0, 0.5, 0.25], &[2e-30, 0.0, 0.0], 0.0),
    ];

    /// Measured rows whose vectors are written as text: function, query, item, score.
    const LONG: &[(DistanceFunction, &str, &str, f64)] = &[
        // Sixteen lanes, each term fused: unfused lanes give `16216.734375`.
        (
            DotProduct,
            concat!(
                "10.903556 0.77092266 0.54967076 -217.20123 -0.48294654 -0.03572146 ",
                "-0.14966157 -0.2944323 0.17303568 0.51271087 -730.56836 -0.5656119 ",
                "0.62959385 -0.029217735 0.10062622 0.4266709 -0.4179465 -0.12198819 ",
                "-0.45507196 -202.14525 0.83393204 2.6836786 85.53464 443.6918 1.2240443 ",
                "-0.37286162 0.0014994071 -0.6814237 -91.86854 -333.10837 239.89153 ",
                "-0.67555195",
            ),
            concat!(
                "-0.047685657 631.18787 0.8802379 -0.001254107 -0.5362626 38.061672 ",
                "-0.7709216 0.0774674 0.028910467 -31.013767 -16.48535 0.53553635 ",
                "64.205185 -779.46704 0.86663115 -663.2265 0.7033031 -0.9253846 -4.408435 ",
                "-0.16498594 -97.62359 -0.0336495 -9.291241 0.31128684 -5.3761587 ",
                "-2.2453246 0.6087455 405.06207 15.998413 0.5110544 27.294357 -0.18236595",
            ),
            16216.732421875,
        ),
    ];

    fn components(text: &str) -> Vec<f32> {
        text.split_whitespace()
            .map(|t| t.parse().expect("a component"))
            .collect()
    }

    /// Every row is checked, and every wrong row is reported.
    #[test]
    fn each_score_is_the_measured_single_precision_answer() {
        let rows = MEASURED
            .iter()
            .map(|(f, q, c, s)| (*f, q.to_vec(), c.to_vec(), *s))
            .chain(
                LONG.iter()
                    .map(|(f, q, c, s)| (*f, components(q), components(c), *s)),
            );
        let wrong: Vec<String> = rows
            .filter_map(|(function, query, candidate, measured)| {
                let got = score(function, &query, &candidate);
                (got != measured).then(|| {
                    format!("{function:?} {query:?} {candidate:?}: {got}, measured {measured}")
                })
            })
            .collect();
        assert!(
            wrong.is_empty(),
            "{} rows differ:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    }

    /// Two lanes overflow to `+inf` and `-inf`, and their sum is NaN. The score is
    /// the double-precision value. Not measured: no vector whose score can be NaN in
    /// the service is sent to it.
    #[test]
    fn a_dot_product_whose_lanes_overflow_both_ways_is_a_number() {
        let query = [2e19, 2e19, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        let candidate = [2e19, -2e19, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0];
        assert!(score(DotProduct, &query, &candidate).is_finite());
    }

    /// The norm is finite for every valid input and zero only for a zero vector:
    /// the smallest positive subnormal is the worst case for underflow and the
    /// dimension cap at `f32::MAX` the worst case for overflow.
    #[test]
    fn the_norm_is_finite_and_only_zero_for_a_zero_vector() {
        assert!(norm(&[f32::MAX; 4096]).is_finite());
        assert!(norm(&[1e-30f32; 4]) > 0.0);
        assert!(norm(&[f32::from_bits(1)]) > 0.0);
        assert_eq!(norm(&[0.0f32; 4]), 0.0);
    }

    fn scores<T>(top: TopK<T>) -> Vec<f64> {
        top.into_hits().into_iter().map(|(s, _)| s).collect()
    }

    /// Distances ascend, similarities descend.
    #[test]
    fn top_k_orders_distances_ascending_and_similarities_descending() {
        let mut cosine = TopK::new(2, Cosine);
        let mut dot = TopK::new(2, DotProduct);
        for s in [0.9, 0.1, 0.5] {
            cosine.offer(s, ());
            dot.offer(s, ());
        }
        assert_eq!(scores(cosine), [0.1, 0.5]);
        assert_eq!(scores(dot), [0.9, 0.5]);
    }

    /// Each kept hit keeps its own value: offered worst first, so every insert lands
    /// at the front and an off-by-one would pair a score with a neighbour's value.
    #[test]
    fn a_kept_hit_keeps_its_own_value() {
        let mut top = TopK::new(3, Cosine);
        for (score, tag) in [(0.9, 9), (0.5, 5), (0.1, 1)] {
            top.offer(score, tag);
        }
        assert_eq!(top.into_hits(), [(0.1, 1), (0.5, 5), (0.9, 9)]);
    }

    /// Hits with equal scores keep the order in which they were offered, also when a
    /// later one would fit.
    #[test]
    fn equal_scores_keep_the_order_they_were_offered_in() {
        let mut top = TopK::new(3, DotProduct);
        for (score, tag) in [
            (16_777_216.0, "a"),
            (16_777_218.0, "b"),
            (16_777_218.0, "c"),
            (16_777_218.0, "d"),
        ] {
            top.offer(score, tag);
        }
        let tags: Vec<_> = top.into_hits().into_iter().map(|(_, tag)| tag).collect();
        assert_eq!(tags, ["b", "c", "d"]);
    }

    #[test]
    fn top_k_of_zero_keeps_nothing() {
        let mut top = TopK::new(0, Cosine);
        top.offer(0.5, ());
        assert!(top.into_hits().is_empty());
    }
}
