// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `Score` of one `SearchVectors` hit, in the arithmetic Amazon `DynamoDB` uses.
//!
//! The service computes each score in single precision from the stored `f32`
//! components and answers the `f32` result. A sum of products here adds its terms
//! as the service does for the measured rows: fewer than 8 terms in double
//! precision, rounded once to `f32`; 8 or more in sixteen `f32` lanes, term `i` in
//! lane `i % 16`, whose sums are then added in halves, 16 to 8 to 4 to 2 to 1.
//!
//! Measured in us-east-1 on 2026-12-16, 898 scores of 1 to 128 dimensions on four
//! tables, each search sent six times. The service does not give one answer in the
//! last place: between two identical searches 66 to 69 of the 898 scores changed by
//! one unit. This arithmetic gives the measured score for 690 of the 776 scores that
//! came back the same all six times on those tables, and for every row of issue
//! #1952. On a new table with the same items, some of those scores came back one unit
//! different.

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

/// The cosine distance, in single precision while its norms fit in `f32`.
///
/// Where the `f32` norm product overflows and the inner product does not, the
/// service answered the `f32` result `1 - qc / inf = 1` below 4 dimensions and the
/// true distance at 4 or more (measured 2026-12-16 and 2026-12-17, `[1, 0, ...]`
/// against `[3e19, 0, ...]`): `1` at 1 and 3 dimensions, `1` and `0` to two
/// identical searches at 2, and `0` at 4, 5 and 8. At 4 dimensions,
/// `[3.4e38, 1e38, 0, 0]` against `[1, 0, 0, 0]` gave the true `0.040634498`. Those
/// inputs at 4 or more dimensions, and inputs whose norms underflow or whose inner
/// product overflows, are computed in double precision and rounded.
#[allow(clippy::cast_possible_truncation)] // rounds to f32, as the service does
fn cosine(query: &[f32], candidate: &[f32]) -> f32 {
    let n = query.len().min(candidate.len());
    let qq = sum_of_products(n, |i| (query[i], query[i]));
    let cc = sum_of_products(n, |i| (candidate[i], candidate[i]));
    let qc = sum_of_products(n, |i| (query[i], candidate[i]));
    let norms = qq * cc;
    if norms.is_normal() {
        // Clamped because the quotient can exceed 1 by one unit in the last place
        // for parallel vectors of different lengths, which would report a NEGATIVE
        // distance. `[1.6557602, 8.194081, -5.7060366, -8.281055]` against 7 times
        // itself gives `1.0000001`, and the service answered `0` (measured
        // 2026-12-17). Cosine distance has domain [0, 2].
        return 1.0 - (qc / norms.sqrt()).clamp(-1.0, 1.0);
    }
    if n < 4 && norms.is_infinite() && qc.is_finite() {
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
        // matching how a zero vector is treated elsewhere. Exactly zero, not merely
        // small: with an f32 norm a vector of 1e-30 components read as zero, so every
        // row scored 1.0 and the search returned a ranking it had not computed.
        return 1.0;
    }
    1.0 - (dot_f64(query, candidate) / (query_norm * candidate_norm)).clamp(-1.0, 1.0)
}

/// The sum of `x * y` over the `n` pairs that `term` gives, added as the service
/// adds them: fewer than 8 in double precision, rounded once to `f32`; 8 or more in
/// sixteen `f32` lanes, term `i` in lane `i % 16`, the lanes then added in halves.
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
        lanes[i % 16] += x * y;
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

    /// Scores measured on Amazon `DynamoDB` in us-east-1. The rows of issue #1952
    /// (measured 13, 14 and 20 Nov 2026 and again on 2026-12-16) and the rows of each
    /// sum path (2026-12-16) came back the same in six searches. The bounds at the
    /// edge of the `f32` range (2026-12-16), the cosine overflow at 1, 3, 5 and 8
    /// dimensions and a clamped parallel pair (2026-12-17) came back the same in each
    /// of two to four searches. `16777217` and `1.000000059604644775390625`, as the
    /// issue writes them, narrow to `16777216` and `1` when they are stored.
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
        // The cosine square root and quotient in single precision.
        (
            Cosine,
            &[1.0, 0.0, 0.0],
            &[-0.504_023_2, 0.413_495_63, 0.149_452_78],
            1.753_572_106_361_389_2,
        ),
        // The quotient is `1.0000001` before the clamp.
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
        // Below 4 dimensions an overflowed norm product gives `1`.
        (Cosine, &[1.0], &[3e19], 1.0),
        (Cosine, &[1.0, 0.0, 0.0], &[3e19, 0.0, 0.0], 1.0),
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
    ];

    #[test]
    fn each_score_is_the_measured_single_precision_answer() {
        for (function, query, candidate, expected) in MEASURED {
            assert_eq!(
                score(*function, query, candidate),
                *expected,
                "{function:?} {query:?} {candidate:?}"
            );
        }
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
}
