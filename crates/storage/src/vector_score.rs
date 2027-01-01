// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `Score` of one `SearchVectors` hit, in the arithmetic Amazon `DynamoDB` uses.
//!
//! The service computes each score in single precision from the stored `f32`
//! components and answers the `f32` result. A sum of products here adds its terms
//! as the service does for the measured rows. A dot product or Euclidean sum of
//! fewer than 8 terms is in double precision, rounded once to `f32`, with the
//! products of the first `4 * (n / 4)` terms rounded to `f32` first. The cosine's
//! sums, and the others from 8 terms, are in sixteen `f32` lanes, term `i` added to
//! lane `i % 16` with one rounding, whose sums are then added in halves, 16 to 8 to
//! 4 to 2 to 1.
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
/// product; 2026-12-17: `3.4e38` in one, two or every component of 1, 3, 4 and 8
/// dimensions against queries of either sign). Without the bound the score is an
/// infinity, which `serde_json` renders as `null` on a 200 response.
///
/// A dot product whose `f32` terms reach both infinities is NaN in single precision,
/// and the service answered `-f32::MAX` for it (4 dimensions, 9 of 9 searches,
/// 2026-12-17), so it ranks last.
#[must_use]
#[allow(clippy::cast_possible_truncation)] // rounds to f32, as the service does
pub fn score(function: DistanceFunction, query: &[f32], candidate: &[f32]) -> f64 {
    let n = query.len().min(candidate.len());
    let score = match function {
        DistanceFunction::Cosine => cosine(query, candidate),
        DistanceFunction::Euclidean => sum_of_products(
            n,
            |i| {
                let d = query[i] - candidate[i];
                (d, d)
            },
            |i| {
                let d = f64::from(query[i]) - f64::from(candidate[i]);
                d * d
            },
        )
        .sqrt(),
        DistanceFunction::DotProduct => {
            let dot = sum_of_products(
                n,
                |i| (query[i], candidate[i]),
                |i| f64::from(query[i]) * f64::from(candidate[i]),
            );
            if dot.is_nan() { -f32::MAX } else { dot }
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
/// The three sums take [`lanes`] at every length. At 2 to 6 dimensions, with random
/// queries and items on two tables (2026-12-17), 345 of the 355 scores that came back
/// the same in all 8 searches fit the lanes. With each sum below 8 terms in double
/// precision over `f32` products, 308 fit; with exact products, 283.
///
/// At 1 dimension two vectors are parallel or opposite, and the service answered
/// `0` or `2` (`[-1]` against `[-0.28353956]`: `0` in 8 of 8 searches, where the
/// quotient above gives `7.745864394337332e-9`).
///
/// Where a squared norm is zero in `f32` and the other is finite, the service
/// answered `1` when the nonzero components of a vector whose squared norm is zero
/// all lie in its first `4 * (n / 4)` places, and otherwise `0` or `2` by the sign of
/// the inner product in double precision, `2` where it is zero. Where both squared
/// norms are zero, either vector can give the `1` (`[0, 0, 0, 0, 1e-30]` against
/// `[2e-30, 0, 0, 0, 0]`: `1` in 4 of 4 searches). The sign is read before the inner
/// product rounds to `f32`, where it can round to zero (`[1e-30, 0, 0]` against
/// itself: `0`, and against `[-1e-30, 0, 0]`: `2`). Measured 2026-12-17 at 3, 4, 5,
/// 6, 8 and 16 dimensions with `1e-30` and `2e-30` components on either side; at 3,
/// 5 and 6 dimensions some searches answered `1` where this gives `0` or `2`. Next
/// to an infinite squared norm the service answered the true distance
/// (`[1e-30, 0, ...]` against `[3e19, 0, ...]` at 8 dimensions: `0` in 8 of 8).
///
/// Below 4 dimensions, a squared norm that overflows `f32` next to a normal one
/// answered `1`, the `f32` result `1 - qc / inf`, for either sign of the inner
/// product (`[1]` and `[-1]` against `[3e19]`, `[1, 0, 0]` and `[-1, 0, 0]` against
/// `[3e19, 0, 0]` and `[-3e19, 0, 0]`). The rule holds while the inner product is in
/// the `f32` range in either of two sums: the lanes, or the `f32` products added in
/// double precision and rounded once to `f32`. Either sum can overflow where the
/// other does not: at 3 dimensions the lanes add the products of places 0 and 2
/// first. Items with components from about `1e18` to `3.3e38` answered `1` or the
/// double-precision distance from one search to the next on two tables. They
/// answered `1` about as often whichever sum overflows (80 pairs, 40 searches each,
/// and 20 pairs, 20 searches each, 2026-12-17). Other tables answered `1` in 10 of
/// 10 searches for 11 of 14 pairs whose lanes overflow, and in 50 of 50 for 4 of 6
/// pairs whose second sum overflows. At 4, 5 and 8 dimensions the service answered
/// the true distance, and so did `[3e-23, 0, 0]` against `[-3e19, 0, 0]`, whose
/// query's squared norm is subnormal (`2` in 12 of 12 searches). Those inputs, an
/// inner product past the `f32` range in both sums, and any other input whose squared
/// norms are not both normal take the double-precision cosine. Where an `f32` product
/// or both sums overflow, the service also answered `1` or the double-precision
/// distance from one search to the next (7 pairs at 3 dimensions, 20 searches each,
/// 2026-12-17).
#[allow(clippy::cast_possible_truncation)] // rounds to f32, as the service does
fn cosine(query: &[f32], candidate: &[f32]) -> f32 {
    let n = query.len().min(candidate.len());
    let sum = |a: &[f32], b: &[f32]| lanes(n, |i| (a[i], b[i]));
    let qq = sum(query, query);
    let cc = sum(candidate, candidate);
    let qc = sum(query, candidate);
    if qq.is_normal() && cc.is_normal() {
        if n == 1 {
            return if qc > 0.0 { 0.0 } else { 2.0 };
        }
        // Clamped because the quotient can exceed 1 for parallel vectors of different
        // lengths, which would report a NEGATIVE distance. Cosine distance has domain
        // [0, 2].
        let similarity = f64::from(qc) / (f64::from(qq) * f64::from(cc)).sqrt();
        return (1.0 - similarity.clamp(-1.0, 1.0)) as f32;
    }
    if (qq == 0.0 && cc.is_finite()) || (cc == 0.0 && qq.is_finite()) {
        let block_only = |v: &[f32]| v[n - n % 4..n].iter().all(|x| *x == 0.0);
        if (qq == 0.0 && block_only(query)) || (cc == 0.0 && block_only(candidate)) {
            return 1.0;
        }
        return if dot_f64(query, candidate) > 0.0 {
            0.0
        } else {
            2.0
        };
    }
    let overflow = (qq.is_infinite() && cc.is_normal()) || (cc.is_infinite() && qq.is_normal());
    let inner = || {
        sum_of_products(
            n,
            |i| (query[i], candidate[i]),
            |i| f64::from(query[i] * candidate[i]),
        )
    };
    if n < 4 && overflow && (qc.is_finite() || inner().is_finite()) {
        return 1.0;
    }
    cosine_f64(query, candidate) as f32
}

/// The cosine distance in double precision, for inputs whose `f32` norms do not fit:
/// `1 - qc / sqrt(qq * cc)` with one root of the product, as the service answered
/// (`[1, 1, 0, 0]` against `[3e19, 3e19, 0, 0]`: `0` in 3 of 3 searches, where the
/// product of two roots gives `1.1102230246251565e-16`). The product is finite and
/// nonzero over the whole valid domain: at most 4096 components at `f32::MAX` on
/// each side give 2.2e161, and the smallest subnormal on each side 3.8e-180.
fn cosine_f64(query: &[f32], candidate: &[f32]) -> f64 {
    let qq = dot_f64(query, query);
    let cc = dot_f64(candidate, candidate);
    if qq == 0.0 || cc == 0.0 {
        // Undefined angle. Reported as maximally distant rather than as an error,
        // matching how a zero vector is treated elsewhere.
        return 1.0;
    }
    1.0 - (dot_f64(query, candidate) / (qq * cc).sqrt()).clamp(-1.0, 1.0)
}

/// The sum of `x * y` over the `n` pairs that `term` gives, added as the service
/// adds a dot product or a Euclidean distance: fewer than 8 in double precision and
/// rounded once to `f32`, the first `4 * (n / 4)` as `f32` products and the last
/// `n % 4` as `tail` gives them in double precision; 8 or more in [`lanes`].
///
/// Below 8 terms the measured dot products and Euclidean distances fit products
/// that are exact in the last `n % 4` places (`[0.8481807, 0.09142601, 0.03454507]`
/// against `[1.471196, -0.41558674, -24.483309]`: `0.364067018032074` in 7 of 7
/// searches on two tables, where `f32` products give `0.36406710743904114`).
#[allow(clippy::cast_possible_truncation)] // rounds to f32, as the service does
fn sum_of_products(
    n: usize,
    term: impl Fn(usize) -> (f32, f32),
    tail: impl Fn(usize) -> f64,
) -> f32 {
    if n >= 8 {
        return lanes(n, term);
    }
    let block = n - n % 4;
    (0..n)
        .map(|i| {
            if i < block {
                let (x, y) = term(i);
                f64::from(x * y)
            } else {
                tail(i)
            }
        })
        .sum::<f64>() as f32
}

/// The sum of `x * y` over the `n` pairs that `term` gives in sixteen `f32` lanes,
/// each term added to lane `i % 16` with one rounding, the lanes then added in halves,
/// 16 to 8 to 4 to 2 to 1. The cosine's three sums take this path at every length:
/// below 8 terms each lane holds one `f32` product.
///
/// With 16777216 and seven `1`s the sum is `16777222`, where a serial `f32` sum
/// gives `16777216` and the exact sum is `16777223` (issue #1952).
///
/// A lane step takes the product and the sum in double precision and rounds once to
/// `f32`, which the default x86-64 target compiles inline (`f32::mul_add` is a call
/// to `fmaf` there). The product of two `f32` values is exact in double precision,
/// so the step differs from a fused multiply-add only where the double-precision sum
/// rounds onto the midpoint of two `f32` values that the exact sum is not on: no sum
/// of the 1,563 sums of 8 or more terms in the measured rows does.
#[allow(clippy::cast_possible_truncation)] // rounds to f32, as the service does
fn lanes(n: usize, term: impl Fn(usize) -> (f32, f32)) -> f32 {
    let mut lanes = [0.0f32; 16];
    for i in 0..n {
        let (x, y) = term(i);
        let lane = &mut lanes[i % 16];
        *lane = (f64::from(x) * f64::from(y) + f64::from(*lane)) as f32;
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

/// The squared norm of a vector as the cosine sums it, in [`lanes`].
#[must_use]
pub fn cosine_squared_norm(v: &[f32]) -> f32 {
    lanes(v.len(), |i| (v[i], v[i]))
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
    /// rows of 2026-12-17 in each of two to twelve. `16777217` and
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
        // Seven terms, added in double precision.
        (DotProduct, &[1.0; 7], &big_at::<7>(2), 16_777_222.0),
        // Three and six terms: the products of the last `n % 4` terms exact. With
        // every product rounded to `f32` these are `0.36406710743904114` and
        // `218.1411590576172`.
        (
            DotProduct,
            &[0.848_180_7, 0.091_426_01, 0.034_545_07],
            &[1.471_196, -0.415_586_74, -24.483_309],
            0.364_067_018_032_074,
        ),
        (
            DotProduct,
            &[
                0.001_154_342_3,
                0.063_739_78,
                -0.445_595_35,
                51.475_883,
                0.963_197_47,
                -0.032_300_71,
            ],
            &[
                -0.771_396,
                0.003_946_798,
                -8.637_95,
                -0.970_810_65,
                274.333_95,
                -0.877_566_64,
            ],
            218.141_174_316_406_25,
        ),
        // The differences of the last `n % 4` places in double precision: with `f32`
        // differences and products this is `19.758438110351562`, and with `f32`
        // differences and exact products the second row is `1.3947715759277344`.
        (
            Euclidean,
            &[1.0, 0.0, 0.0],
            &[0.048_929_024, -0.212_856_44, 19.734_388],
            19.758_440_017_700_195,
        ),
        (
            Euclidean,
            &[0.848_180_7, 0.091_426_01, 0.034_545_07],
            &[-0.504_023_2, 0.413_495_63, 0.149_452_78],
            1.394_771_695_137_024,
        ),
        // Four terms: the products rounded to `f32` first. With exact products, and in
        // sixteen `f32` lanes, the sum is `0.09300269186496735`.
        (
            DotProduct,
            &[0.059_621_807, 0.018_891_58, -0.061_204_39, -0.582_412_5],
            &[0.280_346_18, -0.065_573_37, -0.022_561_12, -0.130_742_2],
            0.093_002_699_315_547_94,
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
        // The sums of a cosine take the products rounded to `f32` too: with exact
        // products this is `0.1293979287147522`.
        (
            Cosine,
            &[1.0, 2.0],
            &[-0.027_274_178, 0.537_236_2],
            0.129_397_884_011_268_62,
        ),
        // At 1 dimension, `0` or `2`: the quotient gives `7.745864394337332e-9`.
        (Cosine, &[-1.0], &[-0.283_539_56], 0.0),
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
        // One root of the product of the squared norms: with the product of two roots
        // these are `1.1102230246251565e-16` and `2.220446049250313e-16`.
        (Cosine, &[1.0, 1.0, 0.0, 0.0], &[3e19, 3e19, 0.0, 0.0], 0.0),
        (Cosine, &[1.0, 2.0, 0.0, 0.0], &[2e19, 4e19, 0.0, 0.0], 0.0),
        (
            Cosine,
            &[3.0, 4.0, 0.0, 0.0],
            &[6e19, 8e19, 0.0, 0.0],
            1.110_223_024_625_156_5e-16,
        ),
        (Cosine, &[3.0, 5.0, 0.0, 0.0], &[6e19, 1e20, 0.0, 0.0], 0.0),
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
        // The zero one is the query: the item's last two places are not zero.
        (
            Cosine,
            &[1e-30, 0.0, 0.0, 0.0, 0.0, 0.0],
            &[0.25, -0.75, 0.625, 0.125, -0.375, 0.5],
            1.0,
        ),
        // Both squared norms zero: `1` when either vector's nonzero components lie in
        // its first `4 * (n / 4)` places.
        (
            Cosine,
            &[0.0, 0.0, 0.0, 0.0, 1e-30],
            &[2e-30, 0.0, 0.0, 0.0, 0.0],
            1.0,
        ),
        (Cosine, &[1e-30; 5], &[2e-30, 0.0, 0.0, 0.0, 0.0], 1.0),
        (Cosine, &[1e-30; 5], &[0.0; 5], 1.0),
        // The inner product rounds to zero in `f32`; its sign before rounding decides.
        (Cosine, &[1e-30, 0.0, 0.0], &[1e-30, 0.0, 0.0], 0.0),
        (Cosine, &[1e-30, 0.0, 0.0], &[-1e-30, 0.0, 0.0], 2.0),
        // A zero squared norm next to an infinite one: the true distance.
        (
            Cosine,
            &[1e-30, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            &[3e19, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0],
            0.0,
        ),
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
        // The cosine's sums in sixteen lanes below 8 terms, each row the same in 8 of 8
        // searches on two tables. With each sum in double precision over `f32` products
        // these are 1.0764687061309814, 0.21694998443126678, 1.543682336807251,
        // 1.7347476482391357, 0.541303813457489, 1.822268009185791, 0.8309361338615417,
        // 1.4852405786514282, 0.684825599193573 and 1.9135615825653076.
        (
            Cosine,
            "0.38920364 0.7682093 -0.040397126",
            "0.6768842 -0.4580894 -0.56672865",
            1.076468825340271,
        ),
        (
            Cosine,
            "0.38920364 0.7682093 -0.040397126",
            "0.9168069 0.68828535 0.5647981",
            0.21695001423358917,
        ),
        (
            Cosine,
            "0.9429229 -0.90535706 0.082319684 -0.96935934",
            "0.22436032 0.4393952 0.41113502 0.7343639",
            1.5436822175979614,
        ),
        (
            Cosine,
            "0.9429229 -0.90535706 0.082319684 -0.96935934",
            "-0.1798684 0.0095740035 -0.017044477 0.6605782",
            1.7347475290298462,
        ),
        (
            Cosine,
            "0.9429229 -0.90535706 0.082319684 -0.96935934",
            "0.5381453 -0.77857274 -0.6289249 0.29246497",
            0.5413038730621338,
        ),
        (
            Cosine,
            "-0.18610147 -0.004420608 0.6910132 0.15055102 -0.48759767",
            "-0.24313322 -0.21001211 -0.95294666 0.22927383 0.54228216",
            1.8222678899765015,
        ),
        (
            Cosine,
            "-0.18610147 -0.004420608 0.6910132 0.15055102 -0.48759767",
            "0.25385287 -0.5250931 0.90686274 0.27736133 0.8515331",
            0.8309361934661865,
        ),
        (
            Cosine,
            "0.034059495 0.45938912 -0.6875518 -0.5707417 0.7985085 0.8626884",
            "-0.61662066 -0.87994677 -0.9100354 0.38910204 -0.924689 -0.76331556",
            1.4852406978607178,
        ),
        (
            Cosine,
            "0.034059495 0.45938912 -0.6875518 -0.5707417 0.7985085 0.8626884",
            "-0.0011793744 0.48322853 -0.7296495 0.5593181 -0.5564226 0.8759471",
            0.6848255395889282,
        ),
        (
            Cosine,
            "0.15558098 -0.43447393 0.16341497 -0.09708595 -0.6596585 -0.5411672",
            "-0.23691292 0.91495144 0.30809677 0.5202312 0.99054426 0.9298287",
            1.913561463356018,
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

    /// Two terms overflow to `+inf` and `-inf`, and their sum is NaN in `f32`. The
    /// service answered `-f32::MAX` for such a sum at 4 dimensions (9 of 9 searches,
    /// 2026-12-17), where the double-precision sum is past `+f32::MAX`; these vectors
    /// are not sent to it.
    #[test]
    fn a_dot_product_whose_terms_overflow_both_ways_ranks_last() {
        for (query, candidate) in [
            (&[3e19, 2e19, 0.0, 0.0][..], &[3e19, -2e19, 0.0, 0.0][..]),
            (
                &[3e19, 2e19, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0][..],
                &[3e19, -2e19, 0.0, 0.0, 0.0, 0.0, 0.0, 0.0][..],
            ),
        ] {
            assert_eq!(score(DotProduct, query, candidate), -MAX, "{query:?}");
        }
    }

    /// An inner product past the `f32` range in both sums, next to an overflowed
    /// squared norm, takes the double-precision cosine, not the rule below 4
    /// dimensions. So does a pair whose `f32` product overflows where the exact inner
    /// product is in range. At 3 dimensions the service answered `1` or the
    /// double-precision distance for such pairs from one search to the next
    /// (2026-12-17). The last pair pins the rounding of the second sum to `f32`: its
    /// sum `6e38` is finite in double precision.
    #[test]
    fn an_overflowed_inner_product_takes_the_double_precision_cosine() {
        assert_eq!(score(Cosine, &[2.0], &[3.4e38]), 0.0);
        assert_eq!(
            score(Cosine, &[2.0, 1.0, 0.0], &[3e38, -3e38, 0.0]),
            0.683_772_206_306_457_5
        );
        assert_eq!(score(Cosine, &[1.0, 1.0, 0.0], &[3e38, 3e38, 0.0]), 0.0);
    }

    /// The rule below 4 dimensions also holds where the lanes are finite and the `f32`
    /// products added in double precision round past the `f32` range. The service
    /// answered `1` and `0.1950351595878601` for this pair from one search to the next
    /// (2026-12-17).
    #[test]
    fn the_overflow_rule_reads_the_lanes_too() {
        let candidate = [1.990_437e38, 6.409_797_7e31, 1.412_386e38];
        assert_eq!(score(Cosine, &[1.0, 1.0, 1.0], &candidate), 1.0);
    }

    /// The rule below 4 dimensions reads the inner product as the `f32` products added
    /// in double precision. The lanes of this pair overflow, because they add the
    /// products of places 0 and 2 first, and that sum is finite. The service answered
    /// `1` and `0.7795467972755432` for this pair from one search to the next
    /// (2026-12-17), as it did for pairs whose lanes do not overflow.
    #[test]
    fn the_overflow_rule_reads_the_inner_product_in_double_precision() {
        let query = [-3.93257, 0.881_988_8, -0.819_061_6];
        let candidate = [-3.029_846_2e37, -8.889_148e37, -3.293_706_7e38];
        assert_eq!(score(Cosine, &query, &candidate), 1.0);
    }

    /// Where the inner product is exactly zero next to a zero squared norm, the
    /// service answered `2` at 3 dimensions (2026-12-17). These vectors are `0 / 0` in
    /// `f32`, so they are not sent to it.
    #[test]
    fn a_zero_inner_product_next_to_a_zero_squared_norm_answers_2() {
        assert_eq!(score(Cosine, &[1e-30, 0.0, 0.0], &[0.0, 1e-30, 0.0]), 2.0);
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
