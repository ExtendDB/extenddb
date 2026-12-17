// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The bound read of `SearchVectors` on `PostgreSQL`: the rows of a partition that a
//! [`Band`] around pgvector's value cannot rule out, read by the band's lower bound
//! with a `LIMIT`.

use std::collections::HashMap;

use extenddb_core::types::DistanceFunction;
use extenddb_storage::VectorItemFilter;
use extenddb_storage::error::StorageError;
use futures::TryStreamExt;
use pgvector::Vector;

use crate::vector_search_scan::ScanConnection;

/// Rows of the first read by lower bound, at least.
const FIRST_LIMIT_MIN: i64 = 64;
/// Rows of a read by lower bound, at most. Each read after the first takes eight
/// times the rows of the one before, up to this. The server sorts this many rows of
/// the read within the default `work_mem` of 4 MB, so no read writes temporary files:
/// at 128 dimensions a read of 32,768 rows after a given row sorted on disk (2,592 kB),
/// and one of 16,384 rows in memory (pgvector 0.8.7, `PostgreSQL` 16).
const MAX_LIMIT: i64 = 16_384;
/// Items read per statement while a condition is evaluated during the read.
const ITEM_BATCH: usize = 1024;
/// The stored norms inside which a [`Band`] holds.
const NORM_MIN: f64 = 8.881_784_197_001_252e-16; // 2^-50
const NORM_MAX: f64 = 1_125_899_906_842_624.0; // 2^50
/// The query norms inside which a [`Band`] holds.
const QUERY_NORM_MIN: f64 = 8.673_617_379_884_035e-19; // 2^-60
const QUERY_NORM_MAX: f64 = 4_611_686_018_427_387_904.0; // 2^62

/// How far the scorer's score can lie from pgvector's value `v` for one row:
/// `b0 + b1 * v + b2 * nrm`, with `nrm` the stored norm, in the order of `v` (the
/// negated inner product for dot product).
///
/// Both compute each sum of products in `f32`, pgvector in its order and the scorer
/// in the service's. A sum of `n` products computed in any order of additions, with
/// every product and partial sum inside the `f32` range, lies within
/// `g * sum(|x_i * y_i|) + n * 2^-150` of the exact sum, where `g = n * u / (1 - n * u)`
/// and `u = 2^-24`; the second term covers products below the normal range. By
/// Cauchy-Schwarz, `sum(|q_i * c_i|)` is at most `|q| * |c|`. So:
///
/// - Dot product: the two values differ by at most `2 * g * |q| * |c|` plus the
///   underflow terms, and `nrm` (an `f32` sum, then a root) is within `g` of `|c|`.
/// - Cosine: with both squared norms at least `2^-120`, each of the inner product and
///   the squared norms is within `3 * n * u` of its exact value relative to `|q| * |c|`,
///   `|q|^2` or `|c|^2`, so each quotient lies within `6 * n * u` of the exact cosine,
///   and the scorer's rounding to `f32` adds `2^-23`.
/// - Euclidean: both sum the squares of the differences, each within `u` of the
///   `f32` difference (the scorer takes the last `n % 4` of fewer than 8 in double
///   precision), so each sum is within `g + 2 * u` of the exact one relative, plus
///   the underflow term, and the root halves the relative part.
///
/// The constants take `8 * (n + 2) * u` for every relative term, which covers the
/// roundings of the roots and the double-precision steps with room to spare. They
/// hold while the query's norm lies in `[2^-60, 2^62]` and the stored norm in
/// `[2^-50, 2^50]`: every product and partial sum is then inside the `f32` range
/// (`|q| * |c|` and `(|q| + |c|)^2` are below `2^125`) and every squared norm normal
/// (at least `2^-120`). A row outside its range, such as a stored vector whose `f32`
/// squared norm overflows or underflows and which pgvector scores far from the
/// scorer, gets an infinite band and always reaches the scorer. A query outside its
/// range scores every candidate: its `f32` squared norm, or a product with it, can
/// pass the `f32` range or fall below the normal range, and pgvector's value is then
/// an infinity or NaN for some rows.
///
/// With each row's score within its band, take the `k` rows with the smallest upper
/// bound `v + b`, and let `m` be the largest of those bounds: `k` rows score `m` or
/// better. A row whose lower bound `v - b` passes `m` scores worse than all of them,
/// so it is not a hit, also when scores tie. The search reads rows in the order of the
/// lower bound and stops at the first one that passes `m`.
pub(crate) struct Band {
    b0: f64,
    b1: f64,
    b2: f64,
}

impl Band {
    /// The band for a query, or `None` when the query's norm is outside the range the
    /// bound covers.
    #[allow(clippy::cast_precision_loss)] // a dimension count, far below 2^52
    pub(crate) fn new(
        function: DistanceFunction,
        dimensions: usize,
        query_norm: f64,
    ) -> Option<Self> {
        if !(QUERY_NORM_MIN..=QUERY_NORM_MAX).contains(&query_norm) {
            return None;
        }
        let e = 8.0 * (dimensions as f64 + 2.0) * f64::from(f32::EPSILON) / 2.0;
        // The underflow terms: 4 * sqrt(n * 2^-149).
        let tiny = 4.0 * (dimensions as f64 * 2f64.powi(-149)).sqrt();
        Some(match function {
            DistanceFunction::Cosine => Self {
                b0: 2.0 * e + 2f64.powi(-22),
                b1: 0.0,
                b2: 0.0,
            },
            DistanceFunction::Euclidean => Self {
                b0: tiny,
                b1: e,
                b2: 0.0,
            },
            DistanceFunction::DotProduct => Self {
                b0: e * query_norm * tiny + tiny,
                b1: 0.0,
                b2: e * query_norm,
            },
        })
    }

    /// The lower and upper bound of a row whose order key is `key` and stored norm
    /// `nrm`. The statement orders the rows by `key`: pgvector's value `v`, less
    /// `b2 * nrm` for dot product. The lower bound `v - (b0 + b1 * v + b2 * nrm)` is then
    /// `key - b0 - b1 * v`, which rises with `key` because `b1` is zero where `b2` is
    /// not, and below 1.
    fn bounds(&self, key: f64, nrm: f64) -> (f64, f64) {
        let v = key + self.b2 * nrm;
        let slack = self.b0 + self.b1 * v + self.b2 * nrm;
        (v - slack, v + slack)
    }
}

/// The search statement's parts that both reads share.
pub(crate) struct Statement<'a> {
    pub(crate) vec_table: &'a str,
    pub(crate) score: &'a str,
    pub(crate) predicates: &'a str,
    pub(crate) vector: &'a Vector,
    pub(crate) partition: &'a [u8],
    pub(crate) norm: f64,
    pub(crate) filters: &'a [(String, String)],
}

impl Statement<'_> {
    /// The rows of the partition in the order of the band's lower bound, `$3` of them,
    /// as `(row address, order key, stored norm, whether the norm lies in the range)`.
    /// The rows outside the range come first, and rows with equal keys go by address.
    /// With `after`, only the rows after the one whose `(inside, key, address)` the
    /// three parameters after the others give, so each read takes up where the one
    /// before stopped. The statement orders by the key it selects, so the server
    /// computes pgvector's value once per row and can scan the partition in parallel,
    /// as for one `ORDER BY ... LIMIT`.
    ///
    /// With `rest`, every row after that one, in no order and with its stored item, and
    /// no `LIMIT`: the server then sorts nothing.
    fn band_sql(&self, band: &Band, after: bool, rest: bool) -> String {
        let mut next = 5 + 2 * self.filters.len();
        let key = if band.b2 > 0.0 {
            next += 1;
            format!("({} - ${} * nrm)", self.score, next - 1)
        } else {
            self.score.to_owned()
        };
        let after = if after {
            format!(
                " WHERE (inside, k, rid) > (${}, ${}, ${}::tid)",
                next,
                next + 1,
                next + 2
            )
        } else {
            String::new()
        };
        let (item, order) = if rest {
            (", item_data", "")
        } else {
            ("", " ORDER BY inside, k, rid LIMIT $3")
        };
        format!(
            "SELECT rid::text, k, nrm, inside{item} FROM (SELECT ctid AS rid, {key} AS k, nrm, \
             nrm BETWEEN {NORM_MIN:e} AND {NORM_MAX:e} AS inside{item} FROM {} WHERE part = $2{}) \
             AS rows{after}{order}",
            self.vec_table, self.predicates
        )
    }

    /// Bind the parameters every statement of the search reads: `$1` the vector, `$2`
    /// the partition, `$3` the limit, `$4` the query norm, then two per filter.
    pub(crate) fn bind<'q, O>(
        &self,
        query: sqlx::query::QueryAs<'q, sqlx::Postgres, O, sqlx::postgres::PgArguments>,
        limit: i64,
    ) -> sqlx::query::QueryAs<'q, sqlx::Postgres, O, sqlx::postgres::PgArguments>
    where
        O: for<'r> sqlx::FromRow<'r, sqlx::postgres::PgRow>,
    {
        let mut query = query
            .bind(self.vector.clone())
            .bind(self.partition.to_vec())
            .bind(limit)
            .bind(self.norm);
        for (name, value) in self.filters {
            query = query.bind(name.clone()).bind(value.clone());
        }
        query
    }
}

/// The addresses of the rows the scorer must see for the best `k`: every row before
/// the first whose lower bound passes the `k`-th smallest upper bound of the rows
/// kept, keeping only the rows whose item matches `filter`. Each read takes up after
/// the last row of the one before, with eight times its rows, up to [`MAX_LIMIT`]. When
/// a read of [`MAX_LIMIT`] rows does not reach such a row, one last statement reads the
/// rest of the partition in no order. A row of it is kept unless its lower bound passes
/// the `k`-th smallest upper bound of the rows kept so far. That bound only falls as
/// rows are kept, so a row it rules out scores worse than `k` kept rows in any order.
/// A search takes at most five statements by lower bound, reads each row once, and
/// keeps in memory the addresses of the rows it keeps.
#[allow(clippy::too_many_lines)] // the reads by lower bound and of the rest share `kept` and `upper`
pub(crate) async fn band_rows(
    scan: &mut ScanConnection,
    statement: &Statement<'_>,
    band: &Band,
    k: usize,
    filter: Option<&dyn VectorItemFilter>,
    map_sql: &(dyn Fn(sqlx::Error) -> StorageError + Send + Sync),
) -> Result<Vec<String>, StorageError> {
    if k == 0 {
        return Ok(Vec::new());
    }
    let items_sql = format!(
        "SELECT ctid::text, item_data FROM {} WHERE ctid = ANY($1::text[]::tid[])",
        statement.vec_table
    );
    let mut limit = i64::try_from(k)
        .unwrap_or(i64::MAX)
        .saturating_mul(4)
        .clamp(FIRST_LIMIT_MIN, MAX_LIMIT);
    let mut kept = Vec::new();
    // The k smallest upper bounds of the kept rows, ascending.
    let mut upper: Vec<f64> = Vec::with_capacity(k + 1);
    // The last row read: `(inside, key, address)`.
    let mut after: Option<(bool, f64, String)> = None;
    loop {
        let sql = statement.band_sql(band, after.is_some(), false);
        let mut query = statement.bind(
            sqlx::query_as::<_, (String, f64, f64, bool)>(sqlx::AssertSqlSafe(sql.as_str())),
            limit,
        );
        if band.b2 > 0.0 {
            query = query.bind(band.b2);
        }
        if let Some((inside, key, rid)) = &after {
            query = query.bind(*inside).bind(*key).bind(rid.clone());
        }
        let rows = query.fetch_all(scan.connection()).await.map_err(map_sql)?;
        for batch in rows.chunks(ITEM_BATCH) {
            // Whether each row's item matches.
            let mut matched: HashMap<String, bool> = HashMap::new();
            if let Some(filter) = filter {
                let rids: Vec<&str> = batch.iter().map(|(rid, _, _, _)| rid.as_str()).collect();
                let found: Vec<(String, serde_json::Value)> =
                    sqlx::query_as(sqlx::AssertSqlSafe(items_sql.as_str()))
                        .bind(rids)
                        .fetch_all(scan.connection())
                        .await
                        .map_err(map_sql)?;
                for (rid, stored) in found {
                    let item = crate::data::json_to_item(stored)?;
                    matched.insert(rid, filter.matches(&item)?);
                }
            }
            for (rid, key, nrm, inside) in batch {
                let (lower, upper_bound) = if *inside {
                    band.bounds(*key, *nrm)
                } else {
                    (f64::NEG_INFINITY, f64::INFINITY)
                };
                if upper.len() == k && lower > upper[k - 1] {
                    return Ok(kept);
                }
                if filter.is_some() {
                    let passes = matched.get(rid).copied().ok_or_else(|| {
                        StorageError::Internal(format!(
                            "vector row {rid} vanished inside one snapshot"
                        ))
                    })?;
                    if !passes {
                        continue;
                    }
                }
                kept.push(rid.clone());
                let at = upper.partition_point(|u| *u <= upper_bound);
                upper.insert(at, upper_bound);
                upper.truncate(k);
            }
        }
        // A read shorter than its limit reached the end of the partition.
        if i64::try_from(rows.len()).unwrap_or(i64::MAX) < limit {
            return Ok(kept);
        }
        after = rows
            .last()
            .map(|(rid, key, _, inside)| (*inside, *key, rid.clone()));
        if limit == MAX_LIMIT {
            break;
        }
        limit = limit.saturating_mul(8).min(MAX_LIMIT);
    }
    let sql = statement.band_sql(band, true, true);
    let mut query = statement.bind(
        sqlx::query_as::<_, (String, f64, f64, bool, serde_json::Value)>(sqlx::AssertSqlSafe(
            sql.as_str(),
        )),
        limit,
    );
    if band.b2 > 0.0 {
        query = query.bind(band.b2);
    }
    if let Some((inside, key, rid)) = &after {
        query = query.bind(*inside).bind(*key).bind(rid.clone());
    }
    let mut rows = query.fetch(scan.connection());
    while let Some((rid, key, nrm, inside, stored)) = rows.try_next().await.map_err(map_sql)? {
        let (lower, upper_bound) = if inside {
            band.bounds(key, nrm)
        } else {
            (f64::NEG_INFINITY, f64::INFINITY)
        };
        if upper.len() == k && lower > upper[k - 1] {
            continue;
        }
        if let Some(filter) = filter
            && !filter.matches(&crate::data::json_to_item(stored)?)?
        {
            continue;
        }
        kept.push(rid);
        let at = upper.partition_point(|u| *u <= upper_bound);
        upper.insert(at, upper_bound);
        upper.truncate(k);
    }
    Ok(kept)
}
