// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The bound read of `SearchVectors` on `PostgreSQL`: the rows of a partition that a
//! [`Band`] around pgvector's value cannot rule out, read by the band's lower bound
//! with a `LIMIT`.

use std::collections::HashMap;

use extenddb_core::types::DistanceFunction;
use extenddb_storage::VectorItemFilter;
use extenddb_storage::error::StorageError;
use extenddb_storage::vector_score;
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
/// The stored norms of at most which a [`Band`] holds, and of at least which it holds
/// for cosine.
const NORM_MIN: f64 = 8.881_784_197_001_252e-16; // 2^-50
const NORM_MAX: f64 = 1_125_899_906_842_624.0; // 2^50
/// The query norms inside which a cosine [`Band`] holds as computed, and of at most
/// which a Euclidean one holds.
const QUERY_NORM_MIN: f64 = 8.673_617_379_884_035e-19; // 2^-60
const QUERY_NORM_MAX: f64 = 4_611_686_018_427_387_904.0; // 2^62
/// The query norms of at most which a dot product [`Band`] holds.
const DOT_QUERY_NORM_MAX: f64 = 75_557_863_725_914_323_419_136.0; // 2^76

/// One row of a read by lower bound: `(row address, order key, stored norm, whether
/// the band holds for the row, the stored item when the read selects it)`.
type BandRow = (String, f64, f64, bool, Option<crate::data::ItemJson>);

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
/// roundings of the roots and the double-precision steps with room to spare, and the
/// absolute underflow terms need no lower bound on either norm. The band needs every
/// product and partial sum inside the `f32` range: with a stored norm of at most
/// `2^50`, a query norm of at most `2^62` for Euclidean (`(|q| + |c|)^2` is then below
/// `2^125`) and `2^76` for dot product (`|q| * |c|` at most `2^126`). A cosine also
/// needs both squared norms normal: a stored norm of at least `2^-50`, or a stored
/// vector of zeros, which scores 1 and has the SQL value 1; and a query norm in
/// `[2^-60, 2^62]`. A cosine does not change when the query is scaled by a power of
/// two, and outside that range the scorer computes the cosine from sums that are
/// within the same bounds, or in double precision, unless the query's `f32` squared
/// norm is zero or, below 4 dimensions, overflows: it then answers 1, 0 or 2 by rule.
/// So outside the range the reads bind the query scaled to a norm in `[1, 2)`, and the
/// scorer keeps the original. A row outside the stored range gets an infinite band and
/// always reaches the scorer. A query without a band scores every candidate. The
/// absolute terms are about `2^-69` at 128 dimensions, so the band of a dot product
/// query whose scores differ by less than that rules out no row.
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
    /// Whether the band holds for a row, in SQL.
    inside: String,
    /// The query and query norm the reads bind, when they are not the search's own.
    scaled: Option<(Vector, f64)>,
}

impl Band {
    /// The band for a query, or `None` when no band holds for it.
    #[allow(clippy::cast_precision_loss)] // a dimension count, far below 2^52
    #[allow(clippy::cast_possible_truncation)] // a power of two inside the `f64` range
    pub(crate) fn new(function: DistanceFunction, query: &[f32], query_norm: f64) -> Option<Self> {
        let dimensions = query.len();
        let mut scaled = None;
        let inside = match function {
            DistanceFunction::Cosine => {
                let qq = vector_score::cosine_squared_norm(query);
                if qq == 0.0 || (dimensions < 4 && qq.is_infinite()) {
                    return None;
                }
                if !(QUERY_NORM_MIN..=QUERY_NORM_MAX).contains(&query_norm) {
                    let scale = 2f64.powi(-(query_norm.log2().floor() as i32));
                    let v: Vec<f32> = query
                        .iter()
                        .map(|x| (f64::from(*x) * scale) as f32)
                        .collect();
                    let norm = vector_score::norm(&v);
                    scaled = Some((Vector::from(v), norm));
                }
                format!(
                    "(nrm BETWEEN {NORM_MIN:e} AND {NORM_MAX:e} \
                     OR embedding = array_fill(0::real, ARRAY[{dimensions}])::vector)"
                )
            }
            DistanceFunction::Euclidean if query_norm > QUERY_NORM_MAX => return None,
            DistanceFunction::DotProduct if query_norm > DOT_QUERY_NORM_MAX => return None,
            DistanceFunction::Euclidean | DistanceFunction::DotProduct => {
                format!("nrm <= {NORM_MAX:e}")
            }
        };
        let e = 8.0 * (dimensions as f64 + 2.0) * f64::from(f32::EPSILON) / 2.0;
        // The underflow terms: 4 * sqrt(n * 2^-149).
        let tiny = 4.0 * (dimensions as f64 * 2f64.powi(-149)).sqrt();
        let (b0, b1, b2) = match function {
            DistanceFunction::Cosine => (2.0 * e + 2f64.powi(-22), 0.0, 0.0),
            DistanceFunction::Euclidean => (tiny, e, 0.0),
            DistanceFunction::DotProduct => (e * query_norm * tiny + tiny, 0.0, e * query_norm),
        };
        Some(Self {
            b0,
            b1,
            b2,
            inside,
            scaled,
        })
    }

    /// The lower and upper bound of a row whose order key is `key` and stored norm
    /// `nrm`, infinite where the band does not hold for the row. The statement orders
    /// the rows by `key`: pgvector's value `v`, less `b2 * nrm` for dot product. The
    /// lower bound `v - (b0 + b1 * v + b2 * nrm)` is then `key - b0 - b1 * v`, which
    /// rises with `key` because `b1` is zero where `b2` is not, and below 1.
    fn bounds(&self, key: f64, nrm: f64, inside: bool) -> (f64, f64) {
        if !inside {
            return (f64::NEG_INFINITY, f64::INFINITY);
        }
        let v = key + self.b2 * nrm;
        let slack = self.b0 + self.b1 * v + self.b2 * nrm;
        (v - slack, v + slack)
    }
}

/// The search statement's parts that both reads share.
#[derive(Clone, Copy)]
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
    /// as [`BandRow`]s. The rows the band does not hold for come first, and rows with
    /// equal keys go by address. With `after`, only the rows after the one whose
    /// `(inside, key, address)` the three parameters after the others give, so each
    /// read takes up where the one before stopped. The statement orders by the key it
    /// selects, so the server computes pgvector's value once per row and can scan the
    /// partition in parallel, as for one `ORDER BY ... LIMIT`.
    ///
    /// With `rest`, every row after that one, in no order and with no `LIMIT`, so the
    /// server sorts nothing; with `item` as well, with its stored item.
    fn band_sql(&self, band: &Band, after: bool, rest: bool, item: bool) -> String {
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
        // `rows.rid` is the address; a bare `rid` would name the text column.
        let order = if rest {
            ""
        } else {
            " ORDER BY inside, k, rows.rid LIMIT $3"
        };
        format!(
            "SELECT rid::text, k, nrm, inside, item FROM (SELECT ctid AS rid, {key} AS k, nrm, \
             {} AS inside, {} AS item FROM {} WHERE part = $2{}) AS rows{after}{order}",
            band.inside,
            item_column(item),
            self.vec_table,
            self.predicates
        )
    }

    /// One read by lower bound of [`Statement::band_sql`], with its binds.
    fn band_read<'q>(
        &self,
        band: &Band,
        sql: &'q str,
        limit: i64,
        after: Option<&(bool, f64, String)>,
    ) -> sqlx::query::QueryAs<'q, sqlx::Postgres, BandRow, sqlx::postgres::PgArguments> {
        let mut query = self.bind(sqlx::query_as(sqlx::AssertSqlSafe(sql)), limit);
        if band.b2 > 0.0 {
            query = query.bind(band.b2);
        }
        if let Some((inside, key, rid)) = after {
            query = query.bind(*inside).bind(*key).bind(rid.clone());
        }
        query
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

/// The rows kept so far and the `k` smallest upper bounds among them, ascending.
struct Kept {
    k: usize,
    rows: Vec<String>,
    upper: Vec<f64>,
}

impl Kept {
    /// Whether a row whose lower bound is `lower` scores worse than `k` kept rows.
    fn rules_out(&self, lower: f64) -> bool {
        self.upper.len() == self.k && lower > self.upper[self.k - 1]
    }

    fn keep(&mut self, rid: String, upper_bound: f64) {
        self.rows.push(rid);
        let at = self.upper.partition_point(|u| *u <= upper_bound);
        self.upper.insert(at, upper_bound);
        self.upper.truncate(self.k);
    }
}

/// The rows that rank among the best `k` by score, every row tied with the `k`-th
/// included, as `(score, address)` in no order.
struct Best {
    k: usize,
    function: DistanceFunction,
    rows: Vec<(f64, String)>,
    /// The `k`-th best score at the last prune.
    cut: Option<f64>,
    prune_at: usize,
}

impl Best {
    fn offer(&mut self, score: f64, rid: String) {
        if self
            .cut
            .is_some_and(|cut| self.function.ranks_before(cut, score))
        {
            return;
        }
        self.rows.push((score, rid));
        if self.rows.len() >= self.prune_at {
            self.prune();
            self.prune_at = (2 * self.rows.len()).max(2 * self.k + 64);
        }
    }

    /// Drop the rows that score worse than the `k`-th best.
    fn prune(&mut self) {
        if self.rows.len() <= self.k {
            return;
        }
        let function = self.function;
        self.rows.sort_by(|a, b| {
            if function.ranks_before(a.0, b.0) {
                std::cmp::Ordering::Less
            } else if function.ranks_before(b.0, a.0) {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Equal
            }
        });
        let cut = self.rows[self.k - 1].0;
        self.rows
            .retain(|(score, _)| !function.ranks_before(cut, *score));
        self.cut = Some(cut);
    }
}

/// The rows a search returns, at most `k`, as `(vector, stored item)` in the order in
/// which the scorer's `TopK` takes them: `tie_order`, pgvector's value and then the
/// base key, which decides between equal scores.
///
/// The candidates are the rows of `kept`, which hold only rows whose item matches, or
/// every row of the partition whose item matches `filter`. A first statement reads
/// each candidate's vector in no order, and each is scored. A row that scores better
/// than the `k`-th best score is a hit; of the rows that score the same as the `k`-th,
/// the hits are the first in `tie_order`. A second statement, [`hit_sql`], reads the
/// hits in `tie_order`: the server reads the tied rows again by address and sorts
/// them to a `LIMIT`, so it writes no temporary files. The client keeps the score and
/// address of the rows tied with the `k`-th best score. Where every candidate ties, as
/// when the scorer answers by rule, the second statement reads every candidate again.
#[allow(clippy::too_many_arguments)] // the parts of one search
pub(crate) async fn hit_rows(
    scan: &mut ScanConnection,
    statement: &Statement<'_>,
    tie_order: &str,
    function: DistanceFunction,
    query: &[f32],
    k: usize,
    kept: Option<Vec<String>>,
    filter: Option<&dyn VectorItemFilter>,
    map_sql: &(dyn Fn(sqlx::Error) -> StorageError + Send + Sync),
) -> Result<Vec<(Vector, crate::data::ItemJson)>, StorageError> {
    if k == 0 {
        return Ok(Vec::new());
    }
    // `$3`, the limit, is bound and not read, so the parameters keep the numbering.
    let rids_param = 5 + 2 * statement.filters.len();
    let restrict = if kept.is_some() {
        format!(" AND ctid = ANY(${rids_param}::text[]::tid[])")
    } else {
        String::new()
    };
    let filter = if kept.is_some() { None } else { filter };
    let sql = format!(
        "SELECT ctid::text, embedding, {} FROM {} WHERE part = $2{}{restrict}",
        item_column(filter.is_some()),
        statement.vec_table,
        statement.predicates
    );
    let mut best = Best {
        k,
        function,
        rows: Vec::new(),
        cut: None,
        prune_at: 2 * k + 64,
    };
    {
        let mut read = statement.bind(
            sqlx::query_as::<_, (String, Vector, Option<crate::data::ItemJson>)>(
                sqlx::AssertSqlSafe(sql.as_str()),
            ),
            0,
        );
        if let Some(rids) = kept {
            read = read.bind(rids);
        }
        let mut rows = read.fetch(scan.connection());
        while let Some((rid, embedding, stored)) = rows.try_next().await.map_err(map_sql)? {
            if let Some(filter) = filter
                && !item_matches(filter, &rid, stored)?
            {
                continue;
            }
            best.offer(
                vector_score::score(function, query, embedding.as_slice()),
                rid,
            );
        }
    }
    best.prune();
    let mut hits: Vec<String> = Vec::with_capacity(k);
    let mut tied: Vec<String> = Vec::new();
    for (score, rid) in best.rows {
        if best
            .cut
            .is_some_and(|cut| !function.ranks_before(score, cut))
        {
            tied.push(rid);
        } else {
            hits.push(rid);
        }
    }
    let rest = k - hits.len().min(k);
    let sql = hit_sql(statement.vec_table, rids_param, tie_order, rest);
    statement
        .bind(sqlx::query_as(sqlx::AssertSqlSafe(sql.as_str())), 0)
        .bind(hits)
        .bind(tied)
        .fetch_all(scan.connection())
        .await
        .map_err(map_sql)
}

/// The read of the hits in `tie_order`: the rows whose addresses `$p` gives, and the
/// first `rest` in `tie_order` of the rows whose addresses `$p + 1` gives.
fn hit_sql(vec_table: &str, p: usize, tie_order: &str, rest: usize) -> String {
    format!(
        "SELECT embedding, item_data FROM {vec_table} WHERE ctid = ANY(${p}::text[]::tid[] || \
         ARRAY(SELECT ctid FROM {vec_table} WHERE ctid = ANY(${}::text[]::tid[]) \
         ORDER BY {tie_order} LIMIT {rest})) ORDER BY {tie_order}",
        p + 1
    )
}

/// The column a read selects for the stored item: the item, or a null in its place.
fn item_column(item: bool) -> &'static str {
    if item { "item_data" } else { "NULL::jsonb" }
}

/// Whether the stored item that a read selected for the row `rid` matches `filter`.
fn item_matches(
    filter: &dyn VectorItemFilter,
    rid: &str,
    stored: Option<crate::data::ItemJson>,
) -> Result<bool, StorageError> {
    let stored = stored.ok_or_else(|| {
        StorageError::Internal(format!("vector row {rid} was read without its item"))
    })?;
    filter.matches(&crate::data::json_to_item(stored)?)
}

/// The addresses of the rows the scorer must see for the best `k`: every row before
/// the first whose lower bound passes the `k`-th smallest upper bound of the rows
/// kept, keeping only the rows whose item matches `filter`. Each read takes up after
/// the last row of the one before, with eight times its rows, up to [`MAX_LIMIT`]:
/// at most four reads, of 64, 512, 4,096 and 16,384 rows for `k` up to 16. When the
/// read of [`MAX_LIMIT`] rows does not reach such a row, one last statement reads the
/// rest of the partition in no order. A row of it is kept unless its lower bound passes
/// the `k`-th smallest upper bound of the rows kept so far. That bound only falls as
/// rows are kept, so a row it rules out scores worse than `k` kept rows in any order.
/// Each statement computes pgvector's value for every row of the partition in the
/// server; the client receives each row once and keeps the addresses of the rows it
/// keeps.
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
    let statement = match &band.scaled {
        Some((vector, norm)) => Statement {
            vector,
            norm: *norm,
            ..*statement
        },
        None => *statement,
    };
    let items_sql = format!(
        "SELECT ctid::text, item_data FROM {} WHERE ctid = ANY($1::text[]::tid[])",
        statement.vec_table
    );
    let mut limit = i64::try_from(k)
        .unwrap_or(i64::MAX)
        .saturating_mul(4)
        .clamp(FIRST_LIMIT_MIN, MAX_LIMIT);
    let mut kept = Kept {
        k,
        rows: Vec::new(),
        upper: Vec::with_capacity(k + 1),
    };
    // The last row read: `(inside, key, address)`.
    let mut after: Option<(bool, f64, String)> = None;
    loop {
        let sql = statement.band_sql(band, after.is_some(), false, false);
        let rows = statement
            .band_read(band, &sql, limit, after.as_ref())
            .fetch_all(scan.connection())
            .await
            .map_err(map_sql)?;
        for batch in rows.chunks(ITEM_BATCH) {
            // Whether each row's item matches.
            let mut matched: HashMap<String, bool> = HashMap::new();
            if let Some(filter) = filter {
                let rids: Vec<&str> = batch.iter().map(|row| row.0.as_str()).collect();
                let found: Vec<(String, crate::data::ItemJson)> =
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
            for (rid, key, nrm, inside, _) in batch {
                let (lower, upper_bound) = band.bounds(*key, *nrm, *inside);
                if kept.rules_out(lower) {
                    return Ok(kept.rows);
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
                kept.keep(rid.clone(), upper_bound);
            }
        }
        // A read shorter than its limit reached the end of the partition.
        if i64::try_from(rows.len()).unwrap_or(i64::MAX) < limit {
            return Ok(kept.rows);
        }
        after = rows
            .last()
            .map(|(rid, key, _, inside, _)| (*inside, *key, rid.clone()));
        if limit == MAX_LIMIT {
            break;
        }
        limit = limit.saturating_mul(8).min(MAX_LIMIT);
    }
    let sql = statement.band_sql(band, true, true, filter.is_some());
    let mut rows = statement
        .band_read(band, &sql, limit, after.as_ref())
        .fetch(scan.connection());
    while let Some((rid, key, nrm, inside, stored)) = rows.try_next().await.map_err(map_sql)? {
        let (lower, upper_bound) = band.bounds(key, nrm, inside);
        if kept.rules_out(lower) {
            continue;
        }
        if let Some(filter) = filter
            && !item_matches(filter, &rid, stored)?
        {
            continue;
        }
        kept.keep(rid, upper_bound);
    }
    Ok(kept.rows)
}

#[cfg(test)]
mod tests {
    use extenddb_core::types::DistanceFunction;
    use extenddb_storage::vector_score;

    use super::{Band, hit_sql};

    fn band(function: DistanceFunction, query: &[f32]) -> Option<Band> {
        Band::new(function, query, vector_score::norm(query))
    }

    /// A cosine query outside `[2^-60, 2^62]` is read scaled to a norm in `[1, 2)`.
    /// pgvector's value of `[1e19, 0, 0]` as it is would be NaN for every row, and its
    /// band would rule out none.
    #[test]
    fn a_cosine_query_outside_the_range_is_read_scaled() {
        for query in [[1e19, 0.0, -1.0], [1e-20, -1e-20, 1e-20]] {
            let band = band(DistanceFunction::Cosine, &query).expect("a band");
            let (vector, norm) = band.scaled.expect("a scaled query");
            assert!((1.0..2.0).contains(&norm), "{query:?}: {norm}");
            assert!(
                vector.as_slice()[0] > 0.0,
                "{query:?}: {:?}",
                vector.as_slice()
            );
        }
        let inside = band(DistanceFunction::Cosine, &[1.0, 2.0, 3.0]).expect("a band");
        assert!(inside.scaled.is_none());
    }

    /// A dot product has a band up to a query norm of `2^76`, a Euclidean distance up to
    /// `2^62`.
    #[test]
    fn each_function_has_a_band_up_to_its_query_norm() {
        let at = |function, exponent| band(function, &[2f32.powi(exponent), 0.0, 0.0]).is_some();
        assert!(at(DistanceFunction::DotProduct, 70));
        assert!(at(DistanceFunction::DotProduct, 76));
        assert!(!at(DistanceFunction::DotProduct, 77));
        assert!(at(DistanceFunction::Euclidean, 62));
        assert!(!at(DistanceFunction::Euclidean, 63));
    }

    /// A band holds the scorer's score where pgvector's sum loses the small terms:
    /// `[16777216, 1, 1]` under `[1, 1, 1]` scores `16777218` (issue #2366), and
    /// pgvector's value, the negated inner product of its `f32` sum, is `-16777216`.
    #[test]
    fn a_band_holds_a_score_that_pgvector_rounds_away() {
        let query = [1.0, 1.0, 1.0];
        let item = [16_777_216.0, 1.0, 1.0];
        let band = band(DistanceFunction::DotProduct, &query).expect("a band");
        let score = vector_score::score(DistanceFunction::DotProduct, &query, &item);
        assert!((score - 16_777_218.0).abs() < f64::EPSILON, "{score}");
        let nrm = vector_score::norm(&item);
        let (lower, upper) = band.bounds(-16_777_216.0 - band.b2 * nrm, nrm, true);
        assert!((lower..=upper).contains(&-score), "[{lower}, {upper}]");
    }

    /// A cosine query below 4 dimensions has no band where the scorer answers it by
    /// rule, because the squared norm of its lanes overflows `f32`. Both queries lie
    /// within one unit in the last place of `f32::MAX`. The lanes give `inf` for the
    /// first and `f32::MAX` for the second. The `f32` squares added in double precision
    /// give the other value for each.
    #[test]
    fn a_cosine_band_reads_the_squared_norm_of_the_scorer() {
        let over = [1.402_323_2e19, 1.164_530_7e19, 2.831_634_4e18];
        let under = [8.488_597_6e18, 6.577_469e17, 1.636_439_5e19];
        assert!(vector_score::cosine_squared_norm(&over).is_infinite());
        assert!(band(DistanceFunction::Cosine, &over).is_none());
        assert!(vector_score::cosine_squared_norm(&under).is_finite());
        assert!(band(DistanceFunction::Cosine, &under).is_some());
    }

    /// `Band::bounds` gives an infinite band to a row that the read marks outside the
    /// stored-norm range, so the row always reaches the scorer. This test passes
    /// `inside = false` itself. The `t3c-top2` row of `tests/test_search_vectors_scores.py`
    /// holds the SQL predicate that sets `inside`.
    #[test]
    fn a_row_outside_the_stored_range_always_reaches_the_scorer() {
        let band = band(DistanceFunction::Cosine, &[1.0, 0.0, 0.0]).expect("a band");
        let (lower, upper) = band.bounds(1.0, 1e-23, false);
        assert!(
            lower.is_infinite() && upper.is_infinite() && lower < upper,
            "[{lower}, {upper}]"
        );
    }

    /// The server sorts the tied rows to a `LIMIT`, so the hit read returns at most `k`
    /// rows however many tie.
    #[test]
    fn the_hit_read_takes_the_first_tied_rows_to_a_limit() {
        let sql = hit_sql("v", 5, "s ASC, pk ASC", 3);
        assert!(
            sql.contains("ANY($6::text[]::tid[]) ORDER BY s ASC, pk ASC LIMIT 3)"),
            "{sql}"
        );
    }
}
