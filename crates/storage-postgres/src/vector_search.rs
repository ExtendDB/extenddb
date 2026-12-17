// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `SearchVectors` for the PostgreSQL backend: exact nearest-neighbour scan.
//!
//! The partition scope and the inline equality filters are evaluated in the server.
//! pgvector's operators do not give the service's single-precision scores, and a cut
//! by pgvector's value can leave out a row that scores better than one it keeps
//! (issue #2366), so this process scores the rows with the shared scorer, evaluates
//! a condition on the decoded item, and keeps the best `top_k`, as the `SQLite`
//! backend does. The rows it scores are the ones a [`Band`] around pgvector's value
//! cannot rule out: statements with a `LIMIT` read rows by the band's lower bound,
//! each after the last row of the one before, until a row closes the band, and a
//! last statement reads only the rows they kept, ordered by pgvector's value and then
//! the base key. A query the band does not cover scores every candidate of the
//! partition.
//!
//! Exact scan only, per ADR-0004 and the port plan. An approximate index is a
//! later `CREATE INDEX ... USING hnsw` against this same column, with no table
//! rewrite, which is what the column type buys.

use std::collections::HashMap;

use extenddb_core::types::{AttributeValue, DistanceFunction};
use extenddb_storage::VectorItemFilter;
use extenddb_storage::error::StorageError;
use extenddb_storage::vector_lifecycle::partition_value;
use extenddb_storage::vector_score::{self, TopK};
use extenddb_storage::{
    BoxedFuture, VectorHit, VectorSearch, VectorSearchEngine, VectorSearchOutput,
    VectorSearchResult,
};
use futures::TryStreamExt;
use pgvector::Vector;

use crate::PostgresEngine;
use crate::catalog_json::from_catalog_json;
use crate::data::vector_table_name;
use crate::vector_search_scan::ScanConnection;

/// The SQL scoring expression for one distance function.
///
/// Every metric is ordered **ascending**, which is what lets one `ORDER BY` serve
/// all three: pgvector's `<#>` returns the negated inner product, so the most
/// similar row has the smallest value under each operator. The value only orders
/// the rows, which fixes the order of equal scores: each row is scored again in this
/// process.
///
/// `$1` is the query vector and `${norm_param}` the caller's precomputed norm, bound
/// rather than interpolated: a norm formatted into the statement can render as `inf`
/// for a large query vector, which PostgreSQL then reads as a column name and the
/// search fails with a 500 for input the service answers. The norm is bound for every
/// metric so one statement layout serves all three, and only the cosine expression
/// reads it; an unused trailing bind is accepted by the protocol, as is the resulting
/// gap in the numbering when filters follow.
///
/// # Every metric is kept finite here, in SQL, for the order
///
/// pgvector accumulates in single precision, so all three operators return a value
/// that cannot be serialised for magnitudes well below `f32::MAX`, measured on 0.8.0:
/// Euclidean overflows to `Infinity` above about 9.2e18 (its difference is doubled
/// before squaring, so it goes first), dot product returns `-Infinity` above about
/// 1.8e19, and cosine fails at both ends, above about 1.8e19 and below about
/// 3.7e-23. The two ends fail differently. Above, both the norms and the inner
/// product overflow and the quotient is `NaN`. Below, 3.7e-23 is where a component's
/// `f32` square rounds to zero, so it is the query norm that underflows while the
/// inner product usually does not: the quotient is then an infinity that pgvector
/// clamps, and only an exactly zero inner product gives the 0/0 that is `NaN`. The
/// measurement below spells out what that produces.
/// A NaN orders unpredictably, so the cosine expression filters it. `1e308` bounds an
/// overflowed distance at the end it overflows towards, so the farthest row stays
/// farthest and the most similar stays most similar. Neither value reaches a client:
/// each row is scored again and the best `top_k` are kept by that score. The SQL value
/// decides only the order of equal scores, which `docs/differences-from-dynamodb.md`
/// records.
fn score_expression(function: DistanceFunction, norm_param: usize) -> String {
    match function {
        // The CASE is a conformance requirement, not a nicety. pgvector's cosine
        // operator yields NaN when either side has zero norm, while the service
        // answers exactly 1.0 with a zero vector on either side (measured
        // 2026-08-19), which is also what the SQLite backend produces. Removing
        // the CASE would make a zero vector sort unpredictably and report NaN.
        //
        // The wrapper is the same rule applied to the cases the guard cannot see: a
        // query vector whose f32 squares underflow (components around 1e-30, which
        // validation accepts) or magnitudes above about 1.8e19, where pgvector's own
        // norms underflow or overflow even though ours is correct. Both give NaN, and
        // no probed magnitude gave an infinity, so the NaN filter is the whole fix for
        // this metric: cosine distance has domain [0, 2] and the operator clamps.
        // NULLIF works as a NaN filter only because `NaN = NaN` is TRUE in PostgreSQL.
        // 1.0 is right under every reading: the true distance for orthogonal vectors,
        // the measured answer for a zero vector on either side, and what SQLite
        // returns for the same input.
        //
        // Worth knowing what the underflow end actually degrades to, because it is
        // narrower than "returns 1.0". Measured through this expression with a 1e-30
        // query vector at five angles: parallel 0, 45 degrees 0, orthogonal 1,
        // 135 degrees 2, antiparallel 2. Only the exactly-orthogonal case reaches the
        // substitute, because only there is the inner product also zero and the
        // quotient 0/0; the other four give pgvector an infinity that it clamps to
        // plus or minus 1 before we see it. So the distance collapses into three
        // values by the SIGN of the inner product: ranking still separates
        // nearer-than-orthogonal from farther, and loses all resolution inside each
        // half.
        //
        // The wrapper also makes the two sides safe independently. The stored side is
        // masked today only because `nrm` comes from the shared `vector_norm`, which
        // accumulates in f32, so a tiny stored vector reads as zero and takes the
        // guard. Widening that function, the obvious later tidy-up, would open the
        // identical hole on the stored side; with this wrapper it cannot.
        DistanceFunction::Cosine => format!(
            "CASE WHEN nrm = 0 OR ${norm_param} = 0 THEN 1.0 \
             ELSE COALESCE(NULLIF((embedding <=> $1)::float8, 'NaN'::float8), 1.0) END"
        ),
        // A distance, so the overflow is at the top: cap it and the farthest row stays
        // farthest.
        DistanceFunction::Euclidean => "LEAST((embedding <-> $1)::float8, 1e308)".to_owned(),
        // The operator returns the NEGATED inner product, so its overflow is at the
        // bottom: floor it and the most similar row stays most similar.
        DistanceFunction::DotProduct => "GREATEST((embedding <#> $1)::float8, -1e308)".to_owned(),
    }
}

/// Rows of the first read by lower bound, at least.
const FIRST_LIMIT_MIN: i64 = 64;
/// Rows of a read by lower bound, at most. Each read after the first takes eight
/// times the rows of the one before, up to this.
const MAX_LIMIT: i64 = 65_536;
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
struct Band {
    b0: f64,
    b1: f64,
    b2: f64,
}

impl Band {
    /// The band for a query, or `None` when the query's norm is outside the range the
    /// bound covers.
    #[allow(clippy::cast_precision_loss)] // a dimension count, far below 2^52
    fn new(function: DistanceFunction, dimensions: usize, query_norm: f64) -> Option<Self> {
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
struct Statement<'a> {
    vec_table: &'a str,
    score: &'a str,
    predicates: &'a str,
    vector: &'a Vector,
    partition: &'a [u8],
    norm: f64,
    filters: &'a [(String, String)],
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
    fn band_sql(&self, band: &Band, after: bool) -> String {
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
        format!(
            "SELECT rid::text, k, nrm, inside FROM (SELECT ctid AS rid, {key} AS k, nrm, \
             nrm BETWEEN {NORM_MIN:e} AND {NORM_MAX:e} AS inside FROM {} WHERE part = $2{}) \
             AS rows{after} ORDER BY inside, k, rid LIMIT $3",
            self.vec_table, self.predicates
        )
    }

    /// Bind the parameters every statement of the search reads: `$1` the vector, `$2`
    /// the partition, `$3` the limit, `$4` the query norm, then two per filter.
    fn bind<'q, O>(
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
/// kept, keeping only the rows whose item matches `filter`. The reads go on, each
/// after the last row of the one before and at most [`MAX_LIMIT`] rows, until such a
/// row or the end of the partition: a partition of `N` rows takes at most
/// `5 + N / MAX_LIMIT` reads, and each row is read once.
async fn band_rows(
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
        let sql = statement.band_sql(band, after.is_some());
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
        limit = limit.saturating_mul(8).min(MAX_LIMIT);
    }
}

/// Map a search statement's failure to the error the search reports.
fn map_search_error(e: sqlx::Error, index_name: &str) -> StorageError {
    let mapped = crate::vector::map_vector_sql_error(e);
    // The data table is gone, which happens when the index is deleted between
    // the catalog read and the search statement. That is a deleted index, so
    // it answers like one instead of reporting an internal failure the caller
    // can do nothing about.
    if crate::gsi_queue::is_undefined_table(&mapped) {
        StorageError::IndexNotFound(index_name.to_owned())
    } else {
        mapped
    }
}

/// One hit: the stored item with its vector attribute, and its score.
///
/// The score is computed from the stored embedding by the scorer the `SQLite` backend
/// uses, in the single-precision arithmetic of the service, rather than taken from the
/// SQL value. pgvector 0.8.7 returns cosine and Euclidean results that differ from the
/// service's in the last places, and an infinity where the service answers
/// `f32::MAX` (issue #1952).
fn hit(
    mut item: extenddb_core::types::Item,
    vector_attribute_name: &str,
    embedding: &Vector,
    score: f64,
) -> VectorHit {
    // Reinstated from the stored f32s rather than from a second copy in the
    // payload, so what comes back is the narrowed value that was actually
    // indexed. The engine drops it again unless a projection expression names
    // it.
    item.insert(
        vector_attribute_name.to_owned(),
        extenddb_core::validation::vector_item::vector_attribute(embedding.as_slice()),
    );
    VectorHit { item, score }
}

/// A kept row's stored item: decoded when a condition read it, else as stored, so an
/// unfiltered search decodes only the items it returns.
enum Stored {
    Item(extenddb_core::types::Item),
    Json(serde_json::Value),
}

impl VectorSearchEngine for PostgresEngine {
    fn search_vectors(&self, req: VectorSearch<'_>) -> BoxedFuture<'_, VectorSearchResult> {
        // The request borrows from the caller's frame, so own what the future needs.
        let table_id = req.key_info.table_id.clone();
        let index_name = req.index_name.to_owned();
        let query_vector = req.query_vector.to_vec();
        let cached_dimensions = req
            .key_info
            .vector_indexes
            .iter()
            .find(|vi| vi.index_name == index_name)
            .map(|vi| vi.dimensions);
        let top_k = req.top_k;
        let base_key_schema = req.key_info.key_schema.clone();
        let base_attr_defs = req.key_info.attribute_definitions.clone();
        let partition = partition_value(req.hash_key);
        let filters: Vec<(String, AttributeValue)> = req
            .filters
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).clone()))
            .collect();
        let item_filter = req.item_filter.clone();

        Box::pin(async move {
            let partition = partition?;

            // The index definition comes from the catalog, not from the cached key
            // info: the cache carries dimensions and the search schema but neither
            // the index id that names the data table nor the distance function,
            // without which a score cannot be computed or ordered.
            let row: Option<(String, i32, String, serde_json::Value)> = sqlx::query_as(
                "SELECT index_id, dimensions, distance_function, vector_attribute \
                 FROM vector_indexes WHERE table_id = $1 AND index_name = $2",
            )
            .bind(&table_id)
            .bind(&index_name)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| StorageError::Internal(e.to_string()))?;

            let (index_id, dimensions, distance_raw, vector_attribute_json) =
                row.ok_or_else(|| StorageError::IndexNotFound(index_name.clone()))?;
            // Stored as the serialized `VectorAttribute` rather than a bare name, so
            // it is read back the same way the write path wrote it.
            let vector_attribute_name =
                from_catalog_json::<extenddb_core::types::VectorAttribute>(vector_attribute_json)
                    .map_err(|e| StorageError::Internal(format!("vector_attribute: {e}")))?
                    .attribute_name;
            let dimensions = usize::try_from(dimensions).map_err(|_| {
                StorageError::Internal(format!("vector dimensions out of range: {dimensions}"))
            })?;
            let function: DistanceFunction = serde_json::from_value(serde_json::Value::String(
                distance_raw.clone(),
            ))
            .map_err(|e| StorageError::Internal(format!("unknown distance function: {e}")))?;

            if query_vector.len() != dimensions {
                // The engine validates this against the cached key info, so reaching
                // here means the catalog and the cache disagree with each other.
                return Err(StorageError::Validation(format!(
                    "query vector has {} dimensions, index expects {dimensions}",
                    query_vector.len()
                )));
            }
            if let Some(cached) = cached_dimensions
                && usize::try_from(cached).is_ok_and(|cached| cached != dimensions)
            {
                return Err(StorageError::Validation(format!(
                    "index {index_name} reports {cached} dimensions in the cached key info and \
                     {dimensions} in the catalog"
                )));
            }

            let query_norm = vector_score::norm(&query_vector);
            // The bind below takes the vector; each hit is scored against this copy.
            let search_vector = query_vector.clone();
            let vec_table = vector_table_name(&index_id);

            // Filters are equality over the index's inline-filter attributes,
            // evaluated in SQL against the stored payload so that the band read's
            // LIMIT applies after filtering. Filtering after the limit would
            // silently return fewer than top_k matching rows.
            //
            // jsonb equality is well defined for these values because numbers are
            // normalised when an item is deserialised, so two equal numbers have
            // one representation.
            // $1 vector, $2 partition, $3 limit, $4 norm, then two per filter.
            const FIRST_FILTER_PARAM: usize = 5;
            let mut predicates = String::new();
            for i in 0..filters.len() {
                let name_param = FIRST_FILTER_PARAM + i * 2;
                let value_param = name_param + 1;
                predicates.push_str(&format!(
                    " AND item_data -> ${name_param} = ${value_param}::jsonb"
                ));
            }

            // Ties break on the whole base key, not on the partition key alone: on a
            // composite-key table several rows share a `base_pk`, so ordering by it
            // alone leaves their relative order up to the plan, and two identical
            // searches can disagree about which of them the top_k cut keeps.
            let base_sks = crate::data::all_sort_key_info(&base_key_schema, &base_attr_defs);
            let key_columns = crate::data::vector_index::base_key_columns(&base_sks);
            let tie_break = key_columns
                .iter()
                .map(|col| format!("{col} ASC"))
                .collect::<Vec<_>>()
                .join(", ");

            // The stored item carries the same escape as every other item_data
            // column, so the filter's attribute name and value must be compared
            // in stored form.
            let filters = filters
                .iter()
                .map(|(name, value)| {
                    let value_json = crate::catalog_json::to_catalog_json(value)?.to_string();
                    Ok((
                        extenddb_storage::util::escape_control(name).into_owned(),
                        value_json,
                    ))
                })
                .collect::<Result<Vec<_>, StorageError>>()?;

            // The rows the band cannot rule out are scored here and the best `top_k`
            // are kept, so an answer never leaves out a candidate that scores better
            // than a hit it holds. The SQL value orders the scored rows only to fix the
            // order of equal scores: pgvector's value, then the base key. A condition is
            // evaluated here, on the decoded item, with the semantics FilterExpression
            // uses; translating it to SQL would give a second implementation of them.
            // The statements run in one read-only transaction, and dropping the search
            // cancels the one in flight in the server.
            let score = score_expression(function, 4);
            // Bound as a typed vector rather than a text literal, so the value that
            // reaches the server is the same f32 sequence the engine validated.
            let vector = Vector::from(query_vector);
            // Bytes, matching the BYTEA column: the unscoped sentinel contains a NUL,
            // so a text comparison would not even be storable.
            let partition = partition.into_bytes();
            let statement = Statement {
                vec_table: &vec_table,
                score: &score,
                predicates: &predicates,
                vector: &vector,
                partition: &partition,
                norm: query_norm,
                filters: &filters,
            };

            let map_sql = |e: sqlx::Error| map_search_error(e, &index_name);
            let k = usize::try_from(top_k.max(0)).unwrap_or(0);
            let mut scan = ScanConnection::begin(&self.data_pool)
                .await
                .map_err(map_sql)?;
            let kept = match Band::new(function, dimensions, query_norm) {
                Some(band) => Some(
                    band_rows(
                        &mut scan,
                        &statement,
                        &band,
                        k,
                        item_filter.as_deref(),
                        &map_sql,
                    )
                    .await?,
                ),
                None => None,
            };
            // Without kept rows, every candidate of the partition. `$3`, the limit, is
            // bound and not read here, so the parameters keep the numbering above.
            let restrict = if kept.is_some() {
                format!(" AND ctid = ANY(${}::text[]::tid[])", 5 + 2 * filters.len())
            } else {
                String::new()
            };
            let sql = format!(
                "SELECT embedding, item_data FROM {vec_table} WHERE part = $2{predicates}\
                 {restrict} ORDER BY {score} ASC, {tie_break}"
            );
            let mut query = statement.bind(
                sqlx::query_as::<_, (Vector, serde_json::Value)>(sqlx::AssertSqlSafe(sql.as_str())),
                top_k,
            );
            if let Some(rids) = kept {
                query = query.bind(rids);
            }

            let mut top = TopK::new(k, function);
            {
                let mut rows = query.fetch(scan.connection());
                while let Some((embedding, stored)) = rows.try_next().await.map_err(map_sql)? {
                    let stored = match &item_filter {
                        Some(condition) => {
                            // The condition reads the item as the client wrote it, so
                            // the stored strings are decoded first.
                            let item = crate::data::json_to_item(stored)?;
                            if !condition.matches(&item)? {
                                continue;
                            }
                            Stored::Item(item)
                        }
                        None => Stored::Json(stored),
                    };
                    let score = vector_score::score(function, &search_vector, embedding.as_slice());
                    top.offer(score, (embedding, stored));
                }
            }
            scan.commit().await.map_err(map_sql)?;

            let mut hits = Vec::new();
            for (score, (embedding, stored)) in top.into_hits() {
                let item = match stored {
                    Stored::Item(item) => item,
                    Stored::Json(json) => crate::data::json_to_item(json)
                        .map_err(|e| StorageError::Internal(format!("stored item: {e}")))?,
                };
                hits.push(hit(item, &vector_attribute_name, &embedding, score));
            }
            Ok(VectorSearchOutput {
                hits,
                distance_function: function,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cosine_guards_a_zero_norm_on_either_side() {
        // The measured answer for a zero vector under cosine is exactly 1.0, on
        // either side. pgvector's operator returns NaN there, so the guard is what
        // makes the backend conformant rather than merely tidy.
        let sql = score_expression(DistanceFunction::Cosine, 4);
        assert!(sql.contains("nrm = 0"), "{sql}");
        assert!(sql.contains("THEN 1.0"), "{sql}");
        assert!(sql.contains("<=>"), "{sql}");
    }

    /// The guard cannot see pgvector's own single-precision norms, so the NaN it can
    /// return for a small-but-valid query vector is filtered in SQL as well.
    ///
    /// Without this, that NaN reaches a client as `"Score": null` on a 200 response,
    /// because a non-finite double serialises as null rather than failing. The filter
    /// is `NULLIF`, which works on NaN only because `NaN = NaN` is TRUE in PostgreSQL,
    /// so the assertion names it: an equivalent-looking rewrite with a comparison
    /// operator would silently stop filtering.
    #[test]
    fn cosine_substitutes_the_measured_answer_for_a_nan_distance() {
        let sql = score_expression(DistanceFunction::Cosine, 4);
        assert!(
            sql.contains("NULLIF") && sql.contains("'NaN'::float8"),
            "the NaN filter must survive: {sql}"
        );
        assert!(
            sql.contains("COALESCE"),
            "a filtered NaN must fall back to the measured answer: {sql}"
        );
        // Cosine is the only metric that divides, so it is the only one that can
        // produce a NaN; the other two overflow to an infinity and are bounded instead.
        for metric in [DistanceFunction::Euclidean, DistanceFunction::DotProduct] {
            let sql = score_expression(metric, 4);
            assert!(
                !sql.contains("NULLIF"),
                "only cosine divides, so only cosine needs the filter: {sql}"
            );
        }
    }

    /// Every metric's score stays finite, and each is bounded at the end its own
    /// accumulator overflows towards.
    ///
    /// A distance overflows upwards and is capped; the negated inner product overflows
    /// downwards and is floored. Getting the direction wrong would turn the farthest
    /// row into the nearest, which is why the bound is asserted per metric rather than
    /// as "a bound exists somewhere".
    #[test]
    fn each_metric_is_bounded_at_the_end_it_overflows_towards() {
        let euclidean = score_expression(DistanceFunction::Euclidean, 4);
        assert!(
            euclidean.contains("LEAST") && euclidean.contains("1e308"),
            "a distance must be capped above: {euclidean}"
        );
        let dot = score_expression(DistanceFunction::DotProduct, 4);
        assert!(
            dot.contains("GREATEST") && dot.contains("-1e308"),
            "the negated inner product must be floored below: {dot}"
        );
        // Cosine has domain [0, 2] and the operator clamps, so no probed magnitude
        // produced an infinity there: a bound would be dead code.
        let cosine = score_expression(DistanceFunction::Cosine, 4);
        assert!(
            !cosine.contains("LEAST") && !cosine.contains("GREATEST"),
            "cosine needs no magnitude bound: {cosine}"
        );
    }

    #[test]
    fn each_metric_uses_its_own_operator() {
        assert!(score_expression(DistanceFunction::Euclidean, 4).contains("<->"));
        assert!(score_expression(DistanceFunction::DotProduct, 4).contains("<#>"));
    }

    #[test]
    fn the_query_norm_is_a_bind_parameter_and_never_formatted_in() {
        // A formatted norm renders as `inf` for a large query vector, and PostgreSQL
        // reads that as a column name: `ERROR: column "inf" does not exist`, a 500
        // for a search the service answers. Binding it also keeps the statement text
        // identical across queries, so the plan cache is not defeated per request.
        let sql = score_expression(DistanceFunction::Cosine, 4);
        assert!(
            sql.contains("$4 = 0"),
            "the norm must be a parameter: {sql}"
        );
        // `1.0` is the measured cosine answer for a zero-norm vector and belongs in
        // the statement. What must never appear is a rendered norm, whose failure mode
        // is the token `inf`. The signature is the real guarantee, since it takes a
        // parameter index and has no value to render; this catches a regression that
        // reintroduced one.
        assert!(
            !sql.contains("inf"),
            "a rendered norm reached the statement: {sql}"
        );
        // Both literals are named rather than counted, because both are deliberate and
        // a global count cannot say which one went missing.
        assert!(
            sql.contains("THEN 1.0"),
            "the zero-norm guard's measured answer is missing: {sql}"
        );
        assert!(
            sql.contains("), 1.0)"),
            "the NaN substitute is missing: {sql}"
        );
        assert_eq!(
            sql.matches("1.0").count(),
            2,
            "those two are the only literals the expression may carry: {sql}"
        );
    }
}
