// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `SearchVectors` for the PostgreSQL backend: exact nearest-neighbour scan.
//!
//! The whole search is one query. Distance, partition scoping, inline filters,
//! ordering and the row limit all evaluate in the server, so the wire carries the
//! `top_k` hits rather than every candidate row. A search with a condition that
//! this process evaluates reads the ordering in bounded pages instead, as
//! `vector_search_filtered` describes. Scoring in the server is the reason the embedding
//! is stored in pgvector's own column type: the SQLite backend has to stream every
//! row of a partition and compute distances in process, which is the cost
//! ADR-0004 accepted for a backend that cannot load an extension.
//!
//! Exact scan only, per ADR-0004 and the port plan. An approximate index is a
//! later `CREATE INDEX ... USING hnsw` against this same column, with no table
//! rewrite, which is what the column type buys.

use extenddb_core::types::{AttributeValue, DistanceFunction};
use extenddb_storage::error::StorageError;
use extenddb_storage::vector_lifecycle::partition_value;
use extenddb_storage::vector_score;
use extenddb_storage::{
    BoxedFuture, VectorHit, VectorSearch, VectorSearchEngine, VectorSearchOutput,
    VectorSearchResult,
};
use pgvector::Vector;

use crate::PostgresEngine;
use crate::catalog_json::from_catalog_json;
use crate::data::vector_table_name;

/// The SQL scoring expression for one distance function.
///
/// Every metric is ordered **ascending**, which is what lets one `ORDER BY` serve
/// all three: pgvector's `<#>` returns the negated inner product, so the most
/// similar row has the smallest value under each operator. The value only orders
/// the rows: the score a hit reports is computed by [`hit`].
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
/// [`hit`] scores each returned row again, and [`output`] orders the hits by that
/// score. The order of the rows that make the `top_k` cut is recorded in
/// `docs/differences-from-dynamodb.md`.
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
/// The score is computed from the returned embedding by the scorer the SQLite
/// backend uses, in the single-precision arithmetic of the service, rather than
/// taken from the SQL value. pgvector 0.8.7 returns cosine and Euclidean results that
/// differ from the service's in the last places, and an infinity where the service
/// answers `f32::MAX` (issue #1952). The SQL value still orders the rows and makes the
/// `top_k` cut.
fn hit(
    mut item: extenddb_core::types::Item,
    vector_attribute_name: &str,
    embedding: &Vector,
    function: DistanceFunction,
    query: &[f32],
) -> VectorHit {
    // Reinstated from the stored f32s rather than from a second copy in the
    // payload, so what comes back is the narrowed value that was actually
    // indexed. The engine drops it again unless a projection expression names
    // it.
    item.insert(
        vector_attribute_name.to_owned(),
        extenddb_core::validation::vector_item::vector_attribute(embedding.as_slice()),
    );
    VectorHit {
        item,
        score: vector_score::score(function, query, embedding.as_slice()),
    }
}

/// The hits ordered by their reported scores, most similar first.
///
/// The SQL value and the reported score can order two hits differently by a unit
/// in the last place. A stable sort keeps the SQL order for equal scores, so tied
/// hits come in the order of pgvector's values, and the base key orders only hits
/// whose pgvector values are equal too. shortcut: the `top_k` cut still follows the
/// SQL order, so an answer can leave out a row that scores better than one it
/// returns; scoring every candidate in Rust would close it at the cost of the
/// in-server scan.
fn output(mut hits: Vec<VectorHit>, function: DistanceFunction) -> VectorSearchOutput {
    hits.sort_by(|a, b| {
        if function.ranks_before(a.score, b.score) {
            std::cmp::Ordering::Less
        } else if function.ranks_before(b.score, a.score) {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    });
    VectorSearchOutput {
        hits,
        distance_function: function,
    }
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
            // evaluated in SQL against the stored payload so that LIMIT applies
            // after filtering. Filtering after the limit would silently return
            // fewer than top_k matching rows.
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

            let score = score_expression(function, 4);
            if let Some(condition) = &item_filter {
                let statement = crate::vector_search_filtered::ScanStatement {
                    score,
                    from: format!("FROM {vec_table} WHERE part = $2{predicates}"),
                    key_columns,
                    vec_table,
                    vector: Vector::from(query_vector),
                    partition: partition.into_bytes(),
                    norm: query_norm,
                    filters,
                };
                let rows = crate::vector_search_filtered::fetch_matching(
                    &statement,
                    &self.data_pool,
                    condition.as_ref(),
                    top_k,
                    &|e| map_search_error(e, &index_name),
                )
                .await?;
                let hits = rows
                    .into_iter()
                    .map(|(_, embedding, item)| {
                        hit(
                            item,
                            &vector_attribute_name,
                            &embedding,
                            function,
                            &search_vector,
                        )
                    })
                    .collect();
                return Ok(output(hits, function));
            }

            let sql = format!(
                "SELECT {score} AS score, embedding, item_data \
                 FROM {vec_table} WHERE part = $2{predicates} \
                 ORDER BY score ASC, {tie_break} LIMIT $3"
            );

            // Bound as a typed vector rather than a text literal, so the value that
            // reaches the server is the same f32 sequence the engine validated.
            let mut query =
                sqlx::query_as::<_, (f64, Vector, serde_json::Value)>(sqlx::AssertSqlSafe(sql))
                    .bind(Vector::from(query_vector))
                    // Bytes, matching the BYTEA column: the unscoped sentinel contains
                    // a NUL, so a text comparison would not even be storable.
                    .bind(partition.into_bytes())
                    .bind(top_k)
                    .bind(query_norm);
            for (name, value_json) in filters {
                query = query.bind(name).bind(value_json);
            }

            let rows = query
                .fetch_all(&self.data_pool)
                .await
                .map_err(|e| map_search_error(e, &index_name))?;

            let mut hits = Vec::with_capacity(rows.len());
            for (_, embedding, item_json) in rows {
                let item: extenddb_core::types::Item = crate::data::json_to_item(item_json)
                    .map_err(|e| StorageError::Internal(format!("stored item: {e}")))?;
                hits.push(hit(
                    item,
                    &vector_attribute_name,
                    &embedding,
                    function,
                    &search_vector,
                ));
            }

            Ok(output(hits, function))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// pgvector's own values order `a` before `b` under the dot product at 3
    /// dimensions near `16777216`, where the reported scores order them the other
    /// way. Equal scores keep the order they came in.
    #[test]
    fn output_orders_the_hits_by_the_reported_score() {
        let hit = |pk: &str, score| VectorHit {
            item: [("pk".to_owned(), AttributeValue::S(pk.to_owned()))].into(),
            score,
        };
        let order = |hits, function| {
            output(hits, function)
                .hits
                .into_iter()
                .map(|h| h.item["pk"].clone())
                .collect::<Vec<_>>()
        };
        let pks = |names: &[&str]| -> Vec<_> {
            names
                .iter()
                .map(|n| AttributeValue::S((*n).to_owned()))
                .collect()
        };
        let hits = vec![
            hit("a", 16_777_216.0),
            hit("b", 16_777_218.0),
            hit("c", 16_777_218.0),
        ];
        assert_eq!(
            order(hits.clone(), DistanceFunction::DotProduct),
            pks(&["b", "c", "a"])
        );
        assert_eq!(
            order(hits, DistanceFunction::Euclidean),
            pks(&["a", "b", "c"])
        );
    }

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
