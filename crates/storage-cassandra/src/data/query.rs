// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Query implementation for Cassandra backend.

use extenddb_core::expression::{ExpressionMaps, KeyCondition};
use extenddb_core::types::{Item, ScalarAttributeType, TableKeyInfo};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{SortKeyValue, parse_sk, pk_to_text, sk_column, sk_info};

/// Extension trait for `SortKeyValue` to get scalar type.
trait SortKeyValueExt {
    fn scalar_type(&self) -> ScalarAttributeType;
}

impl SortKeyValueExt for SortKeyValue {
    fn scalar_type(&self) -> ScalarAttributeType {
        match self {
            SortKeyValue::S(_) => ScalarAttributeType::S,
            SortKeyValue::N(_) => ScalarAttributeType::N,
            SortKeyValue::B(_) => ScalarAttributeType::B,
        }
    }
}

use super::ddl::data_table_name;
use super::index::sk_to_value;
use super::query_helpers::{
    query_with_pk_pk_sk, query_with_pk_sk_pk, query_with_pk_sk_pk_sk, query_with_pk_sk_sk,
    query_with_pk_sks,
};
use super::resolve_expr_to_av;
use super::rows::{
    PLANTED_COLUMNS, RUN_READ_ROWS, marked_items, read_halving, read_row_item, row_sort_key,
    row_written, rows_of,
};
use super::sk_range::SkRange;
use crate::CassandraEngine;
use crate::cassandra_util;
use cdrs_tokio::types::value::Value;

/// Extra pagination bind values for index queries.
///
/// Cassandra variant of PostgreSQL's `PaginationBinds`. Unlike PostgreSQL which uses
/// OR clauses, Cassandra requires splitting into two queries when paginating through
/// index results with base table key tie-breakers.
enum PaginationBinds {
    /// Base table query or index query with no extra pagination binds needed.
    None,
    /// Index query where base table has no SK — only `base_pk` as tie-breaker.
    BasePkOnly { pk_text: String },
    /// Index query where base table has a SK — `base_sk` as tie-breaker.
    BaseSkOnly { sk: SortKeyValue },
    /// Hash-only index where base table has a SK — both `base_pk` and `base_sk`.
    BasePkAndSk { pk_text: String, sk: SortKeyValue },
}

/// Compute upper bound for `begins_with` on binary data.
/// Returns `None` when the prefix is empty or all-0xFF (no finite upper bound).
pub(super) fn binary_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    for i in (0..upper.len()).rev() {
        if upper[i] < 0xFF {
            upper[i] += 1;
            upper.truncate(i + 1);
            return Some(upper);
        }
    }
    // Empty prefix or all bytes are 0xFF — no upper bound.
    None
}

/// Helper to determine base table sort key info for index queries.
///
/// Matches PostgreSQL pattern where `base_sk_info` is derived from `base_key_schema`.
/// Used for ORDER BY (sub-sort when index SKs equal) and pagination (compound keys).
fn base_sk_info(
    key_info: &TableKeyInfo,
    index_name: Option<&str>,
) -> Option<(String, ScalarAttributeType)> {
    if index_name.is_some() {
        sk_info(&key_info.base_key_schema, &key_info.attribute_definitions)
            .map(|(name, ty)| (name.to_owned(), ty))
    } else {
        None
    }
}

impl CassandraEngine {
    /// Implementation of `DataEngine::query`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn query_impl(
        &self,
        key_info: &TableKeyInfo,
        key_condition: &KeyCondition,
        expression_maps: &ExpressionMaps,
        forward: bool,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        index_name: Option<&str>,
    ) -> extenddb_storage::ReadRowsResult {
        // Determine table to query (base or index)
        let (table_name, query_key_schema, is_lsi) = if let Some(idx_name) = index_name {
            let catalog_keyspace = self.catalog_keyspace();
            let index = super::index::fetch_index_by_name(
                &key_info.table_id,
                idx_name,
                &self.session_arc(),
                &catalog_keyspace,
            )
            .await?;
            let is_lsi = index.index_type == "LSI";
            (
                super::ddl::index_table_name(&index.index_id),
                index.key_schema,
                is_lsi,
            )
        } else {
            (
                data_table_name(&key_info.table_id),
                key_info.key_schema.clone(),
                false,
            )
        };

        extenddb_storage::util::refuse_conditions_beyond_first_range(
            key_condition,
            &query_key_schema,
            &expression_maps.names,
            "Cassandra",
        )?;

        // Step 1: Resolve partition key value — composite for multi-part HASH keys.
        let pk_av = resolve_expr_to_av(&key_condition.pk_value, expression_maps)?;
        let pk_text = if key_condition.extra_pk_conditions.is_empty() {
            pk_to_text(&pk_av)?.into_owned()
        } else {
            // Multi-part HASH key: netstring-encode all parts in key schema order.
            // The write path uses composite_pk_to_text(item, index_ks) which produces
            // the same encoding; we must match it exactly.
            let mut parts = vec![pk_to_text(&pk_av)?.into_owned()];
            for (_, extra_expr) in &key_condition.extra_pk_conditions {
                let av = resolve_expr_to_av(extra_expr, expression_maps)?;
                parts.push(pk_to_text(&av)?.into_owned());
            }
            extenddb_storage::util::encode_netstring_composite(&parts)
        };

        // Step 2: Determine if there's a sort key condition
        let sk_info_opt = sk_info(&query_key_schema, &key_info.attribute_definitions);
        // A base-table read also selects the sort key, so that a read whose
        // rows all hold no item can go on after its last row.
        let read_on_sk = sk_info_opt
            .filter(|_| index_name.is_none())
            .map(|(_, sk_type)| sk_type);

        // Step 3: Build query
        let account_keyspace = self.account_keyspace(&key_info.account_id);

        // A base-table read also selects the columns that tell a row a
        // transaction's PREPARE planted (`rows::planted_by_prepare`).
        let planted = if index_name.is_none() {
            format!(", {PLANTED_COLUMNS}")
        } else {
            String::new()
        };
        let sk_select = read_on_sk
            .map(|sk_type| format!(", {}", sk_column(sk_type)))
            .unwrap_or_default();
        let mut query = format!(
            "SELECT item_data{planted}{sk_select} FROM {account_keyspace}.{table_name} WHERE pk = ?"
        );

        // Step 4: the sort key range the key condition asks for.
        let mut sk_range = match (&key_condition.sk_condition, sk_info_opt) {
            (Some(sk_cond), Some((_, sk_type))) => {
                SkRange::from_condition(sk_cond, expression_maps, sk_type)?
            }
            _ => SkRange::default(),
        };

        // Step 4b: Determine pagination strategy
        // For index queries with base table key tie-breakers, we need two queries
        // since Cassandra doesn't support OR clauses like PostgreSQL.
        let base_sk_info_val = base_sk_info(key_info, index_name);

        // Need two-query pagination if it's an index query with pagination that has
        // compound keys requiring tie-breakers (index SK + base keys, or just base PK+SK)
        let needs_two_query_pagination = index_name.is_some()
            && exclusive_start_key.is_some()
            && (base_sk_info_val.is_some() || sk_info_opt.is_some());

        // Every RANGE attribute of the index is a clustering column, in key-schema
        // order, ahead of base_pk. CQL accepts an ORDER BY only over a prefix of
        // the clustering columns in declared order, so an index with several
        // RANGE attributes must name all of them.
        let index_sk_columns: Vec<String> = if index_name.is_some() {
            super::ddl::all_sort_key_info(&query_key_schema, &key_info.attribute_definitions)
                .iter()
                .enumerate()
                .map(|(i, &(_, sk_type))| extenddb_storage::util::sk_column_n(i, sk_type))
                .collect()
        } else {
            Vec::new()
        };
        if index_sk_columns.len() > 1 && exclusive_start_key.is_some() {
            // The cursor compares the first RANGE attribute and the base key
            // only, which is not the clustering order of such an index.
            return Err(StorageError::Validation(format!(
                "ExclusiveStartKey on index {}: the Cassandra backend pages a Query over \
                 an index with one RANGE attribute only",
                index_name.unwrap_or_default()
            )));
        }

        // Special case: hash-only index needs base_pk pagination but uses single query
        let is_hash_only_index = index_name.is_some() && sk_info_opt.is_none();

        // The start key's sort value, kept for the two-query path; the single
        // query folds it into `sk_range` here.
        let pagination_sk_opt = if let Some(start_key) = exclusive_start_key {
            if let Some((sk_name, sk_type)) = sk_info_opt {
                // Table/index has a sort key: the RANGE attribute, which on an
                // index with several HASH attributes is not the second key
                // schema element (issue #673).
                if let Some(start_sk_val) = start_key.get(sk_name) {
                    let sk_val = parse_sk(start_sk_val, sk_type)?;
                    if needs_two_query_pagination {
                        Some(sk_val)
                    } else {
                        sk_range.advance_past(sk_val, forward);
                        None
                    }
                } else {
                    None
                }
            } else if is_hash_only_index {
                // Hash-only index: paginate on base_pk
                let base_pk_attr = &key_info.base_key_schema[0].attribute_name;
                if start_key.get(base_pk_attr).is_some() {
                    if !needs_two_query_pagination {
                        let cmp = if forward { ">" } else { "<" };
                        query.push_str(&format!(" AND base_pk {cmp} ?"));
                    }
                    None // Returning None, will use base_pk from start_key in execution
                } else {
                    None
                }
            } else {
                // PK-only base table with start key means no more items for this partition
                return Ok((Vec::new(), None));
            }
        } else {
            None
        };

        // Single query: the sort key clauses and their binds, in order. The
        // two-query path renders the range per sub-query below. A read that
        // goes on after a row keeps the key condition's bound on the far side.
        let far_bound = read_on_sk
            .and(if forward {
                sk_range.upper.as_ref()
            } else {
                sk_range.lower.as_ref()
            })
            .map(|(op, value)| (*op, sk_to_value(value)));
        let sk_binds = match sk_info_opt {
            Some((_, sk_type)) if !needs_two_query_pagination => {
                let (clause, binds) = sk_range.render(sk_column(sk_type));
                sk_range = SkRange::default();
                query.push_str(&clause);
                binds
            }
            _ => Vec::new(),
        };

        // Step 5: Add ORDER BY if table has sort key
        // (skipped for two-query pagination - each subquery adds its own ORDER BY/LIMIT)
        if !needs_two_query_pagination {
            if let Some((_, sk_type)) = sk_info_opt {
                let sk_col = sk_column(sk_type);
                let direction = if forward { "ASC" } else { "DESC" };
                query.push_str(&format!(" ORDER BY {sk_col} {direction}"));
                if index_name.is_some() {
                    // The remaining index RANGE columns, then base_pk: all are
                    // clustering keys after the first index SK, so ties are
                    // broken consistently and the cursor is stable.
                    for col in index_sk_columns.iter().skip(1) {
                        query.push_str(&format!(", {col} {direction}"));
                    }
                    query.push_str(&format!(", base_pk {direction}"));
                    if let Some((_, base_sk_type)) = &base_sk_info_val {
                        let base_sk_col = format!("base_{}", sk_column(*base_sk_type));
                        query.push_str(&format!(", {base_sk_col} {direction}"));
                    }
                }
            } else if is_hash_only_index {
                // No index SK — clustering order is (base_pk, base_sk_*).
                let direction = if forward { "ASC" } else { "DESC" };
                query.push_str(&format!(" ORDER BY base_pk {direction}"));
                if let Some((_, base_sk_type)) = &base_sk_info_val {
                    let base_sk_col = format!("base_{}", sk_column(*base_sk_type));
                    query.push_str(&format!(", {base_sk_col} {direction}"));
                }
            }

            // Step 6: Add LIMIT (fetch limit + 1 to detect pagination)
            // Default limit is 1,000,000 per DynamoDB behavior
            let fetch_limit = limit.map_or(1_000_001, |l| l.max(0) + 1);
            query.push_str(&format!(" LIMIT {fetch_limit}"));
        }

        tracing::debug!(
            account_id = %key_info.account_id,
            table_id = %key_info.table_id,
            pk = %pk_text,
            has_sk = key_condition.sk_condition.is_some(),
            forward = forward,
            limit = limit,
            needs_two_queries = needs_two_query_pagination,
            "query: executing"
        );

        // Step 7: Execute query with appropriate parameters
        let rows = if needs_two_query_pagination {
            // Two-query pagination for indexes with base table key tie-breakers
            // Query 1: sk = start_sk AND base_key > start_base_key (finish current SK)
            // Query 2: sk > start_sk (move to next SK values)

            let start_key = exclusive_start_key.unwrap(); // Safe: needs_two_query_pagination requires this
            let start_sk = pagination_sk_opt.as_ref(); // May be None for hash-only index
            // Query 1 reads rows that share the cursor's sort value; they match
            // the key condition only when that value lies inside its range.
            let start_in_range = start_sk.is_some_and(|sk| sk_range.contains(sk));

            tracing::debug!(
                "Two-query pagination: sk_info={:?}, base_sk_info={:?}",
                sk_info_opt,
                base_sk_info_val
            );

            #[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)]
            let actual_limit = limit.map_or(1_000_000_usize, |l| l.max(0) as usize);
            let fetch_limit = actual_limit + 1;

            // Build pagination binds for base table keys
            let pagination_binds = if let Some((ref base_sk_name, base_sk_type)) = base_sk_info_val
            {
                // Index with base SK tie-breaker.
                // The index clustering order is (sk_*, base_pk, base_sk_*), so to
                // restrict base_sk_* we also need base_pk. Capture both.
                let base_pk_attr = &key_info.base_key_schema[0].attribute_name;
                let base_pk = start_key
                    .get(base_pk_attr.as_str())
                    .map(pk_to_text)
                    .transpose()?
                    .map(std::borrow::Cow::into_owned);
                if let Some(base_sk_val) = start_key.get(base_sk_name.as_str()) {
                    let sk = parse_sk(base_sk_val, base_sk_type)?;
                    if let Some(pk_text) = base_pk {
                        PaginationBinds::BasePkAndSk { pk_text, sk }
                    } else {
                        PaginationBinds::BaseSkOnly { sk }
                    }
                } else {
                    PaginationBinds::None
                }
            } else if sk_info_opt.is_some() {
                // Index with SK but no base SK — use base_pk
                let base_pk_attr = &key_info.base_key_schema[0].attribute_name;
                if let Some(pk_val) = start_key.get(base_pk_attr.as_str()) {
                    let pk_text = pk_to_text(pk_val)?.into_owned();
                    PaginationBinds::BasePkOnly { pk_text }
                } else {
                    PaginationBinds::None
                }
            } else {
                // Hash-only index
                let base_pk_attr = &key_info.base_key_schema[0].attribute_name;
                let base_pk = start_key
                    .get(base_pk_attr.as_str())
                    .map(pk_to_text)
                    .transpose()?
                    .map(std::borrow::Cow::into_owned);
                match (base_pk, &base_sk_info_val) {
                    (Some(pk_text), Some((sk_name, sk_type))) => {
                        if let Some(sk_val) = start_key.get(sk_name.as_str()) {
                            let sk = parse_sk(sk_val, *sk_type)?;
                            PaginationBinds::BasePkAndSk { pk_text, sk }
                        } else {
                            PaginationBinds::BasePkOnly { pk_text }
                        }
                    }
                    (Some(pk_text), None) => PaginationBinds::BasePkOnly { pk_text },
                    _ => PaginationBinds::None,
                }
            };

            // Build and execute queries based on pagination_binds
            let mut all_rows = Vec::new();

            // Query 1: finish current SK value (if we have base key binds)
            match (&pagination_binds, sk_info_opt) {
                (PaginationBinds::BaseSkOnly { sk: base_sk }, Some((_, sk_type)))
                    if start_in_range =>
                {
                    let start_sk = start_sk.unwrap(); // Safe: checked is_some()
                    let sk_col = sk_column(sk_type);
                    let base_sk_col = format!("base_{}", sk_column(base_sk.scalar_type()));
                    let base_cmp = if is_lsi && !forward { "<" } else { ">" };
                    let query1 = format!(
                        "{} AND {} = ? AND {} {} ? ORDER BY {} {}, {} {} LIMIT {}",
                        query,
                        sk_col,
                        base_sk_col,
                        base_cmp,
                        sk_col,
                        if forward { "ASC" } else { "DESC" },
                        base_sk_col,
                        if is_lsi && !forward { "DESC" } else { "ASC" },
                        fetch_limit
                    );

                    let rows1 = query_with_pk_sk_sk(
                        &self.session_arc(),
                        &query1,
                        &pk_text,
                        start_sk,
                        base_sk,
                        "same_sk",
                    )
                    .await?;
                    all_rows.extend(rows1);
                }
                (
                    PaginationBinds::BasePkAndSk {
                        pk_text: base_pk_text,
                        sk: base_sk,
                    },
                    Some((_, sk_type)),
                ) if start_in_range => {
                    // GSI with base SK tie-breaker.
                    // Clustering order: (sk_*, base_pk, base_sk_*).
                    // Three sub-queries to cover all rows after the resume point:
                    //   Q1a: sk = start_sk AND base_pk = base_pk AND base_sk > base_sk
                    //   Q1b: sk = start_sk AND base_pk > base_pk
                    //   Q2:  sk > start_sk  (handled in the Query 2 block below)
                    let start_sk = start_sk.unwrap();
                    let sk_col = sk_column(sk_type);
                    let base_sk_col = format!("base_{}", sk_column(base_sk.scalar_type()));
                    let dir = if forward { "ASC" } else { "DESC" };
                    let base_sk_cmp = if forward { ">" } else { "<" };

                    // Q1a: same sk, same base_pk, advance base_sk
                    let query1a = format!(
                        "{query} AND {sk_col} = ? AND base_pk = ? AND {base_sk_col} {base_sk_cmp} ? \
                         ORDER BY {sk_col} {dir}, base_pk {dir}, {base_sk_col} {dir} LIMIT {fetch_limit}"
                    );
                    let rows1a = query_with_pk_sk_pk_sk(
                        &self.session_arc(),
                        &query1a,
                        &pk_text,
                        start_sk,
                        base_pk_text,
                        base_sk,
                        "same_sk_same_base_pk",
                    )
                    .await?;
                    all_rows.extend(rows1a);

                    // Q1b: same sk, advance base_pk (base_sk unconstrained)
                    if all_rows.len() < fetch_limit {
                        let remaining = fetch_limit - all_rows.len();
                        let base_pk_cmp = if forward { ">" } else { "<" };
                        let query1b = format!(
                            "{query} AND {sk_col} = ? AND base_pk {base_pk_cmp} ? \
                             ORDER BY {sk_col} {dir}, base_pk {dir}, {base_sk_col} {dir} LIMIT {remaining}"
                        );
                        let rows1b = query_with_pk_sk_pk(
                            &self.session_arc(),
                            &query1b,
                            &pk_text,
                            start_sk,
                            base_pk_text,
                            "same_sk_next_base_pk",
                        )
                        .await?;
                        all_rows.extend(rows1b);
                    }
                }
                (
                    PaginationBinds::BasePkOnly {
                        pk_text: base_pk_text,
                    },
                    Some((_, sk_type)),
                ) if start_in_range => {
                    let start_sk = start_sk.unwrap();
                    let sk_col = sk_column(sk_type);
                    let cmp = if forward { ">" } else { "<" };
                    let dir = if forward { "ASC" } else { "DESC" };
                    let query1 = format!(
                        "{query} AND {sk_col} = ? AND base_pk {cmp} ? ORDER BY {sk_col} {dir}, base_pk {dir} LIMIT {fetch_limit}"
                    );

                    let rows1 = query_with_pk_sk_pk(
                        &self.session_arc(),
                        &query1,
                        &pk_text,
                        start_sk,
                        base_pk_text,
                        "same_sk",
                    )
                    .await?;
                    all_rows.extend(rows1);
                }
                (
                    PaginationBinds::BasePkOnly {
                        pk_text: base_pk_text,
                    }
                    | PaginationBinds::BasePkAndSk {
                        pk_text: base_pk_text,
                        ..
                    },
                    None,
                ) => {
                    // Hash-only index with base_pk pagination
                    let query1 = if let PaginationBinds::BasePkAndSk { sk: base_sk, .. } =
                        &pagination_binds
                    {
                        let base_sk_col = format!("base_{}", sk_column(base_sk.scalar_type()));
                        let base_sk_cmp = if forward { ">" } else { "<" };
                        let dir = if forward { "ASC" } else { "DESC" };
                        // base_pk is equality-constrained so omit it from ORDER BY;
                        // only base_sk_* needs direction.
                        format!(
                            "{} AND base_pk = ? AND {} {} ? ORDER BY {} {} LIMIT {}",
                            query, base_sk_col, base_sk_cmp, base_sk_col, dir, fetch_limit
                        )
                    } else {
                        format!(
                            "{} AND base_pk = ? ORDER BY base_pk {} LIMIT {}",
                            query,
                            if forward { "ASC" } else { "DESC" },
                            fetch_limit
                        )
                    };

                    let rows1 = if let PaginationBinds::BasePkAndSk { sk: base_sk, .. } =
                        &pagination_binds
                    {
                        query_with_pk_pk_sk(
                            &self.session_arc(),
                            &query1,
                            &pk_text,
                            base_pk_text,
                            base_sk,
                            "same_sk",
                        )
                        .await?
                    } else {
                        cassandra_util::query_rows(
                            &self.session_arc(),
                            &query1,
                            cdrs_tokio::query_values!(pk_text.as_str(), base_pk_text.as_str()),
                            "same_sk",
                        )
                        .await?
                    };
                    all_rows.extend(rows1);
                }
                _ => {}
            }

            // Query 2: advance past the cursor's base_pk (hash-only index with base SK)
            // or advance past the cursor's index SK (index with SK).
            if all_rows.len() < fetch_limit {
                let remaining = fetch_limit - all_rows.len();

                if let Some(start_sk) = pagination_sk_opt {
                    // Index has a sort key: advance past start_sk inside the
                    // key condition's range.
                    let sk_col = sk_column(sk_info_opt.unwrap().1);
                    sk_range.advance_past(start_sk, forward);
                    let (sk_clause, sk_binds) = sk_range.render(sk_col);
                    let order_clause = if let Some((_, base_sk_type)) = &base_sk_info_val {
                        let base_sk_col = format!("base_{}", sk_column(*base_sk_type));
                        let dir = if forward { "ASC" } else { "DESC" };
                        format!(
                            " ORDER BY {sk_col} {dir}, base_pk {dir}, {base_sk_col} {dir} LIMIT {remaining}"
                        )
                    } else {
                        format!(
                            " ORDER BY {sk_col} {}, base_pk {} LIMIT {remaining}",
                            if forward { "ASC" } else { "DESC" },
                            if forward { "ASC" } else { "DESC" },
                        )
                    };
                    let query2 = format!("{query}{sk_clause}{order_clause}");
                    let rows2 = query_with_pk_sks(
                        &self.session_arc(),
                        &query2,
                        &pk_text,
                        &sk_binds,
                        "next_sk",
                    )
                    .await?;
                    all_rows.extend(rows2);
                } else if let PaginationBinds::BasePkOnly {
                    pk_text: base_pk_text,
                }
                | PaginationBinds::BasePkAndSk {
                    pk_text: base_pk_text,
                    ..
                } = &pagination_binds
                {
                    // Hash-only index — advance past cursor's base_pk.
                    let dir = if forward { "ASC" } else { "DESC" };
                    let base_pk_cmp = if forward { ">" } else { "<" };
                    let query2 = if let Some((_, base_sk_type)) = &base_sk_info_val {
                        let base_sk_col = format!("base_{}", sk_column(*base_sk_type));
                        format!(
                            "{query} AND base_pk {base_pk_cmp} ? ORDER BY base_pk {dir}, {base_sk_col} {dir} LIMIT {remaining}"
                        )
                    } else {
                        format!(
                            "{query} AND base_pk {base_pk_cmp} ? ORDER BY base_pk {dir} LIMIT {remaining}"
                        )
                    };
                    let rows2 = cassandra_util::query_rows(
                        &self.session_arc(),
                        &query2,
                        cdrs_tokio::query_values!(pk_text.as_str(), base_pk_text.as_str()),
                        "next_base_pk",
                    )
                    .await?;
                    all_rows.extend(rows2);
                }
            }

            all_rows
        } else {
            // Single query: hash-only index pagination binds the cursor's base_pk;
            // everything else binds the rendered sort key range.
            let base_pk_attr = &key_info.base_key_schema[0].attribute_name;
            let base_pk_cursor = if is_hash_only_index {
                exclusive_start_key.map(|start_key| start_key.get(base_pk_attr))
            } else {
                None
            };
            match base_pk_cursor {
                Some(Some(base_pk_val)) => {
                    let base_pk_text = pk_to_text(base_pk_val)?.into_owned();
                    cassandra_util::query_rows(
                        &self.session_arc(),
                        &query,
                        cdrs_tokio::query_values!(pk_text.as_str(), base_pk_text.as_str()),
                        "query",
                    )
                    .await?
                }
                Some(None) => Vec::new(),
                None => {
                    query_with_pk_sks(&self.session_arc(), &query, &pk_text, &sk_binds, "query")
                        .await?
                }
            }
        };

        // Step 8: Parse results. A row without `item_data` holds no item: the
        // static-only row of a partition whose items have all been deleted
        // (on a table with a sort key), the row a TTL claim on an absent key
        // writes (`prepared_txn_id` and `prepared_txn_timestamp` only), and
        // the row a transaction prepare leaves when its `UPDATE ... IF
        // prepared_txn_id = null` lands on an item deleted after the
        // transaction read it. When every row of a full base-table read holds
        // no item, the read goes on after the last row's sort key, with the
        // key condition's bound on the far side, and selects only the sort
        // key and the write time of `item_data`. Each such read takes up to
        // twice as many rows and at most `max(RUN_READ_ROWS, LIMIT + 1)`. From
        // the first row with a write time, a read of `item_data` takes LIMIT +
        // 1 rows, as the first read does. Each read after the first is read
        // again with half the rows when Cassandra refuses it.
        #[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)]
        let actual_limit = limit.map_or(1_000_000_usize, |l| l.max(0) as usize);
        let fetch_limit = actual_limit + 1;
        let session = self.session_arc();
        let mut rows = rows;
        let mut read_limit = fetch_limit;
        let mut ceiling = RUN_READ_ROWS.max(fetch_limit);
        let mut timeouts = 0;
        // A base-table row under a transaction's marker reads as
        // `marked_rows` says; a key the transaction holds is a held row.
        let mut marked = super::marked_rows::MarkedRows::new(self);
        // Whether `rows` holds only sort keys and write times.
        let mut passing = false;
        let (items, full) = loop {
            let full = rows.len() >= read_limit;
            // The row to read on from, and whether to read the items from it.
            let (items, next) = if passing {
                let first = rows
                    .iter()
                    .map(|row| Ok(row_written(row)?.then_some((row, true))))
                    .find_map(Result::transpose)
                    .transpose()?;
                (Vec::new(), first)
            } else {
                let marked = index_name.is_none().then_some((&mut marked, key_info));
                (marked_items(&rows, marked, "query").await?, None)
            };
            let next = next.or(rows
                .last()
                .filter(|_| full && items.is_empty())
                .map(|row| (row, false)));
            let (Some(sk_type), Some((row, take))) = (read_on_sk, next) else {
                break (items, full);
            };
            // A static-only row has no sort key: its partition holds no
            // other row, so nothing follows it.
            let Some(from) = row_sort_key(row, sk_type)? else {
                break (items, full);
            };
            let col = sk_column(sk_type);
            let (cmp, dir) = if forward { (">", "ASC") } else { ("<", "DESC") };
            let (select, eq, wanted) = if take {
                (format!("item_data{planted}"), "=", fetch_limit)
            } else {
                (
                    "writetime(item_data) AS written".to_owned(),
                    "",
                    read_limit.saturating_mul(2),
                )
            };
            let far_clause = far_bound
                .as_ref()
                .map(|(op, _)| format!(" AND {col} {op} ?"))
                .unwrap_or_default();
            let read_on = format!(
                "SELECT {select}, {col} FROM {account_keyspace}.{table_name} \
                 WHERE pk = ? AND {col} {cmp}{eq} ?{far_clause} ORDER BY {col} {dir}"
            );
            let mut values = vec![Value::from(pk_text.as_str()), from];
            values.extend(far_bound.iter().map(|(_, value)| value.clone()));
            read_limit = wanted.min(ceiling);
            passing = !take;
            let (session, read_on, values) = (&session, &read_on, &values);
            rows = read_halving(&mut read_limit, &mut ceiling, &mut timeouts, move |limit| {
                let values = values.clone();
                async move {
                    let cql = format!("{read_on} LIMIT {limit}");
                    rows_of(session, &cql, values, "query_read_on").await
                }
            })
            .await?;
        };

        // Step 9: Enforce limit and detect pagination. A read that filled its
        // LIMIT may have items after it, even when rows without an item leave
        // this page short; the caller reads on from the last item.
        let has_more = full || items.len() > actual_limit;

        let final_items: Vec<extenddb_storage::ReadRow> =
            items.into_iter().take(actual_limit).collect();

        let last_key = if has_more {
            // Build LastEvaluatedKey from the last returned row
            final_items.last().map(|row| {
                extenddb_core::types::extract_key(read_row_item(row), &key_info.key_schema)
            })
        } else {
            None
        };

        tracing::debug!(
            item_count = final_items.len(),
            has_more = has_more,
            "query: fetched items"
        );

        // Step 10: Return results with pagination key
        Ok((final_items, last_key))
    }
}
