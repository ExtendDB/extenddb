// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Scan implementation for the Cassandra backend.
//!
//! Implements `DataEngine::scan` for both base tables and secondary indexes.
//!
//! # Design
//!
//! Unlike PostgreSQL — which can express a full table scan as `ORDER BY pk, sk`
//! with a row-value comparison (`(pk, sk) > (?, ?)`) for pagination — Cassandra
//! cannot order by or range-compare the *partition key* directly, because
//! partitions are distributed by token (hash). A full table scan in Cassandra
//! therefore walks the cluster in **token order** and pagination is expressed in
//! terms of `token(pk)`.
//!
//! ## Pagination (`ExclusiveStartKey`)
//!
//! Resuming after a key `(P, S)` requires two queries, mirroring the two-query
//! pattern already used by `query_impl` for index pagination (Cassandra has no
//! `OR`):
//!
//! 1. **Finish the current partition** (only when the table/index has a sort
//!    key): `WHERE pk = ? AND <clustering> > ?` — returns the remaining
//!    clustering rows in partition `P` after `S`.
//! 2. **Move to subsequent partitions**: `WHERE token(pk) > token(?)` — returns
//!    rows in all partitions that sort after `P` in the token ring.
//!
//! Results are concatenated (query 1 then query 2), which preserves the global
//! `(token(pk), clustering...)` ordering, then truncated to the requested limit.
//!
//! All values are passed as bound parameters (`?`), matching `query_impl` and
//! ADR-0002 — never interpolated as CQL literals.
//!
//! ## Parallel scan (`Segment` / `TotalSegments`)
//!
//! The token ring (`i64::MIN..=i64::MAX` for the Murmur3 partitioner) is split
//! into `TotalSegments` contiguous ranges. Each segment restricts the scan with
//! `token(pk) >= ? AND token(pk) <= ?` (bound `bigint` token bounds). This is the
//! idiomatic Cassandra token-range split and composes with pagination by
//! additionally bounding the "next partitions" query with the segment's upper
//! token bound.
//!
//! ## Rows that hold no item
//!
//! The scan skips rows that hold no item (see `rows`). A page they leave
//! short still carries a LastEvaluatedKey when its read filled the LIMIT, and
//! a full read of nothing but such rows reads on after its last row.
//!
//! ## Known limitation
//!
//! Token-based pagination can, in theory, skip partition keys that hash to the
//! exact same 64-bit token as the resume key (a ~1-in-2^64 event per boundary).
//! This is an inherent trade-off of stateless token-range scanning and matches
//! the "token range pagination" approach approved in the workplan.

use cdrs_tokio::query::QueryValues;
use cdrs_tokio::types::blob::Blob;
use cdrs_tokio::types::value::Value;
use extenddb_core::types::{Item, ScalarAttributeType, TableKeyInfo};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{SortKeyValue, composite_pk_to_text, parse_sk, sk_column, sk_info};

use super::ddl::{data_table_name, index_table_name};
use super::index::fetch_index_by_name;
use super::marked_rows::RowRead;
use super::rows::{
    PLANTED_COLUMNS, RUN_READ_ROWS, read_halving, read_row_item, row_item, row_position, scan_rows,
};
use crate::cassandra_util;
use extenddb_storage::ReadRow;

/// Compute the inclusive `[lower, upper]` token bounds for a parallel-scan
/// segment, or `None` when the whole ring should be scanned.
///
/// Returns `None` when segment/total are absent or `total_segments == 1`
/// (single segment covers the entire ring, so no token predicate is needed).
fn segment_token_bounds(segment: Option<i64>, total_segments: Option<i64>) -> Option<(i64, i64)> {
    let (seg, total) = match (segment, total_segments) {
        (Some(s), Some(t)) if t > 1 && s >= 0 && s < t => (i128::from(s), i128::from(t)),
        _ => return None,
    };

    let min = i128::from(i64::MIN);
    let max = i128::from(i64::MAX);
    let ring = max - min + 1; // 2^64
    let span = ring / total;

    let lower = min + span * seg;
    let upper = if seg == total - 1 {
        max
    } else {
        min + span * (seg + 1) - 1
    };

    #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
    Some((lower as i64, upper as i64))
}

/// Convert a parsed sort-key value into a bound parameter `Value`, matching the
/// per-type binding used by `query_impl` so scan pagination binds values
/// consistently with the query path.
fn sk_to_value(sk: &SortKeyValue) -> Value {
    match sk {
        SortKeyValue::S(s) => Value::from(s.as_str()),
        SortKeyValue::N(n) => super::decimal_to_value(n),
        SortKeyValue::B(b) => Value::from(Blob::new(b.clone())),
    }
}

impl crate::CassandraEngine {
    /// Implementation of `DataEngine::scan`: the items of
    /// [`scan_rows_impl`](Self::scan_rows_impl), without the held keys.
    pub(crate) async fn scan_impl(
        &self,
        key_info: &TableKeyInfo,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        segment: Option<i64>,
        total_segments: Option<i64>,
        index_name: Option<&str>,
    ) -> Result<(Vec<Item>, Option<Item>), StorageError> {
        let (rows, last_key) = self
            .scan_rows_impl(
                key_info,
                limit,
                exclusive_start_key,
                segment,
                total_segments,
                index_name,
            )
            .await?;
        Ok((extenddb_storage::read_rows::items_of(rows), last_key))
    }

    /// Implementation of `DataEngine::scan_rows`.
    ///
    /// Returns up to `limit` rows (the engine layer applies any
    /// `FilterExpression`, `ProjectionExpression`, and the 1 MB cap) along with
    /// a `LastEvaluatedKey` when more rows remain. A key a transaction holds is
    /// a [`ReadRow::Held`] row (`marked_rows`).
    pub(crate) async fn scan_rows_impl(
        &self,
        key_info: &TableKeyInfo,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        segment: Option<i64>,
        total_segments: Option<i64>,
        index_name: Option<&str>,
    ) -> extenddb_storage::ReadRowsResult {
        let session = self.session_arc();

        // Resolve the Cassandra table to scan and the key schema that describes
        // its `pk`/`sk` columns (index key schema for index scans).
        let (table_name, scan_key_schema) = if let Some(idx_name) = index_name {
            let index = fetch_index_by_name(
                &key_info.table_id,
                idx_name,
                &session,
                &self.catalog_keyspace(),
            )
            .await?;
            (index_table_name(&index.index_id), index.key_schema)
        } else {
            (
                data_table_name(&key_info.table_id),
                key_info.key_schema.clone(),
            )
        };

        let account_keyspace = self.account_keyspace(&key_info.account_id);

        // Sort-key info for the scanned table/index, and (for index scans) the
        // base table's sort key — both are clustering columns on the index table.
        let sk_info_opt = sk_info(&scan_key_schema, &key_info.attribute_definitions);
        let base_sk_info_opt = if index_name.is_some() {
            sk_info(&key_info.base_key_schema, &key_info.attribute_definitions)
        } else {
            None
        };

        // A base-table read also selects the primary key columns, so that a
        // read whose rows all hold no item can go on after its last row.
        let resume_sk_type = sk_info_opt
            .filter(|_| index_name.is_none())
            .map(|(_, sk_type)| sk_type);
        let select_prefix = if index_name.is_none() {
            let sk_col = resume_sk_type
                .map(|sk_type| format!(", {}", sk_column(sk_type)))
                .unwrap_or_default();
            format!(
                "SELECT item_data, {PLANTED_COLUMNS}, pk{sk_col} FROM {account_keyspace}.{table_name}"
            )
        } else {
            format!("SELECT item_data FROM {account_keyspace}.{table_name}")
        };

        let token_bounds = segment_token_bounds(segment, total_segments);

        #[allow(clippy::cast_sign_loss, clippy::cast_possible_truncation)]
        let actual_limit = limit.map_or(1_000_000_usize, |l| l.max(0) as usize);
        let fetch_limit = actual_limit + 1; // fetch one extra to detect more pages

        tracing::debug!(
            account_id = %key_info.account_id,
            table_id = %key_info.table_id,
            index = ?index_name,
            segment = ?segment,
            total_segments = ?total_segments,
            paginating = exclusive_start_key.is_some(),
            "scan: executing"
        );

        // The first read starts after the ExclusiveStartKey when there is one.
        let mut position = match exclusive_start_key {
            Some(start_key) => Some((
                composite_pk_to_text(start_key, &scan_key_schema)?,
                self.build_resume_clustering(
                    key_info,
                    sk_info_opt,
                    base_sk_info_opt,
                    index_name.is_some(),
                    start_key,
                )?,
            )),
            None => None,
        };

        // Rows without item_data are skipped; a full read of nothing but such
        // rows reads on after its last row (see "Rows that hold no item"). A
        // key a transaction holds is a held row, which counts.
        // Every read, the first one included, is read again with half the
        // rows when Cassandra refuses it with a read failure or it times out.
        // After a timeout the call reads on past items too, at the size that
        // answered, until it has `fetch_limit` items (see `rows`).
        let mut marked = super::marked_rows::MarkedRows::new(self);
        let mut read_limit = fetch_limit;
        let mut ceiling = RUN_READ_ROWS.max(fetch_limit);
        let mut timeouts = 0;
        let mut found = Vec::new();
        let (items, full) = loop {
            let rows = read_halving(&mut read_limit, &mut ceiling, &mut timeouts, |limit| {
                scan_rows(
                    &session,
                    &select_prefix,
                    position.as_ref(),
                    token_bounds,
                    limit,
                )
            })
            .await?;
            let full = rows.len() >= read_limit;
            let resume = match rows.last() {
                Some(row) if full && index_name.is_none() => {
                    Some(row_position(row, resume_sk_type)?)
                }
                _ => None,
            };
            // An index row holds a committed item; a base-table row may be
            // under a transaction's marker (`marked_rows`).
            let mut items = Vec::with_capacity(rows.len());
            for row in &rows {
                let read = match index_name {
                    Some(_) => row_item(row, "scan")?.map(ReadRow::Item),
                    None => match marked.read(key_info, row).await? {
                        RowRead::Item(item) => Some(ReadRow::Item(item)),
                        RowRead::Held(key) => Some(ReadRow::Held(key)),
                        RowRead::Empty => None,
                    },
                };
                items.extend(read);
            }
            match resume {
                Some(resume)
                    if (items.is_empty() || timeouts > 0)
                        && found.len() + items.len() < fetch_limit =>
                {
                    found.extend(items);
                    position = Some(resume);
                    read_limit = read_limit.saturating_mul(2).min(ceiling);
                }
                _ => {
                    found.extend(items);
                    break (found, full);
                }
            }
        };

        // Enforce the limit and derive the LastEvaluatedKey from the last item.
        // A full read may have items after it even when this page is short.
        let has_more = full || items.len() > actual_limit;
        let final_items: Vec<ReadRow> = items.into_iter().take(actual_limit).collect();

        let last_key = if has_more {
            final_items
                .last()
                .map(|row| extenddb_core::types::extract_key(read_row_item(row), &scan_key_schema))
        } else {
            None
        };

        tracing::debug!(
            item_count = final_items.len(),
            has_more = has_more,
            "scan: fetched items"
        );

        Ok((final_items, last_key))
    }

    /// Implementation of `DataEngine::scan_key_in_segment`.
    ///
    /// Answers "does `key` belong to parallel-scan `segment`?" under the same
    /// segment-assignment function the scan predicate uses: a key belongs to a
    /// segment when its ring token falls within that segment's
    /// [`segment_token_bounds`] range. The token is Cassandra's Murmur3
    /// partitioner value, so it is computed server-side with `token(?)` — the
    /// exact function `scan_impl`'s `WHERE token(pk) ...` predicate applies —
    /// rather than reimplemented in Rust, which could drift from the
    /// partitioner and silently truncate or fabricate scan pages.
    ///
    /// `token(?)` is a pure function of its bound argument and needs no row, so
    /// a non-existent `ExclusiveStartKey` (permitted by DynamoDB after a delete)
    /// is still classified correctly rather than refused.
    ///
    /// Returns `Ok(true)` for the whole-ring cases (`total_segments <= 1`, or
    /// bounds absent).
    pub(crate) async fn scan_key_in_segment_impl(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        segment: i64,
        total_segments: i64,
        index_name: Option<&str>,
    ) -> Result<bool, StorageError> {
        // Whole ring: a single segment (or an unsegmented scan) covers every
        // token, so every key is in it. Also covers out-of-range inputs, where
        // `segment_token_bounds` declines to produce a predicate.
        let Some((lower, upper)) = segment_token_bounds(Some(segment), Some(total_segments)) else {
            return Ok(true);
        };

        // Scan-shaped `key_info`: `key_schema` names the pk of whichever table
        // (data or index) the scan targets, matching the `pk` column the scan
        // predicate tokenizes. We only need the pk text, not the table, because
        // `token(?)` depends solely on its argument.
        let scan_key_schema = if let Some(idx_name) = index_name {
            fetch_index_by_name(
                &key_info.table_id,
                idx_name,
                &self.session_arc(),
                &self.catalog_keyspace(),
            )
            .await?
            .key_schema
        } else {
            key_info.key_schema.clone()
        };

        let pk_text = composite_pk_to_text(key, &scan_key_schema)?;

        // Evaluate the partitioner server-side. `system.local` always has
        // exactly one row, and `token()` is independent of the queried table's
        // schema, so this needs neither the data table to exist nor a matching
        // row in it.
        let rows = cassandra_util::system_read::<StorageError>(
            &self.session_arc(),
            "SELECT token(?) AS t FROM system.local",
            QueryValues::SimpleValues(vec![Value::from(pk_text.as_str())]),
            "scan_key_in_segment",
        )
        .await?;

        let Some(row) = rows.first() else {
            // system.local is never empty; treat an impossible empty result as
            // "cannot prove foreign" rather than wrongly excluding the key.
            return Ok(true);
        };
        let token: i64 = cassandra_util::get_column(row, "t", "scan_key_in_segment")?;

        Ok(token >= lower && token <= upper)
    }

    /// Build the clustering-comparison predicate for query 1 of pagination
    /// (the part after `pk = ? AND`), plus the bound values it references.
    ///
    /// Returns `None` when the partition has no clustering columns to advance
    /// past (hash-only base table), in which case query 1 is skipped.
    ///
    /// - Base table with sort key: `sk_col > ?`.
    /// - Index scan: a multi-column clustering tuple comparison
    ///   `(idx_sk?, base_pk, base_sk?) > (?, …)`.
    ///
    /// All comparison values are returned as bound parameters (never CQL
    /// literals), matching `query_impl`.
    fn build_resume_clustering(
        &self,
        key_info: &TableKeyInfo,
        sk_info_opt: Option<(&str, ScalarAttributeType)>,
        base_sk_info_opt: Option<(&str, ScalarAttributeType)>,
        is_index: bool,
        start_key: &Item,
    ) -> Result<Option<(String, Vec<Value>)>, StorageError> {
        if !is_index {
            // Base table: single clustering column (the sort key), if any.
            let Some((sk_name, sk_type)) = sk_info_opt else {
                return Ok(None); // hash-only base table → no query 1
            };
            let sk_av = start_key.get(sk_name).ok_or_else(|| {
                StorageError::Validation(
                    "The provided starting key is invalid: missing sort key".to_owned(),
                )
            })?;
            let sk_val = parse_sk(sk_av, sk_type)?;
            let col = sk_column(sk_type);
            return Ok(Some((format!("{col} > ?"), vec![sk_to_value(&sk_val)])));
        }

        // Index scan: clustering = (index sort key?, base_pk, base sort key?).
        let mut cols: Vec<String> = Vec::new();
        let mut binds: Vec<Value> = Vec::new();

        if let Some((idx_sk_name, idx_sk_type)) = sk_info_opt {
            let av = start_key.get(idx_sk_name).ok_or_else(|| {
                StorageError::Validation(
                    "The provided starting key is invalid: missing index sort key".to_owned(),
                )
            })?;
            cols.push(sk_column(idx_sk_type).to_owned());
            binds.push(sk_to_value(&parse_sk(av, idx_sk_type)?));
        }

        // base_pk clustering column (always present on index tables).
        let base_pk_text = composite_pk_to_text(start_key, &key_info.base_key_schema)?;
        cols.push("base_pk".to_owned());
        binds.push(Value::from(base_pk_text));

        if let Some((base_sk_name, base_sk_type)) = base_sk_info_opt
            && let Some(av) = start_key.get(base_sk_name)
        {
            cols.push(format!("base_{}", sk_column(base_sk_type)));
            binds.push(sk_to_value(&parse_sk(av, base_sk_type)?));
        }

        Ok(Some((format_clustering_comparison(&cols), binds)))
    }
}

/// Render a clustering "greater-than" predicate with bound-parameter
/// placeholders. Uses a plain `col > ?` comparison for a single column and the
/// multi-column tuple form `(c1, c2) > (?, ?)` for two or more columns.
fn format_clustering_comparison(cols: &[String]) -> String {
    if cols.len() == 1 {
        format!("{} > ?", cols[0])
    } else {
        let placeholders = vec!["?"; cols.len()].join(", ");
        format!("({}) > ({})", cols.join(", "), placeholders)
    }
}
