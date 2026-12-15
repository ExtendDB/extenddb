// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Data rows for the Cassandra Scan, Query and GSI backfill: the item a row
//! holds, reads that go on after the last row read, and reads that
//! Cassandra refuses.
//!
//! A partition whose items have all been deleted answers a read with one row
//! of its static columns. A TTL claim on an absent key, and a transaction
//! prepare that lands on an item deleted after the transaction read it, leave
//! a row with no `item_data`. The reads skip such rows. When every row of a
//! full read holds no item, the scan reads on after the last row read (its
//! partition key and, for a row with one, its sort key), with up to twice as
//! many rows each time and at most [`RUN_READ_ROWS`] (or the read's own
//! LIMIT, if larger). A Query reads on the same way inside its partition,
//! after the last row's sort key, but selects only the sort key and the
//! write time of `item_data`. From the first row with a write time, it reads
//! the items with the LIMIT of its first read. Cassandra counts a tombstone
//! for each deleted row in the partitions a read passes, so every read of a
//! Scan call, the first one included, that Cassandra refuses with a read
//! failure (for example `READ_TOO_MANY_TOMBSTONES`) or that times out is
//! tried again with half as many rows, down to one, and the later reads in
//! the same call stay at that size. A Query's reads after its first read get
//! the same retry. After a read of a Scan call timed out, the scan also reads
//! on past rows that hold items, until it has its LIMIT and one more item or
//! a read is short.
//!
//! A transaction's PREPARE plants a row for each key it writes that holds no
//! item: the Put's item, or the bare key for an Update, a Delete and a
//! ConditionCheck, under the transaction's marker. Until the transaction
//! commits, or its rollback or recovery removes the row, the key holds no
//! committed item, so the reads of base-table rows skip a planted row as
//! they skip a row without `item_data` ([`planted_by_prepare`]).

use cdrs_tokio::error::Error as CdrsError;
use cdrs_tokio::frame::message_error::ErrorType;
use cdrs_tokio::query::QueryValues;
use cdrs_tokio::types::IntoRustByName;
use cdrs_tokio::types::blob::Blob;
use cdrs_tokio::types::decimal::Decimal;
use cdrs_tokio::types::value::Value;
use extenddb_core::types::{Item, ScalarAttributeType, TableKeyInfo};
use extenddb_storage::ReadRow;
use extenddb_storage::error::StorageError;
use extenddb_storage::util::sk_column;
use std::sync::Arc;

use super::json_to_item;
use super::marked_rows::{MarkedRows, RowRead};
use crate::cassandra_util::{CassandraSession, FromDbError as _, PolicySession, Stmt};

/// The most rows one read takes while a read goes on through rows that hold
/// no item, unless the read's own LIMIT is larger.
pub(super) const RUN_READ_ROWS: usize = 1_000;

pub(super) type Row = cdrs_tokio::types::rows::Row;

/// A clustering predicate after `pk = ? AND`, and the values it binds.
pub(super) type Clustering = (String, Vec<Value>);

/// A position to read on after: a partition key text, and a clustering
/// predicate when the read goes on inside that partition.
pub(super) type Position = (String, Option<Clustering>);

/// The item `row` holds, or `None` for a row without `item_data`.
pub(super) fn row_item(row: &Row, context: &str) -> Result<Option<Item>, StorageError> {
    let item_data: Option<String> = row.get_by_name("item_data").map_err(|error| {
        StorageError::Internal(format!("{context} parse item_data failed: {error}"))
    })?;
    item_data.map(json_to_item).transpose()
}

/// The columns a read of base-table rows selects, next to `item_data`, for
/// [`planted_by_prepare`].
pub(super) const PLANTED_COLUMNS: &str =
    "prepared_txn_id, created_to_prepare, last_committed_txn_timestamp";

/// Whether `row`, read with [`PLANTED_COLUMNS`], is a row a transaction's
/// PREPARE planted for a key that held no item, still under its marker. A
/// transacted commit writes `last_committed_txn_timestamp`, so a row that
/// carries it holds a committed item: one a transaction committed before
/// another set its marker, or one an earlier release committed without
/// clearing `created_to_prepare` (the rule of `fetch_row_for_transaction`).
///
/// # Errors
///
/// A row read without [`PLANTED_COLUMNS`] is an error, so a read that drops
/// them fails instead of answering a planted row as an item.
pub(super) fn planted_by_prepare(row: &Row) -> Result<bool, StorageError> {
    let column = |name: &str| {
        if row.contains_column(name) {
            Ok(())
        } else {
            Err(StorageError::Internal(format!(
                "a base-table read did not select {name}"
            )))
        }
    };
    column("prepared_txn_id")?;
    column("created_to_prepare")?;
    column("last_committed_txn_timestamp")?;
    let marker: Option<uuid::Uuid> = row.get_by_name("prepared_txn_id").ok().flatten();
    let planted: Option<bool> = row.get_by_name("created_to_prepare").ok().flatten();
    let committed: Option<i64> = row
        .get_by_name("last_committed_txn_timestamp")
        .ok()
        .flatten();
    Ok(marker.is_some() && planted == Some(true) && committed.is_none())
}

/// The item of `row`, or the key of a held row.
pub(super) fn read_row_item(row: &ReadRow) -> &Item {
    match row {
        ReadRow::Item(item) | ReadRow::Held(item) => item,
    }
}

/// The items `rows` hold, in order, without the rows that hold no item.
pub(super) fn row_items(rows: &[Row], context: &str) -> Result<Vec<Item>, StorageError> {
    rows.iter()
        .map(|row| row_item(row, context))
        .filter_map(Result::transpose)
        .collect()
}

/// The rows `rows` hold, in order, without the rows that hold no item. A
/// base-table read (`marked`, with [`PLANTED_COLUMNS`]) answers each row as
/// [`MarkedRows::read`] does; a key a transaction holds is a
/// [`ReadRow::Held`] row.
pub(super) async fn marked_items(
    rows: &[Row],
    marked: Option<(&mut MarkedRows<'_>, &TableKeyInfo)>,
    context: &str,
) -> Result<Vec<ReadRow>, StorageError> {
    let Some((marked, key_info)) = marked else {
        return Ok(row_items(rows, context)?
            .into_iter()
            .map(ReadRow::Item)
            .collect());
    };
    let mut items = Vec::with_capacity(rows.len());
    for row in rows {
        match marked.read(key_info, row).await? {
            RowRead::Item(item) => items.push(ReadRow::Item(item)),
            RowRead::Held(key) => items.push(ReadRow::Held(key)),
            RowRead::Empty => {}
        }
    }
    Ok(items)
}

/// Whether `row`, read with `writetime(item_data) AS written`, holds an item.
pub(super) fn row_written(row: &Row) -> Result<bool, StorageError> {
    let written: Option<i64> = row
        .get_by_name("written")
        .map_err(|error| StorageError::Internal(format!("query parse written failed: {error}")))?;
    Ok(written.is_some())
}

/// The position of a base-table row, to read on after it: its partition key
/// text, and its sort key as a clustering predicate when the row has one. A
/// static-only row has no sort key, and neither does a hash-only table's row.
pub(super) fn row_position(
    row: &Row,
    sk_type: Option<ScalarAttributeType>,
) -> Result<Position, StorageError> {
    let pk: Option<String> = row
        .get_by_name("pk")
        .map_err(|error| StorageError::Internal(format!("scan parse row key failed: {error}")))?;
    let pk = pk.ok_or_else(|| StorageError::Internal("scan row without pk".to_owned()))?;
    let Some(sk_type) = sk_type else {
        return Ok((pk, None));
    };
    let col = sk_column(sk_type);
    let clustering = row_sort_key(row, sk_type)?.map(|v| (format!("{col} > ?"), vec![v]));
    Ok((pk, clustering))
}

/// The sort key of a base-table row of a table whose sort key has type
/// `sk_type`, as a bind value; `None` for a static-only row.
pub(super) fn row_sort_key(
    row: &Row,
    sk_type: ScalarAttributeType,
) -> Result<Option<Value>, StorageError> {
    let parse =
        |error: CdrsError| StorageError::Internal(format!("parse row sort key failed: {error}"));
    let col = sk_column(sk_type);
    Ok(match sk_type {
        ScalarAttributeType::S => IntoRustByName::<String>::get_by_name(row, col)
            .map_err(parse)?
            .map(Value::from),
        ScalarAttributeType::N => IntoRustByName::<Decimal>::get_by_name(row, col)
            .map_err(parse)?
            .map(Value::from),
        ScalarAttributeType::B => IntoRustByName::<Blob>::get_by_name(row, col)
            .map_err(parse)?
            .map(Value::from),
    })
}

/// Runs one read at the consistency level of [`Stmt::Read`] and returns its
/// rows, keeping the driver's error.
pub(super) async fn rows_of(
    session: &Arc<CassandraSession>,
    query: &str,
    values: Vec<Value>,
    context: &'static str,
) -> Result<Vec<Row>, (&'static str, CdrsError)> {
    if let Some(error) = crate::test_hooks::read_timeout(query) {
        return Err((context, error));
    }
    let result = session
        .run(Stmt::Read, query, QueryValues::SimpleValues(values))
        .await
        .map_err(|e| (context, e))?;
    let body = result.response_body().map_err(|e| (context, e))?;
    Ok(body.into_rows().unwrap_or_default())
}

/// The error of a read of [`rows_of`] that failed with `error`, as
/// `query_rows` maps it.
pub(super) fn read_failed(context: &str, error: &CdrsError) -> StorageError {
    tracing::error!("{context} query failed: {error}");
    StorageError::from_driver(format!("{context}: {error}"), Stmt::Read, error)
}

/// Up to `limit` rows of a scan within the inclusive `token_bounds` (the
/// whole ring when `None`). With no `position`, the rows from the lower
/// bound. Else the rows after `position`: the rest of its partition past its
/// clustering predicate (query 1, when it has one), then the partitions after
/// it in token order up to the upper bound (query 2).
pub(super) async fn scan_rows(
    session: &Arc<CassandraSession>,
    select_prefix: &str,
    position: Option<&Position>,
    token_bounds: Option<(i64, i64)>,
    limit: usize,
) -> Result<Vec<Row>, (&'static str, CdrsError)> {
    let Some((pk_text, clustering)) = position else {
        let (bounds, values) = match token_bounds {
            Some((lo, hi)) => (
                " WHERE token(pk) >= ? AND token(pk) <= ?",
                vec![Value::from(lo), Value::from(hi)],
            ),
            None => ("", Vec::new()),
        };
        let query = format!("{select_prefix}{bounds} LIMIT {limit}");
        return rows_of(session, &query, values, "scan_first_page").await;
    };
    let mut all_rows = Vec::new();

    if let Some((clustering_predicate, clustering_binds)) = clustering {
        let query1 =
            format!("{select_prefix} WHERE pk = ? AND {clustering_predicate} LIMIT {limit}");
        let mut values: Vec<Value> = Vec::with_capacity(1 + clustering_binds.len());
        values.push(Value::from(pk_text.as_str()));
        values.extend(clustering_binds.iter().cloned());
        all_rows.extend(rows_of(session, &query1, values, "scan_finish_partition").await?);
    }

    if all_rows.len() < limit {
        let remaining = limit - all_rows.len();
        let token_clause = if token_bounds.is_some() {
            " AND token(pk) <= ?"
        } else {
            ""
        };
        let query2 =
            format!("{select_prefix} WHERE token(pk) > token(?){token_clause} LIMIT {remaining}");
        let mut values: Vec<Value> = vec![Value::from(pk_text.as_str())];
        if let Some((_, hi)) = token_bounds {
            values.push(Value::from(hi));
        }
        all_rows.extend(rows_of(session, &query2, values, "scan_next_partitions").await?);
    }

    Ok(all_rows)
}

/// Runs `read` with `*limit` rows. A read Cassandra refuses with a read
/// failure, or that times out (`ReadTimeout`), runs again with half the
/// rows, down to one; `*limit` ends as the size that was read and `*ceiling`
/// is lowered to it, so the reads after it do not grow back past it.
/// `*timeouts` counts the reads of the call that timed out; only the first
/// of them logs a warning, because a call can time out once at each size.
/// A read that still times out at one row is `StorageError::Transient`,
/// which the engine answers with 503: the read wrote nothing, and the same
/// read answers once the node is less loaded.
pub(super) async fn read_halving<F, Fut>(
    limit: &mut usize,
    ceiling: &mut usize,
    timeouts: &mut usize,
    mut read: F,
) -> Result<Vec<Row>, StorageError>
where
    F: FnMut(usize) -> Fut,
    Fut: Future<Output = Result<Vec<Row>, (&'static str, CdrsError)>>,
{
    loop {
        match read(*limit).await {
            Ok(rows) => return Ok(rows),
            Err((context, CdrsError::Server { body, .. }))
                if *limit > 1
                    && matches!(
                        body.ty,
                        ErrorType::ReadFailure(_) | ErrorType::ReadTimeout(_)
                    ) =>
            {
                let timeout = matches!(body.ty, ErrorType::ReadTimeout(_));
                let kind = if timeout {
                    "read timeout"
                } else {
                    "read failure"
                };
                let line = format!(
                    "{context}: {kind} ({}), reading again with half the rows",
                    body.message
                );
                if timeout && *timeouts > 0 {
                    tracing::debug!(rows = *limit, "{line}");
                } else {
                    tracing::warn!(rows = *limit, "{line}");
                }
                *timeouts += usize::from(timeout);
                *limit /= 2;
                *ceiling = *limit;
            }
            Err((context, error)) => {
                let timed_out = matches!(
                    &error,
                    CdrsError::Server { body, .. } if matches!(body.ty, ErrorType::ReadTimeout(_))
                );
                return Err(match read_failed(context, &error) {
                    StorageError::Internal(text) if timed_out => StorageError::Transient(text),
                    other => other,
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_hooks::read_error;

    /// `read_halving` from 1,025 rows, over a read that answers the error
    /// `code` when it asks for more than `answers` rows: the sizes it asks
    /// for, the size and the ceiling it leaves, the timeouts it counts, and
    /// what it answers. A read that times out at every size answers the
    /// retryable class at one row (#1624), and one that fails at every size
    /// an internal error.
    #[tokio::test]
    async fn a_read_that_fails_or_times_out_runs_again_with_half_the_rows() {
        let halving: &[usize] = &[1025, 512, 256, 128, 64, 32, 16, 8, 4, 2, 1];
        // (error code, most rows that answer, sizes asked, timeouts, answer)
        let cases: [(i32, usize, &[usize], usize, &str); 4] = [
            (0x1200, 64, &halving[..5], 4, "rows"),
            (0x1300, 512, &halving[..2], 0, "rows"),
            (0x1200, 0, halving, 10, "Transient"),
            (0x1300, 0, halving, 0, "Internal"),
        ];
        for (code, answers, sizes, want_timeouts, want) in cases {
            let (mut limit, mut ceiling, mut timeouts, mut asked) = (1025, 1025, 0, Vec::new());
            let result = read_halving(&mut limit, &mut ceiling, &mut timeouts, |size| {
                asked.push(size);
                let answer = if size <= answers {
                    Ok(Vec::new())
                } else {
                    Err(("read", read_error(code)))
                };
                async move { answer }
            })
            .await;
            let answer = match result {
                Ok(_) => "rows",
                Err(StorageError::Transient(_)) => "Transient",
                Err(StorageError::Internal(_)) => "Internal",
                Err(error) => panic!("{code:#x}: {error:?}"),
            };
            let last = *sizes.last().expect("a size");
            assert_eq!(
                (asked.as_slice(), limit, ceiling, timeouts, answer),
                (sizes, last, last, want_timeouts, want),
                "{code:#x}"
            );
        }
    }
}
