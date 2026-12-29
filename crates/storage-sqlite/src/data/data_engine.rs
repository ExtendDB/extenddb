// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DataEngine` trait implementation for `SqliteEngine`.
//!
//! Each method clones its borrowed arguments into owned values and delegates to
//! the corresponding `*_impl` method inside a boxed future. The transact-write
//! path rebuilds borrowed `TransactWriteOp`s from owned components inside the
//! future, since the trait's borrowed ops cannot outlive the call.

use extenddb_core::expression::{Expr, ExpressionMaps, KeyCondition, UpdateAction};
use extenddb_core::types::{Item, ReturnValuesOnConditionCheckFailure, TableKeyInfo};
use extenddb_storage::error::StorageError;
use extenddb_storage::{
    DataEngine, IdempotencyKey, ReadOptions, StreamCapture, TransactGetOp, TransactWriteImages,
    TransactWriteOp,
};
use futures::future::BoxFuture;

use crate::store::SqliteEngine;

/// Answer a statement that found the table's data table gone as a missing table.
///
/// The key info was read while the catalog row was `ACTIVE` or `DELETING`, and
/// `DeleteTable` dropped the data table before the statement ran. SQLite
/// reports the dropped table as `no such table`. DynamoDB answers a request on
/// a table that is gone with `ResourceNotFoundException`, so the error is
/// `TableNotFound` here rather than an internal error. Only this backend's data
/// and index tables, all named `_ddb_<id>`, are matched, as PostgreSQL's
/// `data_table_missing` matches its own. A data-plane statement also names the
/// shared `stream_shards`, `stream_records`, `gsi_pending` and
/// `vector_index_holds` tables; one of those missing is a catalog that lacks a
/// migration, not a table that is gone, so it stays an internal error and is
/// logged with its name.
fn dropped_table_as_not_found(key_info: &TableKeyInfo, e: StorageError) -> StorageError {
    if data_table_missing(&e) {
        StorageError::TableNotFound(key_info.table_name.clone())
    } else {
        e
    }
}

/// Whether an error is SQLite's `no such table` for a `_ddb_<id>` data or
/// index table. SQLite names the table as the statement wrote it, with or
/// without the `main.` schema.
fn data_table_missing(e: &StorageError) -> bool {
    matches!(e, StorageError::Internal(msg)
        if msg.contains("no such table: _ddb_") || msg.contains("no such table: main._ddb_"))
}

/// The transaction form of [`dropped_table_as_not_found`]: a transaction's
/// statements name every table in it, so the first operation's table stands
/// for the request. DynamoDB answers a transaction on a table that is gone
/// with `ResourceNotFoundException` without naming the table.
fn transaction_dropped_table_as_not_found(
    first: Option<&TableKeyInfo>,
    e: StorageError,
) -> StorageError {
    match first {
        Some(key_info) => dropped_table_as_not_found(key_info, e),
        None => e,
    }
}

fn transact_write_op_key_info<'a>(op: &'a TransactWriteOp<'_>) -> &'a TableKeyInfo {
    match op {
        TransactWriteOp::Put { key_info, .. }
        | TransactWriteOp::Delete { key_info, .. }
        | TransactWriteOp::Update { key_info, .. }
        | TransactWriteOp::ConditionCheck { key_info, .. } => key_info,
    }
}

impl DataEngine for SqliteEngine {
    /// Declares vector support by handing over the implementation. `Some(self)`
    /// only compiles because `SqliteEngine` implements `VectorSearchEngine`, so
    /// this cannot claim a capability the backend does not have.
    fn as_vector_search(&self) -> Option<&dyn extenddb_storage::VectorSearchEngine> {
        Some(self)
    }

    fn put_item(
        &self,
        key_info: &TableKeyInfo,
        item: Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
        let key_info = key_info.clone();
        let condition = condition.cloned();
        let maps = maps.clone();
        let stream = stream.cloned();
        Box::pin(async move {
            self.put_item_impl(
                &key_info,
                item,
                return_old,
                condition.as_ref(),
                &maps,
                stream.as_ref(),
            )
            .await
            .map_err(|e| dropped_table_as_not_found(&key_info, e))
        })
    }

    /// SQLite holds a single copy of the data, so `_opts.consistent_read`
    /// selects nothing here: every read is served from that copy.
    fn get_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        _opts: ReadOptions,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
        let key_info = key_info.clone();
        let key = key.clone();
        Box::pin(async move {
            self.get_item_impl(&key_info, &key)
                .await
                .map_err(|e| dropped_table_as_not_found(&key_info, e))
        })
    }

    fn delete_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
        let key_info = key_info.clone();
        let key = key.clone();
        let condition = condition.cloned();
        let maps = maps.clone();
        let stream = stream.cloned();
        Box::pin(async move {
            self.delete_item_impl(
                &key_info,
                &key,
                return_old,
                condition.as_ref(),
                &maps,
                stream.as_ref(),
            )
            .await
            .map_err(|e| dropped_table_as_not_found(&key_info, e))
        })
    }

    fn update_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        actions: &[UpdateAction],
        return_old: bool,
        return_new: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, Result<(Option<Item>, Option<Item>), StorageError>> {
        let key_info = key_info.clone();
        let key = key.clone();
        let actions = actions.to_vec();
        let condition = condition.cloned();
        let maps = maps.clone();
        let stream = stream.cloned();
        Box::pin(async move {
            self.update_item_impl(
                &key_info,
                &key,
                &actions,
                return_old,
                return_new,
                condition.as_ref(),
                &maps,
                stream.as_ref(),
            )
            .await
            .map_err(|e| dropped_table_as_not_found(&key_info, e))
        })
    }

    /// `_opts`: see `get_item`.
    fn query(
        &self,
        key_info: &TableKeyInfo,
        key_condition: &KeyCondition,
        maps: &ExpressionMaps,
        forward: bool,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        index_name: Option<&str>,
        _opts: ReadOptions,
    ) -> BoxFuture<'_, Result<(Vec<Item>, Option<Item>), StorageError>> {
        let key_info = key_info.clone();
        let key_condition = key_condition.clone();
        let maps = maps.clone();
        let exclusive_start_key = exclusive_start_key.cloned();
        let index_name = index_name.map(str::to_owned);
        Box::pin(async move {
            self.query_impl(
                &key_info,
                &key_condition,
                &maps,
                forward,
                limit,
                exclusive_start_key.as_ref(),
                index_name.as_deref(),
            )
            .await
            .map_err(|e| dropped_table_as_not_found(&key_info, e))
        })
    }

    /// `_opts`: see `get_item`.
    fn scan(
        &self,
        key_info: &TableKeyInfo,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        segment: Option<i64>,
        total_segments: Option<i64>,
        index_name: Option<&str>,
        _opts: ReadOptions,
    ) -> BoxFuture<'_, Result<(Vec<Item>, Option<Item>), StorageError>> {
        let key_info = key_info.clone();
        let exclusive_start_key = exclusive_start_key.cloned();
        let index_name = index_name.map(str::to_owned);
        Box::pin(async move {
            self.scan_impl(
                &key_info,
                limit,
                exclusive_start_key.as_ref(),
                segment,
                total_segments,
                index_name.as_deref(),
            )
            .await
            .map_err(|e| dropped_table_as_not_found(&key_info, e))
        })
    }

    fn scan_key_in_segment(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        segment: i64,
        total_segments: i64,
        _index_name: Option<&str>,
    ) -> BoxFuture<'_, Result<bool, StorageError>> {
        let answer = Self::scan_key_in_segment_impl(key_info, key, segment, total_segments);
        Box::pin(std::future::ready(answer))
    }

    fn transact_get_items(
        &self,
        ops: &[TransactGetOp<'_>],
    ) -> BoxFuture<'_, Result<Vec<Option<Item>>, StorageError>> {
        let owned: Vec<(TableKeyInfo, Item)> = ops
            .iter()
            .map(|op| (op.key_info.clone(), op.key.clone()))
            .collect();
        Box::pin(async move {
            let borrowed: Vec<TransactGetOp> = owned
                .iter()
                .map(|(key_info, key)| TransactGetOp { key_info, key })
                .collect();
            let first = owned.first().map(|(key_info, _)| key_info);
            self.transact_get_items_impl(&borrowed)
                .await
                .map_err(|e| transaction_dropped_table_as_not_found(first, e))
        })
    }

    fn transact_write_items(
        &self,
        ops: &[TransactWriteOp<'_>],
        idempotency: Option<IdempotencyKey<'_>>,
    ) -> BoxFuture<'_, Result<TransactWriteImages, StorageError>> {
        let owned: Vec<OwnedWriteOp> = ops.iter().map(OwnedWriteOp::from_op).collect();
        let idempotency = idempotency.map(|k| {
            (
                k.account_id.to_owned(),
                k.token.to_owned(),
                k.fingerprint.to_owned(),
            )
        });
        Box::pin(async move {
            let borrowed: Vec<TransactWriteOp> = owned.iter().map(OwnedWriteOp::as_op).collect();
            let first = borrowed.first().map(transact_write_op_key_info);
            self.transact_write_items_impl(
                &borrowed,
                idempotency.as_ref().map(|(a, t, f)| IdempotencyKey {
                    account_id: a,
                    token: t,
                    fingerprint: f,
                }),
            )
            .await
            .map_err(|e| transaction_dropped_table_as_not_found(first, e))
        })
    }

    fn record_cancelled_idempotency_token(
        &self,
        idempotency: IdempotencyKey<'_>,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        let (a, t, f) = (
            idempotency.account_id.to_owned(),
            idempotency.token.to_owned(),
            idempotency.fingerprint.to_owned(),
        );
        Box::pin(async move {
            self.record_cancelled_idempotency_token_impl(&a, &t, &f)
                .await
        })
    }

    fn cleanup_expired_idempotency_tokens(
        &self,
        max_age_seconds: i64,
    ) -> BoxFuture<'_, Result<u64, StorageError>> {
        Box::pin(async move {
            self.cleanup_expired_idempotency_tokens_impl(max_age_seconds)
                .await
        })
    }
}

/// Owned form of a `TransactWriteOp`, so the borrowed ops can be reconstructed
/// inside the `'static` future.
enum OwnedWriteOp {
    Put {
        key_info: TableKeyInfo,
        item: Item,
        condition: Option<Expr>,
        maps: ExpressionMaps,
        rv: ReturnValuesOnConditionCheckFailure,
        stream: Option<StreamCapture>,
    },
    Delete {
        key_info: TableKeyInfo,
        key: Item,
        condition: Option<Expr>,
        maps: ExpressionMaps,
        rv: ReturnValuesOnConditionCheckFailure,
        stream: Option<StreamCapture>,
    },
    Update {
        key_info: TableKeyInfo,
        key: Item,
        actions: Vec<UpdateAction>,
        condition: Option<Expr>,
        maps: ExpressionMaps,
        rv: ReturnValuesOnConditionCheckFailure,
        stream: Option<StreamCapture>,
    },
    ConditionCheck {
        key_info: TableKeyInfo,
        key: Item,
        condition: Expr,
        maps: ExpressionMaps,
        rv: ReturnValuesOnConditionCheckFailure,
    },
}

impl OwnedWriteOp {
    fn from_op(op: &TransactWriteOp<'_>) -> Self {
        match op {
            TransactWriteOp::Put {
                key_info,
                item,
                condition,
                maps,
                return_values_on_ccf,
                stream,
            } => Self::Put {
                key_info: (*key_info).clone(),
                item: (*item).clone(),
                condition: condition.cloned(),
                maps: (*maps).clone(),
                rv: *return_values_on_ccf,
                stream: stream.clone(),
            },
            TransactWriteOp::Delete {
                key_info,
                key,
                condition,
                maps,
                return_values_on_ccf,
                stream,
            } => Self::Delete {
                key_info: (*key_info).clone(),
                key: (*key).clone(),
                condition: condition.cloned(),
                maps: (*maps).clone(),
                rv: *return_values_on_ccf,
                stream: stream.clone(),
            },
            TransactWriteOp::Update {
                key_info,
                key,
                actions,
                condition,
                maps,
                return_values_on_ccf,
                stream,
            } => Self::Update {
                key_info: (*key_info).clone(),
                key: (*key).clone(),
                actions: actions.to_vec(),
                condition: condition.cloned(),
                maps: (*maps).clone(),
                rv: *return_values_on_ccf,
                stream: stream.clone(),
            },
            TransactWriteOp::ConditionCheck {
                key_info,
                key,
                condition,
                maps,
                return_values_on_ccf,
            } => Self::ConditionCheck {
                key_info: (*key_info).clone(),
                key: (*key).clone(),
                condition: (*condition).clone(),
                maps: (*maps).clone(),
                rv: *return_values_on_ccf,
            },
        }
    }

    fn as_op(&self) -> TransactWriteOp<'_> {
        match self {
            Self::Put {
                key_info,
                item,
                condition,
                maps,
                rv,
                stream,
            } => TransactWriteOp::Put {
                key_info,
                item,
                condition: condition.as_ref(),
                maps,
                return_values_on_ccf: *rv,
                stream: stream.clone(),
            },
            Self::Delete {
                key_info,
                key,
                condition,
                maps,
                rv,
                stream,
            } => TransactWriteOp::Delete {
                key_info,
                key,
                condition: condition.as_ref(),
                maps,
                return_values_on_ccf: *rv,
                stream: stream.clone(),
            },
            Self::Update {
                key_info,
                key,
                actions,
                condition,
                maps,
                rv,
                stream,
            } => TransactWriteOp::Update {
                key_info,
                key,
                actions,
                condition: condition.as_ref(),
                maps,
                return_values_on_ccf: *rv,
                stream: stream.clone(),
            },
            Self::ConditionCheck {
                key_info,
                key,
                condition,
                maps,
                rv,
            } => TransactWriteOp::ConditionCheck {
                key_info,
                key,
                condition,
                maps,
                return_values_on_ccf: *rv,
            },
        }
    }
}

#[cfg(test)]
mod dropped_table_tests {
    use super::*;

    fn key_info() -> TableKeyInfo {
        TableKeyInfo {
            table_name: "t".to_owned(),
            ..TableKeyInfo::default()
        }
    }

    /// The table's own data or index table gone: the table is gone.
    #[test]
    fn a_missing_ddb_table_is_a_missing_table() {
        for msg in [
            "error returned from database: (code: 1) no such table: _ddb_0b0e",
            "error returned from database: (code: 1) no such table: main._ddb_0b0e",
        ] {
            let e = dropped_table_as_not_found(&key_info(), StorageError::Internal(msg.to_owned()));
            assert!(
                matches!(e, StorageError::TableNotFound(ref n) if n == "t"),
                "{msg}: {e:?}"
            );
        }
    }

    /// A shared table missing is a catalog without a migration, not a table
    /// that is gone: it stays an internal error with the table's name.
    #[test]
    fn a_missing_shared_table_stays_internal() {
        for table in [
            "stream_shards",
            "stream_records",
            "gsi_pending",
            "vector_index_holds",
        ] {
            let msg = format!("error returned from database: (code: 1) no such table: {table}");
            let e = dropped_table_as_not_found(&key_info(), StorageError::Internal(msg.clone()));
            assert!(
                matches!(e, StorageError::Internal(ref m) if m == &msg),
                "{table}: {e:?}"
            );
        }
    }
}
