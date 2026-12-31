// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DataEngine` trait implementation for Cassandra.
//! TODO: Implement data operations.

use extenddb_core::expression::{Expr, ExpressionMaps, KeyCondition, UpdateAction};
use extenddb_core::types::AttributeValue;
use extenddb_core::types::TableKeyInfo;
use extenddb_storage::error::StorageError;
use extenddb_storage::{
    DataEngine, IdempotencyKey, ReadOptions, StreamCapture, TransactGetOp, TransactWriteOp,
};
use futures::future::BoxFuture;
use std::collections::BTreeMap;

use crate::CassandraEngine;

/// Tag of a ConditionCheck member in `transact_write_items`, which writes
/// nothing.
const CONDITION_CHECK: u8 = 3;

type Item = BTreeMap<String, AttributeValue>;

impl DataEngine for CassandraEngine {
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
            let result = self
                .put_item_impl(
                    &key_info,
                    item,
                    return_old,
                    condition.as_ref(),
                    &maps,
                    stream.as_ref(),
                )
                .await;
            self.table_gone(&[&key_info], result).await
        })
    }

    /// `_opts.consistent_read` is accepted and not acted on. Every item read
    /// runs at `LOCAL_QUORUM`, and the base-row writes (the plain writes, and
    /// the commit of the OCC and put-if-absent lightweight transactions, whose
    /// Paxos round runs at `LOCAL_SERIAL`) are acknowledged at `LOCAL_QUORUM`
    /// (`cassandra_util::Stmt`), so, with the node and host clocks in sync
    /// (`docs/cassandra-setup.md`), a read in the local datacenter sees every
    /// acknowledged write and both values are met by ignoring the flag.
    /// `false` is not stepped down to `LOCAL_ONE`; a routing change would read
    /// `false` at `LOCAL_ONE` and keep `true` at `LOCAL_QUORUM`.
    fn get_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        _opts: ReadOptions,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
        let key_info = key_info.clone();
        let key = key.clone();
        Box::pin(async move {
            let result = self.get_item_impl(&key_info, &key).await;
            self.table_gone(&[&key_info], result).await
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
            let result = self
                .delete_item_impl(
                    &key_info,
                    &key,
                    return_old,
                    condition.as_ref(),
                    &maps,
                    stream.as_ref(),
                )
                .await;
            self.table_gone(&[&key_info], result).await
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
            let result = self
                .update_item_impl(
                    &key_info,
                    &key,
                    &actions,
                    return_old,
                    return_new,
                    condition.as_ref(),
                    &maps,
                    stream.as_ref(),
                )
                .await;
            self.table_gone(&[&key_info], result).await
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
        let index_name = index_name.map(ToOwned::to_owned);
        Box::pin(async move {
            let result = self
                .query_impl(
                    &key_info,
                    &key_condition,
                    &maps,
                    forward,
                    limit,
                    exclusive_start_key.as_ref(),
                    index_name.as_deref(),
                )
                .await;
            let (rows, last_key) = self.table_gone(&[&key_info], result).await?;
            Ok((extenddb_storage::read_rows::items_of(rows), last_key))
        })
    }

    /// `_opts`: see `get_item`.
    fn query_rows(
        &self,
        key_info: &TableKeyInfo,
        key_condition: &KeyCondition,
        maps: &ExpressionMaps,
        forward: bool,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        index_name: Option<&str>,
        _opts: ReadOptions,
    ) -> BoxFuture<'_, extenddb_storage::ReadRowsResult> {
        let key_info = key_info.clone();
        let key_condition = key_condition.clone();
        let maps = maps.clone();
        let exclusive_start_key = exclusive_start_key.cloned();
        let index_name = index_name.map(ToOwned::to_owned);
        Box::pin(async move {
            let result = self
                .query_impl(
                    &key_info,
                    &key_condition,
                    &maps,
                    forward,
                    limit,
                    exclusive_start_key.as_ref(),
                    index_name.as_deref(),
                )
                .await;
            self.table_gone(&[&key_info], result).await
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
        let index_name = index_name.map(ToOwned::to_owned);
        Box::pin(async move {
            let result = self
                .scan_impl(
                    &key_info,
                    limit,
                    exclusive_start_key.as_ref(),
                    segment,
                    total_segments,
                    index_name.as_deref(),
                )
                .await;
            self.table_gone(&[&key_info], result).await
        })
    }

    /// `_opts`: see `get_item`.
    fn scan_rows(
        &self,
        key_info: &TableKeyInfo,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        segment: Option<i64>,
        total_segments: Option<i64>,
        index_name: Option<&str>,
        _opts: ReadOptions,
    ) -> BoxFuture<'_, extenddb_storage::ReadRowsResult> {
        let key_info = key_info.clone();
        let exclusive_start_key = exclusive_start_key.cloned();
        let index_name = index_name.map(ToOwned::to_owned);
        Box::pin(async move {
            let result = self
                .scan_rows_impl(
                    &key_info,
                    limit,
                    exclusive_start_key.as_ref(),
                    segment,
                    total_segments,
                    index_name.as_deref(),
                )
                .await;
            self.table_gone(&[&key_info], result).await
        })
    }

    fn scan_key_in_segment(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        segment: i64,
        total_segments: i64,
        index_name: Option<&str>,
    ) -> BoxFuture<'_, Result<bool, StorageError>> {
        let key_info = key_info.clone();
        let key = key.clone();
        let index_name = index_name.map(ToOwned::to_owned);
        Box::pin(async move {
            let result = self
                .scan_key_in_segment_impl(
                    &key_info,
                    &key,
                    segment,
                    total_segments,
                    index_name.as_deref(),
                )
                .await;
            self.table_gone(&[&key_info], result).await
        })
    }

    fn transact_get_items(
        &self,
        ops: &[TransactGetOp<'_>],
    ) -> BoxFuture<'_, Result<Vec<Option<Item>>, StorageError>> {
        let owned: Vec<_> = ops
            .iter()
            .map(|op| (op.key_info.clone(), op.key.clone()))
            .collect();
        Box::pin(async move {
            let borrowed: Vec<TransactGetOp> = owned
                .iter()
                .map(|(key_info, key)| TransactGetOp { key_info, key })
                .collect();
            let result = self.transact_get_items_impl(&borrowed).await;
            let infos: Vec<_> = owned.iter().map(|(key_info, _)| key_info).collect();
            self.table_gone(&infos, result).await
        })
    }

    fn transact_write_items(
        &self,
        ops: &[TransactWriteOp<'_>],
        idempotency: Option<IdempotencyKey<'_>>,
    ) -> BoxFuture<'_, Result<extenddb_storage::TransactWriteImages, StorageError>> {
        let owned_ops: Vec<_> = ops
            .iter()
            .map(|op| match op {
                TransactWriteOp::Put {
                    key_info,
                    item,
                    condition,
                    maps,
                    return_values_on_ccf,
                    stream,
                } => (
                    0u8,
                    (*key_info).clone(),
                    (*item).clone(),
                    None::<Item>,
                    Vec::new(),
                    condition.cloned(),
                    None::<Expr>,
                    (*maps).clone(),
                    *return_values_on_ccf,
                    stream.clone(),
                ),
                TransactWriteOp::Delete {
                    key_info,
                    key,
                    condition,
                    maps,
                    return_values_on_ccf,
                    stream,
                } => (
                    1u8,
                    (*key_info).clone(),
                    (*key).clone(),
                    None::<Item>,
                    Vec::new(),
                    condition.cloned(),
                    None::<Expr>,
                    (*maps).clone(),
                    *return_values_on_ccf,
                    stream.clone(),
                ),
                TransactWriteOp::Update {
                    key_info,
                    key,
                    actions,
                    condition,
                    maps,
                    return_values_on_ccf,
                    stream,
                } => (
                    2u8,
                    (*key_info).clone(),
                    (*key).clone(),
                    None::<Item>,
                    actions.to_vec(),
                    condition.cloned(),
                    None::<Expr>,
                    (*maps).clone(),
                    *return_values_on_ccf,
                    stream.clone(),
                ),
                TransactWriteOp::ConditionCheck {
                    key_info,
                    key,
                    condition,
                    maps,
                    return_values_on_ccf,
                } => (
                    CONDITION_CHECK,
                    (*key_info).clone(),
                    (*key).clone(),
                    None::<Item>,
                    Vec::new(),
                    None::<Expr>,
                    Some((*condition).clone()),
                    (*maps).clone(),
                    *return_values_on_ccf,
                    None,
                ),
            })
            .collect();
        let idempotency = idempotency.map(|key| {
            (
                key.account_id.to_owned(),
                key.token.to_owned(),
                key.fingerprint.to_owned(),
            )
        });

        Box::pin(async move {
            let borrowed_ops: Vec<TransactWriteOp> = owned_ops
                .iter()
                .map(
                    |(
                        tag,
                        key_info,
                        item_or_key,
                        _,
                        actions,
                        condition,
                        cc_condition,
                        maps,
                        rv,
                        stream,
                    )| {
                        match tag {
                            0 => TransactWriteOp::Put {
                                key_info,
                                item: item_or_key,
                                condition: condition.as_ref(),
                                maps,
                                return_values_on_ccf: *rv,
                                stream: stream.clone(),
                            },
                            1 => TransactWriteOp::Delete {
                                key_info,
                                key: item_or_key,
                                condition: condition.as_ref(),
                                maps,
                                return_values_on_ccf: *rv,
                                stream: stream.clone(),
                            },
                            2 => TransactWriteOp::Update {
                                key_info,
                                key: item_or_key,
                                actions,
                                condition: condition.as_ref(),
                                maps,
                                return_values_on_ccf: *rv,
                                stream: stream.clone(),
                            },
                            &CONDITION_CHECK => TransactWriteOp::ConditionCheck {
                                key_info,
                                key: item_or_key,
                                condition: cc_condition.as_ref().unwrap(),
                                maps,
                                return_values_on_ccf: *rv,
                            },
                            _ => unreachable!(),
                        }
                    },
                )
                .collect();
            if let Some((idempotency_account, _, _)) = idempotency.as_ref() {
                let operation_account = borrowed_ops.first().map(|op| match op {
                    TransactWriteOp::Put { key_info, .. }
                    | TransactWriteOp::Delete { key_info, .. }
                    | TransactWriteOp::Update { key_info, .. }
                    | TransactWriteOp::ConditionCheck { key_info, .. } => {
                        key_info.account_id.as_str()
                    }
                });
                if operation_account.is_some_and(|account| account != idempotency_account) {
                    return Err(StorageError::Validation(
                        "Idempotency account does not match transaction account".to_owned(),
                    ));
                }
            }
            let committed = std::sync::atomic::AtomicBool::new(false);
            let result = self
                .transact_write_items_impl(
                    &borrowed_ops,
                    idempotency.as_ref().map(|(account, token, fingerprint)| {
                        (account.as_str(), token.as_str(), fingerprint.as_str())
                    }),
                    &committed,
                )
                .await;
            let infos: Vec<_> = owned_ops.iter().map(|op| &op.1).collect();
            // Past the commit point a member can be stored, and a not-found
            // answer claims that nothing was written. The error stands unless
            // every member that writes is on a dropped table. Only an error a
            // drop can cause pays for the schema reads.
            if committed.load(std::sync::atomic::Ordering::Relaxed)
                && matches!(&result, Err(error) if super::may_be_dropped(error))
            {
                for (_, key_info, ..) in owned_ops.iter().filter(|op| op.0 != CONDITION_CHECK) {
                    if self.data_table_exists(key_info).await {
                        return result;
                    }
                }
            }
            self.table_gone(&infos, result).await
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
        _cutoff_ms: i64,
    ) -> BoxFuture<'_, Result<u64, StorageError>> {
        Box::pin(async move { Ok(0) })
    }
}
