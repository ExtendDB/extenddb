// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the rollback of a cancelled TransactWriteItems on a
//! key with no item, where the rollback releases the marker that PREPARE
//! wrote.

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{AttributeValue, ReturnValuesOnConditionCheckFailure};
use extenddb_storage::{DataEngine, TransactWriteOp};

use crate::helpers::{TestTable, setup_engine};

/// A write to a key after `test_transact_write_rollback_delete_missing_item`
/// cancels a transaction on it.
#[derive(Debug)]
enum WriteAfterRollback {
    PutItem,
    UpdateItem,
    DeleteItem,
    TransactPut,
}

/// Rollback of an unconditional Delete of a missing item. PREPARE marks the
/// key, a ConditionCheck on another key cancels the transaction, and the key
/// must be left as it was: GetItem finds no item and the next write succeeds.
/// Each write runs on a key of its own, on a table without a sort key and on
/// a table with one.
#[tokio::test]
async fn test_transact_write_rollback_delete_missing_item() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use crate::transact_write_stream_records::{attribute_exists_id, set_val_action};
    use extenddb_storage::error::StorageError;

    let engine = setup_engine().await;
    let maps = ExpressionMaps::default();
    let exists = attribute_exists_id();
    let (actions, set_maps) = set_val_action("after");
    for has_sort_key in [false, true] {
        let table = TestTable::new(&engine, "TxnRollbackDeleteMissing", has_sort_key).await;
        let sort = has_sort_key.then(|| AttributeValue::S("s".to_string()));
        let other = crate::helpers::key("other", sort.clone());
        for write in [
            WriteAfterRollback::PutItem,
            WriteAfterRollback::UpdateItem,
            WriteAfterRollback::DeleteItem,
            WriteAfterRollback::TransactPut,
        ] {
            let key = crate::helpers::key(&format!("missing-{write:?}"), sort.clone());
            let cancelled = [
                TransactWriteOp::Delete {
                    key_info: &table.key_info,
                    key: &key,
                    condition: None,
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                },
                TransactWriteOp::ConditionCheck {
                    key_info: &table.key_info,
                    key: &other,
                    condition: &exists,
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                },
            ];
            let result = engine.transact_write_items(&cancelled, None).await;
            assert!(
                matches!(result, Err(StorageError::TransactionCanceled(_))),
                "sort key {has_sort_key}: expected cancellation, got {result:?}"
            );
            let found = engine.get_item(&table.key_info, &key).await.unwrap();
            assert_eq!(found, None, "sort key {has_sort_key}, {write:?}");

            let result = match write {
                WriteAfterRollback::PutItem => engine
                    .put_item(&table.key_info, key.clone(), false, None, &maps, None)
                    .await
                    .map(drop),
                WriteAfterRollback::UpdateItem => engine
                    .update_item(
                        &table.key_info,
                        &key,
                        &actions,
                        false,
                        false,
                        None,
                        &set_maps,
                        None,
                    )
                    .await
                    .map(drop),
                WriteAfterRollback::DeleteItem => engine
                    .delete_item(&table.key_info, &key, false, None, &maps, None)
                    .await
                    .map(drop),
                // The only write of the four that fails if the rollback clears
                // `prepared_txn_id` alone: that leaves the row, and the
                // `INSERT ... IF NOT EXISTS` that PREPARE runs for a new item
                // does not apply.
                WriteAfterRollback::TransactPut => {
                    let put = [TransactWriteOp::Put {
                        key_info: &table.key_info,
                        item: &key,
                        condition: None,
                        maps: &maps,
                        return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                        stream: None,
                    }];
                    engine.transact_write_items(&put, None).await
                }
            };
            assert!(
                result.is_ok(),
                "sort key {has_sort_key}: {write:?} after the rollback: {result:?}"
            );
        }
    }
}
