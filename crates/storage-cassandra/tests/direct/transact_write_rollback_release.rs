// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Integration tests for the rollback of a cancelled TransactWriteItems on a
//! key with no item, where the rollback releases the marker that PREPARE
//! wrote.

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{AttributeValue, ReturnValuesOnConditionCheckFailure};
use extenddb_storage::{DataEngine, ReadOptions, TransactWriteOp};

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
            let found = engine
                .get_item(&table.key_info, &key, ReadOptions::default())
                .await
                .unwrap();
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
                    engine.transact_write_items(&put, None).await.map(drop)
                }
            };
            assert!(
                result.is_ok(),
                "sort key {has_sort_key}: {write:?} after the rollback: {result:?}"
            );
        }
    }
}

/// What goes wrong in the rollback of
/// `test_transact_write_rollback_release_faults`, through a test hook.
#[cfg(feature = "test-hooks")]
#[derive(Clone, Copy, Debug)]
enum Fault {
    /// The release of the marker on `missing` fails, as a database error
    /// would. The rollback goes on to `new`, and the ledger entry stays for
    /// the recovery worker.
    ReleaseFails,
    /// The rollback's read of `new` at `LOCAL_QUORUM` finds no row, as it can
    /// when Paxos accepted PREPARE's placeholder and did not commit it.
    QuorumReadMisses,
    /// A TTL claim holds `missing`, and the rollback's read of it finds no
    /// row, so the release runs on a row that holds another marker, as when
    /// the claim lands between the read and the release. The claim stays.
    ClaimBeforeRelease,
}

/// The rollback of a transaction of an unconditional Delete of the missing
/// key `missing`, a Put of the new key `new` and a ConditionCheck on `other`
/// that fails, with one fault in the rollback. The rollback must leave the
/// keys it releases as they were: GetItem of each finds no item and a PutItem
/// of each succeeds. The ledger entry goes, and stays for the recovery worker
/// only when a rollback write fails. Each case runs on a table without a sort
/// key and on a table with one.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_transact_write_rollback_release_faults() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use crate::helpers::{claim_row, key};
    use crate::transact_write_stream_batch_limit::ledger_entries;
    use crate::transact_write_stream_records::attribute_exists_id;
    use extenddb_storage::error::StorageError;
    use extenddb_storage_cassandra::cassandra_util::Stmt;
    use extenddb_storage_cassandra::test_hooks::{fail_rollback_write, miss_rollback_read};

    let engine = setup_engine().await;
    let maps = ExpressionMaps::default();
    let exists = attribute_exists_id();
    for fault in [
        Fault::ReleaseFails,
        Fault::QuorumReadMisses,
        Fault::ClaimBeforeRelease,
    ] {
        for has_sort_key in [false, true] {
            let case = format!("{fault:?}, sort key {has_sort_key}");
            let table = TestTable::new(&engine, "TxnRollbackRelease", has_sort_key).await;
            let account = &table.key_info.account_id;
            let sort = has_sort_key.then(|| AttributeValue::S("s".to_owned()));
            let missing = key("missing", sort.clone());
            let new = key("new", sort.clone());
            let other = key("other", sort);
            // The reason of the Delete of `missing`, and the keys the rollback
            // releases.
            let (first, released) = match fault {
                Fault::ReleaseFails => {
                    fail_rollback_write(account, "missing");
                    ("None", vec![("new", &new)])
                }
                Fault::QuorumReadMisses => {
                    miss_rollback_read(account, "new", Stmt::Read);
                    ("None", vec![("missing", &missing), ("new", &new)])
                }
                Fault::ClaimBeforeRelease => {
                    claim_row(&engine, &table, "missing", has_sort_key.then(|| "s".into())).await;
                    miss_rollback_read(account, "missing", Stmt::SerialRead);
                    ("TransactionConflict", vec![("new", &new)])
                }
            };
            let ops = [
                TransactWriteOp::Delete {
                    key_info: &table.key_info,
                    key: &missing,
                    condition: None,
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                },
                TransactWriteOp::Put {
                    key_info: &table.key_info,
                    item: &new,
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
            match engine.transact_write_items(&ops, None).await {
                Err(StorageError::TransactionCanceled(reasons)) => {
                    let codes: Vec<_> = reasons.iter().map(|r| r.code.as_str()).collect();
                    assert_eq!(codes, [first, "None", "ConditionalCheckFailed"], "{case}");
                }
                other => panic!("{case}: expected a cancellation, got {other:?}"),
            }
            for (id, item) in released {
                let found = engine
                    .get_item(&table.key_info, item, ReadOptions::default())
                    .await;
                assert_eq!(found.expect("get_item"), None, "{case}: GetItem of {id}");
                engine
                    .put_item(&table.key_info, item.clone(), false, None, &maps, None)
                    .await
                    .unwrap_or_else(|e| panic!("{case}: PutItem of {id}: {e:?}"));
            }
            if matches!(fault, Fault::ClaimBeforeRelease) {
                // PutItem refuses a key whose row holds a marker.
                let put = engine
                    .put_item(&table.key_info, missing.clone(), false, None, &maps, None)
                    .await;
                assert!(
                    matches!(put, Err(StorageError::TransactionCanceled(_))),
                    "{case}: PutItem of missing under the claim: {put:?}"
                );
            }
            let entries = ledger_entries(&engine, &table.key_info).await;
            let left = usize::from(matches!(fault, Fault::ReleaseFails));
            assert_eq!(entries, left, "{case}: ledger entries");
        }
    }
}
