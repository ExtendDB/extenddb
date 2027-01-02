// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Data-plane requests made while `DeleteTable` drops a table's data tables.
//!
//! `DeleteTable` on this backend drops the base data table, then each index
//! table, before it removes the catalog row. A request that holds a cached
//! `TableKeyInfo` reaches a dropped table in that interval. Amazon DynamoDB
//! answers 200 early in the DELETING window and ResourceNotFoundException for
//! the rest of it (measured 2026-12-18; a few samples also answered 500). Each request here must
//! return its result or `TableNotFound`, never `Internal`.

use extenddb_core::expression::{Expr, ExpressionMaps, KeyCondition, PathElement};
use extenddb_core::types::{AttributeValue, DeleteTableInput, ReturnValuesOnConditionCheckFailure};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine, ReadOptions, TableEngine, TransactGetOp, TransactWriteOp};
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::helpers::{TestTable, setup_engine};

const TABLE: &str = "DroppedDataTable";

/// One answer per operation: `Ok`, or the storage error's kind when it is
/// not `TableNotFound`.
fn verdict<T>(result: Result<T, StorageError>) -> Result<bool, StorageError> {
    match result {
        Ok(_) => Ok(true),
        Err(StorageError::TableNotFound(name)) => {
            assert_eq!(name, TABLE, "TableNotFound names the wrong table");
            Ok(false)
        }
        Err(other) => Err(other),
    }
}

#[tokio::test]
async fn requests_during_delete_table_never_answer_internal() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::with_gsi(&engine, TABLE, "GsiIdx", "gpk").await;
    let info = &table.key_info;
    // A second table in the same account stays alive, so a request over both
    // must check past its first table to find the dropped one.
    let live =
        TestTable::with_account_and_schema(&engine, &info.account_id, "KeptTable", None, false)
            .await;
    // DeleteTable refuses a table that is still CREATING.
    crate::backup_engine::activate_tables(&engine).await;
    let live_info = &live.key_info;
    let item: BTreeMap<_, _> = [
        ("id".to_owned(), AttributeValue::S("a".to_owned())),
        ("gpk".to_owned(), AttributeValue::S("g".to_owned())),
    ]
    .into();
    let key: BTreeMap<_, _> = [("id".to_owned(), AttributeValue::S("a".to_owned()))].into();
    let maps = ExpressionMaps::default();
    engine
        .put_item(info, item.clone(), false, None, &maps, None)
        .await
        .unwrap();
    let key_condition = KeyCondition {
        pk_path: vec![PathElement::Attribute("id".to_owned())],
        pk_value: Expr::Placeholder(":pk".to_owned()),
        sk_condition: None,
        extra_pk_conditions: vec![],
        extra_sk_conditions: vec![],
    };
    let mut query_maps = ExpressionMaps::default();
    query_maps
        .values
        .insert(":pk".to_owned(), AttributeValue::S("a".to_owned()));

    let index_condition = KeyCondition {
        pk_path: vec![PathElement::Attribute("gpk".to_owned())],
        ..key_condition.clone()
    };
    let mut index_maps = ExpressionMaps::default();
    index_maps
        .values
        .insert(":pk".to_owned(), AttributeValue::S("g".to_owned()));

    let deleter = {
        let engine = engine.clone();
        let account = info.account_id.clone();
        tokio::spawn(async move {
            engine
                .delete_table(
                    &account,
                    DeleteTableInput {
                        table_name: TABLE.to_owned(),
                    },
                )
                .await
        })
    };

    let mut not_found = std::collections::BTreeSet::new();
    let mut names = std::collections::BTreeSet::new();
    loop {
        let finished = deleter.is_finished();
        let answers = [
            (
                "put_item",
                verdict(
                    engine
                        .put_item(info, item.clone(), false, None, &maps, None)
                        .await,
                ),
            ),
            (
                "get_item",
                verdict(engine.get_item(info, &key, ReadOptions::default()).await),
            ),
            (
                "delete_item",
                verdict(
                    engine
                        .delete_item(info, &key, false, None, &maps, None)
                        .await,
                ),
            ),
            (
                "query",
                verdict(
                    engine
                        .query(
                            info,
                            &key_condition,
                            &query_maps,
                            true,
                            None,
                            None,
                            None,
                            ReadOptions::default(),
                        )
                        .await,
                ),
            ),
            (
                "update_item",
                verdict(
                    engine
                        .update_item(info, &key, &[], false, false, None, &maps, None)
                        .await,
                ),
            ),
            (
                "query_index",
                verdict(
                    engine
                        .query(
                            info,
                            &index_condition,
                            &index_maps,
                            true,
                            None,
                            None,
                            Some("GsiIdx"),
                            ReadOptions::default(),
                        )
                        .await,
                ),
            ),
            (
                "scan_index",
                verdict(
                    engine
                        .scan(
                            info,
                            None,
                            None,
                            None,
                            None,
                            Some("GsiIdx"),
                            ReadOptions::default(),
                        )
                        .await,
                ),
            ),
            (
                "query_rows",
                verdict(
                    engine
                        .query_rows(
                            info,
                            &key_condition,
                            &query_maps,
                            true,
                            None,
                            None,
                            None,
                            ReadOptions::default(),
                        )
                        .await,
                ),
            ),
            (
                "query_rows_index",
                verdict(
                    engine
                        .query_rows(
                            info,
                            &index_condition,
                            &index_maps,
                            true,
                            None,
                            None,
                            Some("GsiIdx"),
                            ReadOptions::default(),
                        )
                        .await,
                ),
            ),
            (
                "scan_rows",
                verdict(
                    engine
                        .scan_rows(info, None, None, None, None, None, ReadOptions::default())
                        .await,
                ),
            ),
            (
                "scan_rows_index",
                verdict(
                    engine
                        .scan_rows(
                            info,
                            None,
                            None,
                            None,
                            None,
                            Some("GsiIdx"),
                            ReadOptions::default(),
                        )
                        .await,
                ),
            ),
            // The base-table form reads no data table (token() on system.local),
            // so only the index form can meet a drop, through the catalog read.
            (
                "scan_key_in_segment_index",
                verdict(
                    engine
                        .scan_key_in_segment(info, &item, 0, 2, Some("GsiIdx"))
                        .await,
                ),
            ),
            (
                "transact_get_items_two_tables",
                verdict(
                    engine
                        .transact_get_items(&[
                            TransactGetOp {
                                key_info: live_info,
                                key: &key,
                            },
                            TransactGetOp {
                                key_info: info,
                                key: &key,
                            },
                        ])
                        .await,
                ),
            ),
            (
                "scan",
                verdict(
                    engine
                        .scan(info, None, None, None, None, None, ReadOptions::default())
                        .await,
                ),
            ),
            (
                "transact_get_items",
                verdict(
                    engine
                        .transact_get_items(&[TransactGetOp {
                            key_info: info,
                            key: &key,
                        }])
                        .await,
                ),
            ),
            (
                "transact_write_items",
                verdict(
                    engine
                        .transact_write_items(
                            &[TransactWriteOp::Put {
                                key_info: info,
                                item: &item,
                                condition: None,
                                maps: &maps,
                                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                                stream: None,
                            }],
                            None,
                        )
                        .await,
                ),
            ),
        ];
        for (name, answer) in answers {
            match answer {
                Ok(served) => {
                    names.insert(name);
                    if !served {
                        not_found.insert(name);
                    }
                }
                Err(error) => panic!("{name} answered {error:?} during DeleteTable"),
            }
        }
        if finished {
            break;
        }
    }
    deleter.await.unwrap().expect("delete_table");
    // The last pass starts after DeleteTable returned, so every operation must
    // have answered TableNotFound at least once.
    assert_eq!(
        not_found, names,
        "operations that never met the dropped table"
    );
}

/// [Put kept `a`, Put dropped `a`] with the second table deleted after the
/// first member committed. The kept table holds the item, so the answer must
/// not be `TableNotFound`, which tells the client nothing was written.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn a_transaction_that_committed_a_member_does_not_answer_not_found() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let gone = TestTable::new(&engine, TABLE, false).await;
    let kept = TestTable::with_account_and_schema(
        &engine,
        &gone.key_info.account_id,
        "KeptTable",
        None,
        false,
    )
    .await;
    // DeleteTable refuses a table that is still CREATING.
    crate::backup_engine::activate_tables(&engine).await;
    let item: BTreeMap<_, _> = [("id".to_owned(), AttributeValue::S("a".to_owned()))].into();
    let maps = ExpressionMaps::default();
    let put = |key_info| TransactWriteOp::Put {
        key_info,
        item: &item,
        condition: None,
        maps: &maps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
        stream: None,
    };
    let ops = [put(&kept.key_info), put(&gone.key_info)];
    let pause = extenddb_storage_cassandra::test_hooks::transact_prepared::pause_after_first_commit(
        &gone.key_info.account_id,
    );
    let transaction = engine.transact_write_items(&ops, None);
    let drop = async {
        pause.reached().await;
        engine
            .delete_table(
                &gone.key_info.account_id,
                DeleteTableInput {
                    table_name: TABLE.to_owned(),
                },
            )
            .await
            .expect("delete_table");
        pause.release();
    };
    let (result, ()) = tokio::join!(transaction, drop);
    let stored = engine
        .get_item(&kept.key_info, &item, ReadOptions::new(true))
        .await
        .unwrap();
    assert_eq!(stored, Some(item.clone()), "the first member is stored");
    assert!(
        !matches!(result, Err(StorageError::TableNotFound(_))),
        "answered not found with a member stored: {result:?}"
    );
}

/// Runs `ops` with `gone` deleted while the transaction holds after PREPARE.
/// The ledger row goes COMMITTING once the drop is done.
#[cfg(feature = "test-hooks")]
async fn drop_after_prepare(
    engine: &extenddb_storage_cassandra::CassandraEngine,
    gone: &TestTable,
    ops: &[TransactWriteOp<'_>],
) -> Result<extenddb_storage::TransactWriteImages, StorageError> {
    let pause = extenddb_storage_cassandra::test_hooks::transact_prepared::pause_after_prepare(
        &gone.key_info.account_id,
    );
    let transaction = engine.transact_write_items(ops, None);
    let drop = async {
        pause.reached().await;
        engine
            .delete_table(
                &gone.key_info.account_id,
                DeleteTableInput {
                    table_name: TABLE.to_owned(),
                },
            )
            .await
            .expect("delete_table");
        pause.release();
    };
    tokio::join!(transaction, drop).0
}

/// [Put dropped `a`, Put kept `a`] with the first table deleted after PREPARE,
/// before the ledger row goes COMMITTING. The kept table ends up holding the
/// item, so the answer must not be `TableNotFound`, which tells the client
/// nothing was written.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn a_transaction_past_its_commit_point_does_not_answer_not_found() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let gone = TestTable::new(&engine, TABLE, false).await;
    let kept = TestTable::with_account_and_schema(
        &engine,
        &gone.key_info.account_id,
        "KeptTable",
        None,
        false,
    )
    .await;
    // DeleteTable refuses a table that is still CREATING.
    crate::backup_engine::activate_tables(&engine).await;
    let item: BTreeMap<_, _> = [("id".to_owned(), AttributeValue::S("a".to_owned()))].into();
    let maps = ExpressionMaps::default();
    let put = |key_info| TransactWriteOp::Put {
        key_info,
        item: &item,
        condition: None,
        maps: &maps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
        stream: None,
    };
    let ops = [put(&gone.key_info), put(&kept.key_info)];
    let result = drop_after_prepare(&engine, &gone, &ops).await;
    let stored = engine
        .get_item(&kept.key_info, &item, ReadOptions::new(true))
        .await
        .unwrap();
    assert_eq!(stored, Some(item.clone()), "the kept member is stored");
    assert!(
        !matches!(result, Err(StorageError::TableNotFound(_))),
        "answered not found with a member stored: {result:?}"
    );
}

/// [Put dropped `a`] and [Put dropped `a`, ConditionCheck kept `b`] with the
/// dropped table deleted after PREPARE. Every member that writes is on the
/// dropped table, so nothing is stored and the answer is `TableNotFound`. A
/// ConditionCheck writes nothing, so its live table does not count.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn a_transaction_whose_writes_all_meet_the_drop_answers_not_found() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let item: BTreeMap<_, _> = [("id".to_owned(), AttributeValue::S("a".to_owned()))].into();
    let other: BTreeMap<_, _> = [("id".to_owned(), AttributeValue::S("b".to_owned()))].into();
    let maps = ExpressionMaps::default();
    let absent = Expr::Function {
        name: "attribute_not_exists".to_owned(),
        args: vec![Expr::Path(vec![PathElement::Attribute("id".to_owned())])],
    };
    for with_check in [false, true] {
        let gone = TestTable::new(&engine, TABLE, false).await;
        let kept = TestTable::with_account_and_schema(
            &engine,
            &gone.key_info.account_id,
            "KeptTable",
            None,
            false,
        )
        .await;
        // DeleteTable refuses a table that is still CREATING.
        crate::backup_engine::activate_tables(&engine).await;
        let mut ops = vec![TransactWriteOp::Put {
            key_info: &gone.key_info,
            item: &item,
            condition: None,
            maps: &maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        }];
        if with_check {
            ops.push(TransactWriteOp::ConditionCheck {
                key_info: &kept.key_info,
                key: &other,
                condition: &absent,
                maps: &maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            });
        }
        let result = drop_after_prepare(&engine, &gone, &ops).await;
        assert!(
            matches!(result, Err(StorageError::TableNotFound(_))),
            "with_check {with_check}: {result:?}"
        );
    }
}
