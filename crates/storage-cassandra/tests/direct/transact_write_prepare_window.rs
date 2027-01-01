// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A single-item write that lands between a transaction's PREPARE read and
//! its marker (#578).
//!
//! PREPARE reads the item, evaluates the member's condition and computes its
//! post-image, then plants its marker with a lightweight transaction. The
//! marker's condition carries the version the read returned, and on a row
//! without a version its `item_data` as well, so a `PutItem` or `DeleteItem`
//! that commits in that gap makes the marker fail: the member reads the
//! item again and evaluates its condition over what the key holds now.
//! Each case holds a one-member transaction in that gap with the
//! `before_prepare_marker` hook, lands one single-item write on the key, and
//! compares the transaction's answer and the item afterwards with the
//! expected ones, on a table without a sort key and on one with a sort key.
//! A condition is never evaluated over an image a single-item write
//! replaced, a single-item write is never lost, and a deleted item does not
//! come back.

use std::collections::HashMap;
use std::time::Duration;

use crate::helpers::{TestTable, setup_engine};
use extenddb_core::expression::{CompareOp, Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::types::{AttributeValue, Item, ReturnValuesOnConditionCheckFailure};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine as _, ReadOptions, TransactWriteOp};
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::test_hooks;

/// What the key holds before the transaction reads it.
#[derive(Clone, Copy, Debug)]
enum Before {
    /// `v = "a"`, written by `PutItem`.
    A,
    /// `v = "a"` with a null `version`, as a TransactWriteItems Put stored
    /// its item before rows carried a version.
    UnversionedA,
    /// No item.
    Absent,
}

/// The single-item write that lands in the gap.
#[derive(Clone, Copy, Debug)]
enum WindowWrite {
    /// None.
    Nothing,
    /// `PutItem` of the item with `v = "a"`: the image the read saw, with a
    /// new version.
    PutA,
    /// `PutItem` of the item with `v = "b"`.
    PutB,
    /// `DeleteItem` of the key.
    Delete,
}

/// The transaction's one member. A condition, where there is one, is
/// `v = "a"`: true over the image the PREPARE read saw.
#[derive(Clone, Copy, Debug)]
enum Member {
    /// `Update` with `SET x = :one`.
    UpdateSetX { conditional: bool },
    /// `Put` of the item with `v = "c"`.
    PutC { conditional: bool },
    /// `Delete`.
    Delete { conditional: bool },
}

/// One interleaving: the transaction's answer (`Err` holds the cancellation
/// reason code) and what the key holds after both writes.
struct Case {
    name: &'static str,
    before: Before,
    window: WindowWrite,
    member: Member,
    transaction: Result<(), &'static str>,
    item_after: Option<&'static [(&'static str, &'static str)]>,
}

/// The cases. Attribute values are `S` unless the name is `x`, which is `N`.
const CASES: &[Case] = &[
    Case {
        // The update runs over the put's image, not the one the read saw.
        name: "put in the window, update",
        before: Before::A,
        window: WindowWrite::PutB,
        member: Member::UpdateSetX { conditional: false },
        transaction: Ok(()),
        item_after: Some(&[("v", "b"), ("x", "1")]),
    },
    Case {
        // The update runs over the absent key, as it does when the delete
        // precedes the transaction: the item holds its action alone.
        name: "delete in the window, update",
        before: Before::A,
        window: WindowWrite::Delete,
        member: Member::UpdateSetX { conditional: false },
        transaction: Ok(()),
        item_after: Some(&[("x", "1")]),
    },
    Case {
        name: "put in the window, conditional update",
        before: Before::A,
        window: WindowWrite::PutB,
        member: Member::UpdateSetX { conditional: true },
        transaction: Err("ConditionalCheckFailed"),
        item_after: Some(&[("v", "b")]),
    },
    Case {
        name: "put in the window, conditional put",
        before: Before::A,
        window: WindowWrite::PutB,
        member: Member::PutC { conditional: true },
        transaction: Err("ConditionalCheckFailed"),
        item_after: Some(&[("v", "b")]),
    },
    Case {
        // The put is not deleted under a condition it does not meet.
        name: "put in the window, conditional delete",
        before: Before::A,
        window: WindowWrite::PutB,
        member: Member::Delete { conditional: true },
        transaction: Err("ConditionalCheckFailed"),
        item_after: Some(&[("v", "b")]),
    },
    Case {
        // The condition is evaluated again over the absent key and fails:
        // the deleted item does not come back under a condition the
        // deleted image met.
        name: "delete in the window, conditional put",
        before: Before::A,
        window: WindowWrite::Delete,
        member: Member::PutC { conditional: true },
        transaction: Err("ConditionalCheckFailed"),
        item_after: None,
    },
    Case {
        name: "delete in the window, conditional update",
        before: Before::A,
        window: WindowWrite::Delete,
        member: Member::UpdateSetX { conditional: true },
        transaction: Err("ConditionalCheckFailed"),
        item_after: None,
    },
    Case {
        name: "delete in the window, conditional delete",
        before: Before::A,
        window: WindowWrite::Delete,
        member: Member::Delete { conditional: true },
        transaction: Err("ConditionalCheckFailed"),
        item_after: None,
    },
    Case {
        // The marker on the new version holds: an unconditional write does
        // not fail on contention.
        name: "put in the window, put",
        before: Before::A,
        window: WindowWrite::PutB,
        member: Member::PutC { conditional: false },
        transaction: Ok(()),
        item_after: Some(&[("v", "c")]),
    },
    Case {
        name: "the same image put in the window, conditional put",
        before: Before::A,
        window: WindowWrite::PutA,
        member: Member::PutC { conditional: true },
        transaction: Ok(()),
        item_after: Some(&[("v", "c")]),
    },
    Case {
        name: "put in the window, delete",
        before: Before::A,
        window: WindowWrite::PutB,
        member: Member::Delete { conditional: false },
        transaction: Ok(()),
        item_after: None,
    },
    Case {
        name: "delete in the window, delete",
        before: Before::A,
        window: WindowWrite::Delete,
        member: Member::Delete { conditional: false },
        transaction: Ok(()),
        item_after: None,
    },
    Case {
        name: "absent key, put in the window, delete",
        before: Before::Absent,
        window: WindowWrite::PutB,
        member: Member::Delete { conditional: false },
        transaction: Ok(()),
        item_after: None,
    },
    Case {
        // The INSERT marker fails on the row the put created, and the put
        // member marks that row without waiting for a transaction.
        name: "absent key, put in the window, put",
        before: Before::Absent,
        window: WindowWrite::PutB,
        member: Member::PutC { conditional: false },
        transaction: Ok(()),
        item_after: Some(&[("v", "c")]),
    },
    Case {
        // The marker's item_data matches the row it read.
        name: "item without a version, conditional update",
        before: Before::UnversionedA,
        window: WindowWrite::Nothing,
        member: Member::UpdateSetX { conditional: true },
        transaction: Ok(()),
        item_after: Some(&[("v", "a"), ("x", "1")]),
    },
    Case {
        // `version = null` also holds on the absent row; its item_data
        // does not.
        name: "item without a version, delete in the window, conditional update",
        before: Before::UnversionedA,
        window: WindowWrite::Delete,
        member: Member::UpdateSetX { conditional: true },
        transaction: Err("ConditionalCheckFailed"),
        item_after: None,
    },
    Case {
        name: "item without a version, delete in the window, conditional put",
        before: Before::UnversionedA,
        window: WindowWrite::Delete,
        member: Member::PutC { conditional: true },
        transaction: Err("ConditionalCheckFailed"),
        item_after: None,
    },
];

/// The item `id` with `attributes`, on a table with a sort key (`sort = "r"`
/// on every item) when `sort_key` is set.
fn item(id: &str, sort_key: bool, attributes: &[(&str, &str)]) -> Item {
    let mut item = crate::helpers::key(id, sort_key.then(|| AttributeValue::S("r".to_string())));
    for (name, value) in attributes {
        let value = if *name == "x" {
            AttributeValue::N((*value).to_string())
        } else {
            AttributeValue::S((*value).to_string())
        };
        item.insert((*name).to_string(), value);
    }
    item
}

async fn put(engine: &CassandraEngine, table: &TestTable, item: Item) {
    engine
        .put_item(
            &table.key_info,
            item,
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .expect("put_item");
}

/// Set the `version` of the item `id` to null with CQL.
async fn clear_version(engine: &CassandraEngine, table: &TestTable, id: &str, sort_key: bool) {
    let mut cql = format!(
        "UPDATE {} SET version = null WHERE pk = ?",
        crate::helpers::data_table(engine, table)
    );
    let values = if sort_key {
        cql.push_str(" AND sk_s = ?");
        cdrs_tokio::query_values!(id, "r")
    } else {
        cdrs_tokio::query_values!(id)
    };
    engine
        .session_arc()
        .query_with_values(cql, values)
        .await
        .expect("clear the version");
}

/// Run `member` on `key` as a one-member transaction.
async fn transact(
    engine: &CassandraEngine,
    table: &TestTable,
    key: &Item,
    member: Member,
) -> Result<(), StorageError> {
    let mut values = HashMap::new();
    values.insert(":one".to_string(), AttributeValue::N("1".to_string()));
    values.insert(":a".to_string(), AttributeValue::S("a".to_string()));
    let maps = ExpressionMaps::new(HashMap::new(), values);
    let actions = [UpdateAction::Set {
        path: vec![PathElement::Attribute("x".to_string())],
        value: Expr::Placeholder(":one".to_string()),
    }];
    let v_is_a = Expr::Compare {
        left: Box::new(Expr::Path(vec![PathElement::Attribute("v".to_string())])),
        op: CompareOp::Eq,
        right: Box::new(Expr::Placeholder(":a".to_string())),
    };
    let condition = |conditional: bool| conditional.then_some(&v_is_a);
    let mut put_item = key.clone();
    put_item.insert("v".to_string(), AttributeValue::S("c".to_string()));
    let op = match member {
        Member::UpdateSetX { conditional } => TransactWriteOp::Update {
            key_info: &table.key_info,
            key,
            actions: &actions,
            condition: condition(conditional),
            maps: &maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        },
        Member::PutC { conditional } => TransactWriteOp::Put {
            key_info: &table.key_info,
            item: &put_item,
            condition: condition(conditional),
            maps: &maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        },
        Member::Delete { conditional } => TransactWriteOp::Delete {
            key_info: &table.key_info,
            key,
            condition: condition(conditional),
            maps: &maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        },
    };
    engine.transact_write_items(&[op], None).await.map(drop)
}

/// Run every case on a table with or without a sort key; the failures, one
/// line per case.
async fn run_cases(engine: &CassandraEngine, sort_key: bool) -> Vec<String> {
    let table = TestTable::new(engine, "PrepareWindow", sort_key).await;
    let account_id = table.key_info.account_id.clone();
    let mut failures = Vec::new();

    for (n, case) in CASES.iter().enumerate() {
        let id = format!("k{n}");
        let key = item(&id, sort_key, &[]);
        if !matches!(case.before, Before::Absent) {
            put(engine, &table, item(&id, sort_key, &[("v", "a")])).await;
        }
        if matches!(case.before, Before::UnversionedA) {
            clear_version(engine, &table, &id, sort_key).await;
        }

        let pause = test_hooks::pause_before_prepare_marker(&account_id);
        let window = async {
            pause.reached().await;
            match case.window {
                WindowWrite::Nothing => {}
                WindowWrite::PutA => put(engine, &table, item(&id, sort_key, &[("v", "a")])).await,
                WindowWrite::PutB => put(engine, &table, item(&id, sort_key, &[("v", "b")])).await,
                WindowWrite::Delete => {
                    engine
                        .delete_item(
                            &table.key_info,
                            &key,
                            false,
                            None,
                            &ExpressionMaps::default(),
                            None,
                        )
                        .await
                        .expect("delete_item");
                }
            }
            pause.release();
        };
        let (result, ()) = tokio::join!(transact(engine, &table, &key, case.member), window);

        let answer = match &result {
            Ok(()) => Ok(()),
            Err(StorageError::TransactionCanceled(reasons)) => Err(reasons[0].code.as_str()),
            Err(other) => panic!("{}: the transaction answered {other:?}", case.name),
        };
        let after = engine
            .get_item(&table.key_info, &key, ReadOptions::default())
            .await
            .expect("get_item");
        let expected_after = case
            .item_after
            .map(|attributes| item(&id, sort_key, attributes));
        if answer != case.transaction || after != expected_after {
            failures.push(format!(
                "{} (sort key: {sort_key}): the transaction answered {answer:?}, expected {:?}; \
                 the key holds {after:?}, expected {expected_after:?}",
                case.name, case.transaction
            ));
        }
    }
    failures
}

#[tokio::test]
async fn a_single_item_write_in_the_prepare_window_is_seen_by_the_transaction() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let mut failures = run_cases(&engine, false).await;
    failures.extend(run_cases(&engine, true).await);
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Two transactions on one existing key. The first holds its marker on `k`
/// (it stops before its marker on `z`), and the second, a Delete of `k`,
/// reads `k` then, waits for the first to commit, and plants its marker on
/// the version that commit wrote: once, with no marker that fails.
#[tokio::test]
async fn a_transaction_that_waits_for_another_marks_the_version_it_committed() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    for sort_key in [false, true] {
        let table = TestTable::new(&engine, "PrepareWait", sort_key).await;
        let account_id = table.key_info.account_id.clone();
        let key = item("k", sort_key, &[]);
        put(&engine, &table, item("k", sort_key, &[("v", "a")])).await;
        let maps = ExpressionMaps::default();
        let items = [
            item("k", sort_key, &[("v", "b")]),
            item("z", sort_key, &[("v", "b")]),
        ];
        let first = items.each_ref().map(|item| TransactWriteOp::Put {
            key_info: &table.key_info,
            item,
            condition: None,
            maps: &maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        });

        let on_k = test_hooks::pause_before_prepare_marker(&account_id);
        let second = async {
            on_k.reached().await;
            let on_z = test_hooks::pause_before_prepare_marker(&account_id);
            on_k.release();
            on_z.reached().await;
            let marker = test_hooks::pause_before_prepare_marker(&account_id);
            let delete = transact(&engine, &table, &key, Member::Delete { conditional: false });
            let markers = async {
                // By then the delete waits for the first transaction.
                tokio::time::sleep(Duration::from_millis(200)).await;
                on_z.release();
                marker.reached().await;
                let again = test_hooks::pause_before_prepare_marker(&account_id);
                marker.release();
                again.reached().await;
            };
            tokio::select! {
                answer = delete => answer,
                () = markers => panic!("sort key {sort_key}: the delete planted a second marker"),
            }
        };
        let (first_answer, second_answer) =
            tokio::join!(engine.transact_write_items(&first, None), second);
        first_answer.expect("the first transaction");
        second_answer.expect("the delete");
        let after = engine
            .get_item(&table.key_info, &key, ReadOptions::default())
            .await
            .expect("get_item");
        assert_eq!(after, None, "sort key {sort_key}");
    }
}
