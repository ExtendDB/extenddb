// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct integration tests for the reads of the members of a transaction
//! past its commit point, and for the hash-only key shape and the conditional
//! PutItem over a key a transaction holds.
//!
//! The members commit one at a time once the ledger entry is `COMMITTING`. A
//! read of a member that still carries the marker answers the image the
//! ledger records for it, so once one member reads as committed, every other
//! member does too, as GetItem is serializable with TransactWriteItems on
//! the service. A commit that stops after its first member leaves the ledger
//! entry `COMMITTING` for recovery, and the members read the same way
//! meanwhile.

use std::collections::HashMap;

use extenddb_core::expression::{Expr, ExpressionMaps, KeyCondition, PathElement};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, CreateTableInput, Item, KeySchemaElement, KeyType,
    ReturnValuesOnConditionCheckFailure, ScalarAttributeType, TableKeyInfo,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine, ReadOptions, TableEngine, TransactWriteOp};
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::test_hooks;
use extenddb_storage_cassandra::test_hooks::transact_prepared::{
    fail_commit_of_member, pause_after_first_commit, pause_after_prepare,
};

use crate::helpers::{DropKeyspacesOnDrop, ensure_test_account, setup_engine, unique_test_account};
use crate::transact_write_uncommitted_reads::{
    assert_reads, attribute_not_exists_id, indexed_table, item, key, plant_rows, put, set_val,
};

fn s(value: &str) -> AttributeValue {
    AttributeValue::S(value.to_owned())
}

fn update<'a>(
    table: &'a TableKeyInfo,
    key: &'a Item,
    actions: &'a [extenddb_core::expression::UpdateAction],
    maps: &'a ExpressionMaps,
) -> TransactWriteOp<'a> {
    TransactWriteOp::Update {
        key_info: table,
        key,
        actions,
        condition: None,
        maps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
        stream: None,
    }
}

/// A transaction writes the stored `e`, the new `n` and the stored `m`, and
/// deletes the stored `x`, and is held after `e` committed. Every read of `n`
/// and `m` answers the transaction's image, as `e` does, and `x` reads as no
/// item.
#[tokio::test]
async fn test_reads_after_the_first_member_committed_answer_every_member() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (table, _drop) = indexed_table(&engine, "TxnCommitWindow").await;
    let none = ExpressionMaps::default();
    for sort in ["e", "m", "x"] {
        engine
            .put_item(
                &table,
                item("p", sort, "committed"),
                false,
                None,
                &none,
                None,
            )
            .await
            .unwrap();
    }
    let (actions, maps) = set_val("new");
    let (e, m, x) = (key("p", "e"), key("p", "m"), key("p", "x"));
    let n = item("p", "n", "new");
    let ops = vec![
        update(&table, &e, &actions, &maps),
        put(&table, &n, &none),
        update(&table, &m, &actions, &maps),
        TransactWriteOp::Delete {
            key_info: &table,
            key: &x,
            condition: None,
            maps: &none,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        },
    ];
    let pause = pause_after_first_commit(&table.account_id);
    let transaction = engine.transact_write_items(&ops, None);
    let held = async {
        pause.reached().await;
        for sort in ["e", "n", "m"] {
            assert_reads(&engine, &table, "p", sort, Some("new"), "after e committed").await;
        }
        assert_reads(&engine, &table, "p", "x", None, "after e committed").await;
        pause.release();
    };
    let (result, ()) = tokio::join!(transaction, held);
    result.expect("the transaction commits once released");
    for sort in ["e", "n", "m"] {
        assert_reads(&engine, &table, "p", sort, Some("new"), "committed").await;
    }
    assert_reads(&engine, &table, "p", "x", None, "committed").await;
}

/// The commit of the second member of [Put new `a`, Put new `b`, Update
/// stored `e`] fails, so the call answers an error and the ledger entry
/// stays `COMMITTING` (no recovery runs here). Every read answers each
/// member's image: `a` committed, `b` and `e` from the ledger.
#[tokio::test]
async fn test_reads_of_a_commit_that_stopped_answer_every_member() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (table, _drop) = indexed_table(&engine, "TxnCommitStopped").await;
    let none = ExpressionMaps::default();
    engine
        .put_item(
            &table,
            item("p", "e", "committed"),
            false,
            None,
            &none,
            None,
        )
        .await
        .unwrap();
    let (actions, maps) = set_val("new");
    let e = key("p", "e");
    let (a, b) = (item("p", "a", "new"), item("p", "b", "new"));
    let ops = vec![
        put(&table, &a, &none),
        put(&table, &b, &none),
        update(&table, &e, &actions, &maps),
    ];
    fail_commit_of_member(&table.account_id, 1);
    let result = engine.transact_write_items(&ops, None).await;
    assert!(result.is_err(), "the commit did not stop: {result:?}");
    for sort in ["a", "b", "e"] {
        assert_reads(&engine, &table, "p", sort, Some("new"), "after the stop").await;
    }
}

/// A table keyed on `id` only, and the guard that drops its keyspace.
async fn hash_table(engine: &CassandraEngine, name: &str) -> (TableKeyInfo, DropKeyspacesOnDrop) {
    let account_id = unique_test_account();
    ensure_test_account(engine, &account_id).await.unwrap();
    let drop = DropKeyspacesOnDrop(vec![format!("extenddb_ttl_test_account_{account_id}")]);
    let key_schema = vec![KeySchemaElement {
        attribute_name: "id".to_owned(),
        key_type: KeyType::Hash,
    }];
    let attribute_definitions = vec![AttributeDefinition {
        attribute_name: "id".to_owned(),
        attribute_type: ScalarAttributeType::S,
    }];
    let input = CreateTableInput {
        table_name: name.to_owned(),
        key_schema: key_schema.clone(),
        attribute_definitions: attribute_definitions.clone(),
        local_secondary_indexes: None,
        global_secondary_indexes: None,
        vector_indexes: None,
        billing_mode: None,
        table_throughput_mode: None,
        provisioned_throughput: None,
        on_demand_throughput: None,
        stream_specification: None,
        sse_specification: None,
        tags: None,
        table_class: None,
        deletion_protection_enabled: None,
        warm_throughput: None,
    };
    let table = engine.create_table(&account_id, input).await.unwrap();
    let key_info = TableKeyInfo {
        table_name: name.to_owned(),
        account_id,
        table_id: table.table_id,
        key_schema: key_schema.clone(),
        base_key_schema: key_schema,
        attribute_definitions,
        has_lsi: false,
        global_secondary_indexes: Vec::new(),
        local_secondary_indexes: Vec::new(),
        vector_indexes: Vec::new(),
        stream_specification: None,
        creation_date_time: 0.0,
    };
    (key_info, drop)
}

/// The `val` of what GetItem, Query and Scan answer for `id` on a hash-only
/// table, by read.
async fn hash_reads(
    engine: &CassandraEngine,
    table: &TableKeyInfo,
    id: &str,
) -> Vec<(&'static str, Vec<String>)> {
    let wanted = Item::from([("id".to_owned(), s(id))]);
    let val = |items: Vec<Item>| -> Vec<String> {
        items
            .into_iter()
            .filter(|i| i.get("id") == wanted.get("id"))
            .map(|i| format!("{:?}", i.get("val")))
            .collect()
    };
    let get = engine
        .get_item(table, &wanted, ReadOptions::default())
        .await
        .unwrap();
    let condition = KeyCondition {
        pk_path: vec![PathElement::Attribute("id".to_owned())],
        pk_value: Expr::Placeholder(":pk".to_owned()),
        sk_condition: None,
        extra_pk_conditions: vec![],
        extra_sk_conditions: vec![],
    };
    let maps = ExpressionMaps::new(HashMap::new(), HashMap::from([(":pk".to_owned(), s(id))]));
    let (query, _) = engine
        .query(
            table,
            &condition,
            &maps,
            true,
            None,
            None,
            None,
            ReadOptions::default(),
        )
        .await
        .unwrap();
    let (scan, _) = engine
        .scan(table, None, None, None, None, None, ReadOptions::default())
        .await
        .unwrap();
    vec![
        ("GetItem", val(get.into_iter().collect())),
        ("Query", val(query)),
        ("Scan", val(scan)),
    ]
}

/// On a hash-only table, a transaction held after PREPARE puts the new `n`
/// and updates the stored `e`. Every read answers nothing for `n` and the
/// stored `e`; after the commit, both new images.
#[tokio::test]
async fn test_reads_of_held_keys_on_a_hash_only_table_answer_the_committed_image() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (table, _drop) = hash_table(&engine, "TxnHashOnlyHeld").await;
    let none = ExpressionMaps::default();
    let stored = Item::from([
        ("id".to_owned(), s("e")),
        ("val".to_owned(), s("committed")),
    ]);
    engine
        .put_item(&table, stored, false, None, &none, None)
        .await
        .unwrap();
    let n = Item::from([("id".to_owned(), s("n")), ("val".to_owned(), s("new"))]);
    let e = Item::from([("id".to_owned(), s("e"))]);
    let (actions, maps) = set_val("new");
    let ops = vec![put(&table, &n, &none), update(&table, &e, &actions, &maps)];
    let committed = format!("{:?}", Some(s("committed")));
    let new = format!("{:?}", Some(s("new")));
    let pause = pause_after_prepare(&table.account_id);
    let transaction = engine.transact_write_items(&ops, None);
    let held = async {
        pause.reached().await;
        for (read, got) in hash_reads(&engine, &table, "n").await {
            assert!(got.is_empty(), "held: {read} of n answered {got:?}");
        }
        for (read, got) in hash_reads(&engine, &table, "e").await {
            assert_eq!(
                got,
                std::slice::from_ref(&committed),
                "held: {read} of e answered {got:?}"
            );
        }
        pause.release();
    };
    let (result, ()) = tokio::join!(transaction, held);
    result.expect("the transaction commits once released");
    for id in ["n", "e"] {
        for (read, got) in hash_reads(&engine, &table, id).await {
            assert_eq!(
                got,
                std::slice::from_ref(&new),
                "committed: {read} of {id} answered {got:?}"
            );
        }
    }
}

/// A PutItem with `attribute_not_exists(id)` on a key a held PREPARE planted,
/// on a stored key a held transaction updates, and on a key a stopped rollback
/// left planted, answers TransactionConflict "Transaction is ongoing for the
/// item" at once, with no retry sleep, as the service answers a PutItem on a
/// key a transaction holds in the time of any other PutItem, and never the
/// planted item as the ConditionalCheckFailed image. After a cancelled
/// transaction whose rollback finished, it succeeds.
#[tokio::test]
async fn test_a_conditional_put_of_a_held_key_answers_a_conflict() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (table, _drop) = indexed_table(&engine, "TxnHeldConditionalPut").await;
    let none = ExpressionMaps::default();
    let absent = attribute_not_exists_id();
    let put_if_absent = |sort: &str| {
        engine.put_item(
            &table,
            item("p", sort, "single"),
            true,
            Some(&absent),
            &none,
            None,
        )
    };
    let account = table.account_id.clone();
    let conflict = |sort: &'static str, when: &'static str| {
        let put = put_if_absent(sort);
        let account = &account;
        async move {
            test_hooks::record_update_item_sleeps(account);
            let result = put.await;
            let sleeps = test_hooks::take_update_item_sleeps(account);
            match result {
                Err(StorageError::TransactionConflict(message)) => {
                    assert_eq!(message, "Transaction is ongoing for the item", "{when}");
                }
                other => panic!("{when}: the conditional PutItem answered {other:?}"),
            }
            assert_eq!(
                sleeps,
                Vec::<u64>::new(),
                "{when}: the PutItem slept before it answered"
            );
        }
    };

    engine
        .put_item(&table, item("p", "s", "stored"), false, None, &none, None)
        .await
        .expect("store s");
    let n = item("p", "n", "uncommitted");
    let stored = key("p", "s");
    let (actions, maps) = set_val("new");
    let ops = vec![
        put(&table, &n, &none),
        update(&table, &stored, &actions, &maps),
    ];
    let pause = pause_after_prepare(&table.account_id);
    let transaction = engine.transact_write_items(&ops, None);
    let held = async {
        pause.reached().await;
        conflict("n", "held new key").await;
        conflict("s", "held stored key").await;
        pause.release();
    };
    let (result, ()) = tokio::join!(transaction, held);
    result.expect("the transaction commits once released");

    plant_rows(&engine, &table, "h", &["a"], || {
        conflict("a", "stopped rollback")
    })
    .await;

    let exists = Expr::Function {
        name: "attribute_exists".to_owned(),
        args: vec![Expr::Path(vec![PathElement::Attribute("id".to_owned())])],
    };
    let c = item("p", "c", "cancelled");
    let z = key("p", "zz");
    let cancelled = vec![
        put(&table, &c, &none),
        TransactWriteOp::ConditionCheck {
            key_info: &table,
            key: &z,
            condition: &exists,
            maps: &none,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
        },
    ];
    let result = engine.transact_write_items(&cancelled, None).await;
    assert!(
        matches!(result, Err(StorageError::TransactionCanceled(_))),
        "{result:?}"
    );
    put_if_absent("c")
        .await
        .expect("the conditional PutItem after a cancelled transaction");
}
