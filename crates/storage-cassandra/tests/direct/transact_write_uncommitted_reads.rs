// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct integration tests for the reads of keys a `TransactWriteItems`
//! holds. PREPARE plants a row for each key that holds no item (the Put's
//! item, or the bare key for an Update, a Delete and a ConditionCheck) and
//! sets the marker on a key that holds one. Until the transaction commits,
//! GetItem, Query and Scan answer with the committed image: no item for a
//! planted row, the stored item under a marker. A cancelled transaction whose
//! rollback stops leaves its planted rows until recovery removes them, and the
//! reads answer the same way meanwhile.
//!
//! The pause after PREPARE (`test_hooks::transact_prepared`) holds a
//! transaction with every marker set.

use std::collections::HashMap;

use extenddb_core::expression::{
    Expr, ExpressionMaps, KeyCondition, PathElement, SortKeyCondition, UpdateAction,
};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, CreateTableInput, GsiInput, Item, KeySchemaElement,
    KeyType, LsiInput, Projection, ProjectionType, ReturnValuesOnConditionCheckFailure,
    ScalarAttributeType, TableKeyInfo,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine, ReadOptions, TableEngine, TransactGetOp, TransactWriteOp};
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::test_hooks::transact_prepared::pause_after_prepare;

use crate::helpers::{DropKeyspacesOnDrop, ensure_test_account, setup_engine, unique_test_account};

/// A table keyed on `id` and `sort`, with the LSI `lsi` on (`id`, `zl`) and
/// the GSI `gsi` on `zg`, both projecting every attribute, and the guard that
/// queues its keyspace for drop when the test ends.
pub(crate) async fn indexed_table(
    engine: &CassandraEngine,
    name: &str,
) -> (TableKeyInfo, DropKeyspacesOnDrop) {
    let account_id = unique_test_account();
    ensure_test_account(engine, &account_id).await.unwrap();
    let drop = DropKeyspacesOnDrop(vec![format!("extenddb_ttl_test_account_{account_id}")]);
    let element = |name: &str, key_type| KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type,
    };
    let string = |name: &str| AttributeDefinition {
        attribute_name: name.to_owned(),
        attribute_type: ScalarAttributeType::S,
    };
    let all = || Projection {
        projection_type: ProjectionType::All,
        non_key_attributes: None,
    };
    let key_schema = vec![
        element("id", KeyType::Hash),
        element("sort", KeyType::Range),
    ];
    let attribute_definitions = vec![string("id"), string("sort"), string("zl"), string("zg")];
    let input = CreateTableInput {
        table_name: name.to_owned(),
        key_schema: key_schema.clone(),
        attribute_definitions: attribute_definitions.clone(),
        local_secondary_indexes: Some(vec![LsiInput {
            index_name: "lsi".to_owned(),
            key_schema: vec![element("id", KeyType::Hash), element("zl", KeyType::Range)],
            projection: all(),
        }]),
        global_secondary_indexes: Some(vec![GsiInput {
            index_name: "gsi".to_owned(),
            key_schema: vec![element("zg", KeyType::Hash)],
            projection: all(),
            provisioned_throughput: None,
            warm_throughput: None,
        }]),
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
        has_lsi: true,
        global_secondary_indexes: Vec::new(),
        local_secondary_indexes: Vec::new(),
        vector_indexes: Vec::new(),
        stream_specification: None,
        creation_date_time: 0.0,
    };
    (key_info, drop)
}

fn s(value: &str) -> AttributeValue {
    AttributeValue::S(value.to_owned())
}

/// The key (`id`, `sort`).
pub(crate) fn key(id: &str, sort: &str) -> Item {
    Item::from([("id".to_owned(), s(id)), ("sort".to_owned(), s(sort))])
}

/// The item at (`id`, `sort`) with `val`, and the LSI and GSI keys.
pub(crate) fn item(id: &str, sort: &str, val: &str) -> Item {
    let mut item = key(id, sort);
    item.insert("val".to_owned(), s(val));
    item.insert("zl".to_owned(), s(&format!("l-{sort}")));
    item.insert("zg".to_owned(), s(&format!("g-{id}-{sort}")));
    item
}

fn val(item: &Item) -> String {
    match item.get("val") {
        Some(AttributeValue::S(v)) => v.clone(),
        other => format!("{other:?} (no val)"),
    }
}

fn key_condition(attr: &str, sort: Option<(&str, &str)>) -> KeyCondition {
    KeyCondition {
        pk_path: vec![PathElement::Attribute(attr.to_owned())],
        pk_value: Expr::Placeholder(":pk".to_owned()),
        sk_condition: sort.map(|(attr, _)| SortKeyCondition::Compare {
            path: vec![PathElement::Attribute(attr.to_owned())],
            op: extenddb_core::expression::CompareOp::Eq,
            value: Expr::Placeholder(":sk".to_owned()),
        }),
        extra_pk_conditions: vec![],
        extra_sk_conditions: vec![],
    }
}

fn maps(pk: &str, sk: Option<&str>) -> ExpressionMaps {
    let mut values = HashMap::from([(":pk".to_owned(), s(pk))]);
    if let Some(sk) = sk {
        values.insert(":sk".to_owned(), s(sk));
    }
    ExpressionMaps::new(HashMap::new(), values)
}

/// Every item a Scan of `table` returns, page by page with a limit of 2.
async fn scan_all(engine: &CassandraEngine, table: &TableKeyInfo) -> Vec<Item> {
    let (mut all, mut start) = (Vec::new(), None);
    for _ in 0..100 {
        let (items, last) = engine
            .scan(
                table,
                Some(2),
                start.as_ref(),
                None,
                None,
                None,
                ReadOptions::default(),
            )
            .await
            .unwrap();
        all.extend(items);
        match last {
            Some(last) => start = Some(last),
            None => return all,
        }
    }
    panic!("more than 100 pages");
}

/// How many rows the data table of `table` holds at (`id`, `sort`), read
/// with CQL.
pub(crate) async fn row_count(
    engine: &CassandraEngine,
    table: &TableKeyInfo,
    id: &str,
    sort: &str,
) -> usize {
    let cql = format!(
        "SELECT pk FROM {}.items_{} WHERE pk = ? AND sk_s = ?",
        engine.account_keyspace(&table.account_id),
        table.table_id.replace('-', "_")
    );
    let pk = extenddb_storage::util::pk_to_text(&s(id))
        .unwrap()
        .into_owned();
    engine
        .session_arc()
        .query_with_values(cql, cdrs_tokio::query_values!(pk, sort))
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap_or_default()
        .len()
}

/// What each read of base-table rows answers for the key (`id`, `sort`):
/// the `val` of every item it returns for that key, by read. The index reads
/// are left out: PREPARE writes no index row, and a commit writes them.
pub(crate) async fn reads_of(
    engine: &CassandraEngine,
    table: &TableKeyInfo,
    id: &str,
    sort: &str,
) -> Vec<(&'static str, Vec<String>)> {
    let wanted = key(id, sort);
    let of_key = |items: Vec<Item>| -> Vec<String> {
        items
            .into_iter()
            .filter(|i| i.get("id") == wanted.get("id") && i.get("sort") == wanted.get("sort"))
            .map(|i| val(&i))
            .collect()
    };
    let get = engine
        .get_item(table, &wanted, ReadOptions::default())
        .await
        .unwrap();
    let query = engine
        .query(
            table,
            &key_condition("id", Some(("sort", sort))),
            &maps(id, Some(sort)),
            true,
            None,
            None,
            None,
            ReadOptions::default(),
        )
        .await
        .unwrap()
        .0;
    let partition = engine
        .query(
            table,
            &key_condition("id", None),
            &maps(id, None),
            true,
            None,
            None,
            None,
            ReadOptions::default(),
        )
        .await
        .unwrap()
        .0;
    let scan = scan_all(engine, table).await;
    vec![
        ("GetItem", get.into_iter().map(|i| val(&i)).collect()),
        ("Query", of_key(query)),
        ("Query partition", of_key(partition)),
        ("Scan", of_key(scan)),
    ]
}

/// Every read answers `expected` for (`id`, `sort`): the `val` of its
/// committed item, or nothing.
pub(crate) async fn assert_reads(
    engine: &CassandraEngine,
    table: &TableKeyInfo,
    id: &str,
    sort: &str,
    expected: Option<&str>,
    when: &str,
) {
    let want: Vec<String> = expected.into_iter().map(str::to_owned).collect();
    for (read, got) in reads_of(engine, table, id, sort).await {
        assert_eq!(
            got, want,
            "{when}: {read} of ({id}, {sort}) answered {got:?}"
        );
    }
}

/// `SET val = :v`.
pub(crate) fn set_val(value: &str) -> (Vec<UpdateAction>, ExpressionMaps) {
    (
        vec![UpdateAction::Set {
            path: vec![PathElement::Attribute("val".to_owned())],
            value: Expr::Placeholder(":v".to_owned()),
        }],
        ExpressionMaps::new(HashMap::new(), HashMap::from([(":v".to_owned(), s(value))])),
    )
}

pub(crate) fn attribute_not_exists_id() -> Expr {
    Expr::Function {
        name: "attribute_not_exists".to_owned(),
        args: vec![Expr::Path(vec![PathElement::Attribute("id".to_owned())])],
    }
}

pub(crate) fn put<'a>(
    table: &'a TableKeyInfo,
    item: &'a Item,
    maps: &'a ExpressionMaps,
) -> TransactWriteOp<'a> {
    TransactWriteOp::Put {
        key_info: table,
        item,
        condition: None,
        maps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
        stream: None,
    }
}

/// A transaction held after PREPARE writes four keys of partition `p`: a Put
/// of the new key `n`, an Update of the new key `u`, an Update of the stored
/// `e`, a Delete of the stored `d` and a Delete with `attribute_not_exists(id)`
/// of the absent `x`, with a ConditionCheck on the absent `c`. While it is
/// held, every read answers with what is committed: nothing for `n`, `u`, `x`
/// and `c`, the stored item for `e` and `d`. TransactGetItems
/// answers TransactionConflict. Once released, the reads answer with the
/// transaction's writes.
#[tokio::test]
async fn test_reads_of_keys_a_prepared_transaction_holds_answer_the_committed_image() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (table, _drop) = indexed_table(&engine, "TxnUncommittedReads").await;
    let none = ExpressionMaps::default();
    for sort in ["e", "d"] {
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

    let new_item = item("p", "n", "uncommitted");
    let (actions, set_maps) = set_val("uncommitted");
    let (u, e, d, c) = (key("p", "u"), key("p", "e"), key("p", "d"), key("p", "c"));
    let x = key("p", "x");
    let absent = attribute_not_exists_id();
    let update = |k| TransactWriteOp::Update {
        key_info: &table,
        key: k,
        actions: &actions,
        condition: None,
        maps: &set_maps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
        stream: None,
    };
    let ops = vec![
        put(&table, &new_item, &none),
        update(&u),
        update(&e),
        TransactWriteOp::Delete {
            key_info: &table,
            key: &d,
            condition: None,
            maps: &none,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        },
        TransactWriteOp::Delete {
            key_info: &table,
            key: &x,
            condition: Some(&absent),
            maps: &none,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        },
        TransactWriteOp::ConditionCheck {
            key_info: &table,
            key: &c,
            condition: &absent,
            maps: &none,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
        },
    ];

    let pause = pause_after_prepare(&table.account_id);
    let transaction = engine.transact_write_items(&ops, None);
    let held = async {
        pause.reached().await;
        for sort in ["n", "u", "x", "c"] {
            assert_reads(&engine, &table, "p", sort, None, "held").await;
        }
        for sort in ["e", "d"] {
            assert_reads(&engine, &table, "p", sort, Some("committed"), "held").await;
        }
        let n = key("p", "n");
        let get = engine
            .transact_get_items(&[TransactGetOp {
                key_info: &table,
                key: &n,
            }])
            .await;
        match get {
            Err(StorageError::TransactionCanceled(reasons)) => {
                assert_eq!(reasons[0].code, "TransactionConflict", "{reasons:?}");
            }
            other => panic!("held: TransactGetItems of (p, n) answered {other:?}"),
        }
        pause.release();
    };
    let (result, ()) = tokio::join!(transaction, held);
    result.expect("the transaction commits once released");

    assert_reads(&engine, &table, "p", "n", Some("uncommitted"), "committed").await;
    assert_reads(&engine, &table, "p", "u", Some("uncommitted"), "committed").await;
    assert_reads(&engine, &table, "p", "e", Some("uncommitted"), "committed").await;
    assert_reads(&engine, &table, "p", "d", None, "committed").await;
    assert_reads(&engine, &table, "p", "c", None, "committed").await;
    assert_reads(&engine, &table, "p", "x", None, "committed").await;
}

/// Leaves a row PREPARE planted at (`p`, `sort`) for each of `planted`, as
/// a cancelled transaction whose rollback stops leaves them. A first
/// transaction, held after PREPARE, keeps its marker on (`p`, `holder`). For
/// each of `planted`, which sort before it, another one puts that key and
/// then the planted key: PREPARE plants it first (key order), finds the held
/// key, and cancels with TransactionConflict. Its rollback write of the
/// planted key fails (`fail_rollback_write`), so the planted row stays until
/// recovery, which these tests do not run. `while_held` runs after the
/// cancels, with the first transaction still held; that one then commits
/// `holder`.
pub(crate) async fn plant_rows<F, Fut>(
    engine: &CassandraEngine,
    table: &TableKeyInfo,
    holder: &str,
    planted: &[&str],
    while_held: F,
) where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let none = ExpressionMaps::default();
    let held_item = item("p", holder, "holder");
    let held_ops = vec![put(table, &held_item, &none)];
    let holder_item = item("p", holder, "cancelled");
    let pk = extenddb_storage::util::composite_pk_to_text(&key("p", holder), &table.key_schema)
        .expect("the partition key text");

    let pause = pause_after_prepare(&table.account_id);
    let held = engine.transact_write_items(&held_ops, None);
    let cancelled = async {
        pause.reached().await;
        for sort in planted {
            let planted_item = item("p", sort, "cancelled");
            let cancelled_ops = vec![
                put(table, &holder_item, &none),
                put(table, &planted_item, &none),
            ];
            extenddb_storage_cassandra::test_hooks::fail_rollback_write(&table.account_id, &pk);
            match engine.transact_write_items(&cancelled_ops, None).await {
                Err(StorageError::TransactionCanceled(reasons)) => {
                    assert_eq!(reasons[0].code, "TransactionConflict", "{reasons:?}");
                }
                other => panic!("the transaction of (p, {sort}) answered {other:?}"),
            }
            assert_eq!(
                row_count(engine, table, "p", sort).await,
                1,
                "the rollback removed the row it planted for (p, {sort}): \
                 the scenario needs a stopped rollback"
            );
        }
        while_held().await;
        pause.release();
    };
    let (result, ()) = tokio::join!(held, cancelled);
    result.expect("the held transaction commits once released");
}

/// A cancelled transaction whose rollback stops leaves the row it planted
/// for the new key (`p`, `a`). Every read of that key answers no item, while
/// the transaction that held the other key is in flight and after it
/// commits, as the service answers after a cancelled transaction.
#[tokio::test]
async fn test_reads_of_a_key_a_cancelled_transaction_left_planted_answer_no_item() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (table, _drop) = indexed_table(&engine, "TxnRollbackStopped").await;
    plant_rows(&engine, &table, "b", &["a"], || {
        assert_reads(&engine, &table, "p", "a", None, "after the cancel")
    })
    .await;
    assert_reads(&engine, &table, "p", "b", Some("holder"), "after both").await;
    assert_reads(&engine, &table, "p", "a", None, "after both").await;
}
