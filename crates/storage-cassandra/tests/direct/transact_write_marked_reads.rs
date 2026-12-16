// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct integration tests for the reads of rows under a marker that the
//! other transaction tests leave out: a read whose transaction finishes
//! between its row read and its ledger read, a row under a TTL claim (a marker
//! with no ledger entry), and a Query, through the engine, whose Limit is
//! reached at the far end of its sort key condition over keys a transaction
//! holds, and a Query, through the engine, of the keys a transaction holds
//! before and after its commit point.

use std::sync::Arc;
use std::time::Duration;

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::TableKeyInfo;
use extenddb_storage::DataEngine;
use extenddb_storage::ReadOptions;
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::test_hooks::transact_prepared::{
    pause_after_first_commit, pause_before_ledger_read,
};
use serde_json::{Value, json};

use crate::helpers::{setup_engine, test_config};
use crate::transact_write_uncommitted_reads::{
    assert_reads, indexed_table, item, key, plant_rows, put,
};

/// Whether the ledger of `table`'s account holds no entry.
async fn ledger_is_empty(engine: &CassandraEngine, table: &TableKeyInfo) -> bool {
    let cql = format!(
        "SELECT txn_id FROM {}.transaction_ledger",
        engine.account_keyspace(&table.account_id)
    );
    engine
        .session_arc()
        .query(cql)
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap_or_default()
        .is_empty()
}

/// A transaction puts the new keys `e` and `n` and is held after `e`
/// committed. A GetItem of `n` reads its row (planted, under the marker) and
/// is held before its ledger read; the transaction then finishes and its
/// ledger entry is deleted. The GetItem goes on, finds no entry, reads the
/// row again and answers the committed `n`.
#[tokio::test]
async fn test_a_read_whose_transaction_finished_before_its_ledger_read_answers_the_item() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (table, _drop) = indexed_table(&engine, "TxnLedgerGone").await;
    let none = ExpressionMaps::default();
    let (e, n) = (item("p", "e", "new"), item("p", "n", "new"));
    let ops = vec![put(&table, &e, &none), put(&table, &n, &none)];
    let commit = pause_after_first_commit(&table.account_id);
    let transaction = engine.transact_write_items(&ops, None);
    let probe = async {
        commit.reached().await;
        let ledger = pause_before_ledger_read(&table.account_id);
        let n_key = key("p", "n");
        let read = engine.get_item(&table, &n_key, ReadOptions::default());
        let driver = async {
            ledger.reached().await;
            commit.release();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            while !ledger_is_empty(&engine, &table).await {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the ledger entry is still there after 30 s"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            ledger.release();
        };
        let (got, ()) = tokio::join!(read, driver);
        got.unwrap()
    };
    let (result, got) = tokio::join!(transaction, probe);
    result.expect("the transaction commits");
    assert_eq!(
        got.as_ref().and_then(|i| i.get("val")),
        Some(&extenddb_core::types::AttributeValue::S("new".to_owned())),
        "the read answered {got:?}"
    );
}

/// A committed item under a TTL claim (a marker with no ledger entry) reads
/// as that item on GetItem, Query and Scan, while claimed and after release.
#[tokio::test]
async fn test_a_ttl_claimed_row_reads_as_its_item() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (table, _drop) = indexed_table(&engine, "TxnTtlClaimRead").await;
    let none = ExpressionMaps::default();
    let stored = item("p", "t", "committed");
    engine
        .put_item(&table, stored.clone(), false, None, &none, None)
        .await
        .unwrap();
    let k = key("p", "t");
    let claim = engine
        .acquire_ttl_mutation_claim(
            &table,
            &k,
            Some(serde_json::to_string(&stored).unwrap().as_str()),
        )
        .await
        .expect("claim");
    assert!(claim.is_some(), "no TTL claim was taken");
    assert_reads(&engine, &table, "p", "t", Some("committed"), "claimed").await;
    engine.release_ttl_mutation_claim(&table, &k, claim).await;
    assert_reads(&engine, &table, "p", "t", Some("committed"), "released").await;
}

/// A context for the engine's Query handler over `table`.
fn context(
    engine: Arc<CassandraEngine>,
    table: &TableKeyInfo,
) -> extenddb_engine::OperationContext {
    let mut authorized = extenddb_engine::AuthorizedKeyInfo::new();
    authorized.insert(table.table_name.clone(), Some(table.clone()));
    extenddb_engine::OperationContext {
        storage: engine,
        backup: Arc::new(extenddb_engine::BackupRuntime::new(1)),
        limits: Arc::new(LimitsConfig::default()),
        region: Arc::from("us-east-1"),
        account_id: Arc::from(table.account_id.as_str()),
        import_paths: Arc::from(Vec::new()),
        export_paths: Arc::from(Vec::new()),
        authorized_key_info: authorized,
        auth_cache: Default::default(),
        table_key_info_lookup: None,
        item_authorizer: None,
    }
}

/// Count, ScannedCount and the sort key of the LastEvaluatedKey that a Query
/// of partition `p` with `sort BETWEEN c01 AND c04` answers.
async fn far_end_page(
    ctx: &extenddb_engine::OperationContext,
    table: &str,
    limit: i64,
    forward: bool,
    start: Option<&str>,
    count_only: bool,
) -> (i64, i64, Option<String>) {
    let mut body = json!({
        "TableName": table,
        "KeyConditionExpression": "id = :p AND #s BETWEEN :a AND :b",
        "ExpressionAttributeNames": {"#s": "sort"},
        "ExpressionAttributeValues": {":p": {"S": "p"}, ":a": {"S": "c01"}, ":b": {"S": "c04"}},
        "Limit": limit,
        "ScanIndexForward": forward,
        "ConsistentRead": true,
    });
    if let Some(start) = start {
        body["ExclusiveStartKey"] = json!({"id": {"S": "p"}, "sort": {"S": start}});
    }
    if count_only {
        body["Select"] = json!("COUNT");
    }
    let out = tokio::time::timeout(
        Duration::from_secs(30),
        extenddb_engine::handle_query(body, ctx),
    )
    .await
    .expect("a Query within 30 s")
    .expect("the Query")
    .body;
    let sort = out
        .get("LastEvaluatedKey")
        .and_then(|k| k.get("sort"))
        .and_then(|s| s.get("S"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    (
        out["Count"].as_i64().expect("Count"),
        out["ScannedCount"].as_i64().expect("ScannedCount"),
        sort,
    )
}

/// The keys c01 to c04 of partition `p` are held (rows a stopped rollback
/// left planted). A Query of `sort BETWEEN c01 AND c04` with a Limit passes
/// over them: no item, nothing in ScannedCount, no LastEvaluatedKey, whether
/// its Limit is reached at the far end of the condition or before it.
#[tokio::test]
async fn test_a_query_over_held_keys_counts_none() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(
        CassandraEngine::new(&test_config(), "us-east-1")
            .await
            .unwrap(),
    );
    let (table, _drop) = indexed_table(&engine, "TxnHeldFarEnd").await;
    plant_rows(
        &engine,
        &table,
        "z",
        &["c01", "c02", "c03", "c04"],
        || async {},
    )
    .await;
    let ctx = context(Arc::clone(&engine), &table);
    let name = table.table_name.as_str();
    let none = (0, 0, None);
    assert_eq!(
        far_end_page(&ctx, name, 2, true, Some("c02"), false).await,
        none,
        "Limit 2 after c02"
    );
    assert_eq!(
        far_end_page(&ctx, name, 4, true, None, false).await,
        none,
        "Limit 4 forward"
    );
    assert_eq!(
        far_end_page(&ctx, name, 4, false, None, false).await,
        none,
        "Limit 4 backward"
    );
    assert_eq!(
        far_end_page(&ctx, name, 3, true, Some("c01"), false).await,
        none,
        "Limit 3 after c01"
    );
    assert_eq!(
        far_end_page(&ctx, name, 4, true, None, true).await,
        none,
        "Select COUNT Limit 4"
    );
    assert_eq!(
        far_end_page(&ctx, name, 2, true, None, false).await,
        none,
        "Limit 2 from the start"
    );
}

/// Partition `p` holds the items `a`, `d` and `z`. A transaction deletes `d`
/// and puts a key of another partition, and is held after PREPARE. A Query of
/// `p` with Limit 1 after `a` reads `d` under the marker and is held before
/// its ledger read; the transaction then commits, which removes `d` and its
/// ledger entry. The read goes on, finds no entry and no row, and answers
/// `d` as a held key with its LastEvaluatedKey, so the next page reads `z`.
#[tokio::test]
async fn test_a_read_whose_row_a_finished_transaction_removed_keeps_its_key() {
    use extenddb_core::types::ReturnValuesOnConditionCheckFailure;
    use extenddb_storage::{ReadRow, TransactWriteOp};
    use extenddb_storage_cassandra::test_hooks::transact_prepared::pause_after_prepare;

    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (table, _drop) = indexed_table(&engine, "TxnRereadGone").await;
    let none = ExpressionMaps::default();
    for sort in ["a", "d", "z"] {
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
    let d = key("p", "d");
    let other = item("q", "x", "new");
    let ops = vec![
        TransactWriteOp::Delete {
            key_info: &table,
            key: &d,
            condition: None,
            maps: &none,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        },
        put(&table, &other, &none),
    ];
    let condition = extenddb_core::expression::KeyCondition {
        pk_path: vec![extenddb_core::expression::PathElement::Attribute(
            "id".to_owned(),
        )],
        pk_value: extenddb_core::expression::Expr::Placeholder(":pk".to_owned()),
        sk_condition: None,
        extra_pk_conditions: vec![],
        extra_sk_conditions: vec![],
    };
    let maps = ExpressionMaps::new(
        std::collections::HashMap::new(),
        std::collections::HashMap::from([(
            ":pk".to_owned(),
            extenddb_core::types::AttributeValue::S("p".to_owned()),
        )]),
    );
    let after_a = key("p", "a");
    let prepared = pause_after_prepare(&table.account_id);
    let transaction = engine.transact_write_items(&ops, None);
    let probe = async {
        prepared.reached().await;
        let ledger = pause_before_ledger_read(&table.account_id);
        let read = engine.query_rows(
            &table,
            &condition,
            &maps,
            true,
            Some(1),
            Some(&after_a),
            None,
            ReadOptions::default(),
        );
        let driver = async {
            ledger.reached().await;
            prepared.release();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            while !ledger_is_empty(&engine, &table).await {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "the ledger entry is still there after 30 s"
                );
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            ledger.release();
        };
        let (page, ()) = tokio::join!(
            async { tokio::time::timeout(Duration::from_secs(60), read).await },
            driver
        );
        page.expect("a read within 60 s").unwrap()
    };
    let (result, (rows, last)) = tokio::join!(transaction, probe);
    result.expect("the transaction commits");
    let sort = |i: &extenddb_core::types::Item| i.get("sort").cloned();
    assert_eq!(
        rows,
        vec![ReadRow::Held(key("p", "d"))],
        "the read of d answered {rows:?}"
    );
    let last = last.expect("the page ends with a LastEvaluatedKey");
    assert_eq!(sort(&last), sort(&key("p", "d")));
    let (next, _) = engine
        .query_rows(
            &table,
            &condition,
            &maps,
            true,
            Some(1),
            Some(&last),
            None,
            ReadOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(next, vec![ReadRow::Item(item("p", "z", "committed"))]);
}

/// The `sort` and `val` of each item, Count, ScannedCount and the sort key of
/// the LastEvaluatedKey that a Query of partition `p` through the engine
/// answers.
async fn partition_page(
    ctx: &extenddb_engine::OperationContext,
    table: &str,
    limit: Option<i64>,
) -> (Vec<(String, String)>, i64, i64, Option<String>) {
    let mut body = json!({
        "TableName": table,
        "KeyConditionExpression": "id = :p",
        "ExpressionAttributeValues": {":p": {"S": "p"}},
        "ConsistentRead": true,
    });
    if let Some(limit) = limit {
        body["Limit"] = json!(limit);
    }
    let out = tokio::time::timeout(
        Duration::from_secs(30),
        extenddb_engine::handle_query(body, ctx),
    )
    .await
    .expect("a Query within 30 s")
    .expect("the Query")
    .body;
    let s = |v: &Value, name: &str| v[name]["S"].as_str().map(str::to_owned);
    let items = out["Items"]
        .as_array()
        .expect("Items")
        .iter()
        .map(|i| (s(i, "sort").expect("sort"), s(i, "val").expect("val")))
        .collect();
    (
        items,
        out["Count"].as_i64().expect("Count"),
        out["ScannedCount"].as_i64().expect("ScannedCount"),
        out.get("LastEvaluatedKey").and_then(|k| s(k, "sort")),
    )
}

/// Partition `p` holds `d` and `e`. A transaction updates `e`, puts the new
/// `n` and deletes `d`. Held after PREPARE, a Query of `p` through the engine
/// answers the stored `d` and `e` and counts them, and passes over the row
/// PREPARE planted for `n`. Held after `e` committed, it answers `e` and `n`
/// as the transaction writes them, and passes over `d`.
#[tokio::test]
async fn test_a_query_answers_each_held_key_as_its_point_in_the_window() {
    use extenddb_core::types::ReturnValuesOnConditionCheckFailure;
    use extenddb_storage::TransactWriteOp;
    use extenddb_storage_cassandra::test_hooks::transact_prepared::pause_after_prepare;

    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(
        CassandraEngine::new(&test_config(), "us-east-1")
            .await
            .unwrap(),
    );
    let (table, _drop) = indexed_table(&engine, "TxnHeldQueryWindow").await;
    let none = ExpressionMaps::default();
    for sort in ["d", "e"] {
        engine
            .put_item(&table, item("p", sort, "stored"), false, None, &none, None)
            .await
            .unwrap();
    }
    let (actions, maps) = crate::transact_write_uncommitted_reads::set_val("new");
    let (d, e) = (key("p", "d"), key("p", "e"));
    let n = item("p", "n", "new");
    let ops = vec![
        TransactWriteOp::Update {
            key_info: &table,
            key: &e,
            actions: &actions,
            condition: None,
            maps: &maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        },
        put(&table, &n, &none),
        TransactWriteOp::Delete {
            key_info: &table,
            key: &d,
            condition: None,
            maps: &none,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        },
    ];
    let ctx = context(Arc::clone(&engine), &table);
    let name = table.table_name.as_str();
    let pair = |sort: &str, val: &str| (sort.to_owned(), val.to_owned());
    let prepared = pause_after_prepare(&table.account_id);
    let transaction = engine.transact_write_items(&ops, None);
    let probe = async {
        prepared.reached().await;
        let stored = vec![pair("d", "stored"), pair("e", "stored")];
        assert_eq!(
            partition_page(&ctx, name, None).await,
            (stored.clone(), 2, 2, None),
            "after PREPARE"
        );
        assert_eq!(
            partition_page(&ctx, name, Some(2)).await,
            (stored, 2, 2, Some("e".to_owned())),
            "after PREPARE, Limit 2"
        );
        let committed = pause_after_first_commit(&table.account_id);
        prepared.release();
        committed.reached().await;
        let written = vec![pair("e", "new"), pair("n", "new")];
        assert_eq!(
            partition_page(&ctx, name, None).await,
            (written.clone(), 2, 2, None),
            "after e committed"
        );
        assert_eq!(
            partition_page(&ctx, name, Some(2)).await,
            (written, 2, 2, Some("n".to_owned())),
            "after e committed, Limit 2"
        );
        committed.release();
    };
    let (result, ()) = tokio::join!(transaction, probe);
    result.expect("the transaction commits once released");
}
