// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct integration tests for the reads that page over, or index, rows a
//! transaction's PREPARE planted and a stopped rollback left in place
//! (`transact_write_uncommitted_reads::plant_rows`): a storage Query or Scan
//! with a Limit reports them as held keys, and a GSI backfill does not index
//! them. A
//! committed row that kept `created_to_prepare` is read as the item it holds.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use extenddb_core::expression::{Expr, ExpressionMaps, KeyCondition, PathElement};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, CreateGsiAction, GlobalSecondaryIndexUpdate, Item,
    KeySchemaElement, KeyType, Projection, ProjectionType, ScalarAttributeType, TableKeyInfo,
    UpdateTableInput,
};
use extenddb_storage::{DataEngine, ReadOptions, ReadRow, TableEngine};
use extenddb_storage_cassandra::CassandraEngine;

use crate::helpers::{setup_engine, test_config};
use crate::transact_write_uncommitted_reads::{indexed_table, item, plant_rows};

fn s(value: &str) -> AttributeValue {
    AttributeValue::S(value.to_owned())
}

fn sort_of(item: &Item) -> String {
    match item.get("sort") {
        Some(AttributeValue::S(sort)) => sort.clone(),
        other => format!("{other:?}"),
    }
}

/// Each page of a read of partition `p` with `limit`, as the rows it read
/// (`a` for an item, `held b` for a held key) and the sort key of its
/// LastEvaluatedKey. `read(start)` runs one read; each read has 30 s.
async fn pages<F, Fut>(mut read: F) -> Vec<(Vec<String>, Option<String>)>
where
    F: FnMut(Option<Item>) -> Fut,
    Fut: std::future::Future<Output = extenddb_storage::ReadRowsResult>,
{
    let (mut pages, mut start) = (Vec::new(), None);
    for _ in 0..20 {
        let (rows, last) = tokio::time::timeout(Duration::from_secs(30), read(start.take()))
            .await
            .expect("a read within 30 s")
            .unwrap();
        let rows = rows
            .iter()
            .map(|row| match row {
                ReadRow::Item(item) => sort_of(item),
                ReadRow::Held(key) => format!("held {}", sort_of(key)),
            })
            .collect();
        pages.push((rows, last.as_ref().map(sort_of)));
        match last {
            Some(last) => start = Some(last),
            None => return pages,
        }
    }
    panic!("more than 20 pages: {pages:?}");
}

fn page_shapes(spec: &[(&[&str], Option<&str>)]) -> Vec<(Vec<String>, Option<String>)> {
    spec.iter()
        .map(|(rows, last)| {
            (
                rows.iter().map(|row| (*row).to_owned()).collect(),
                last.map(str::to_owned),
            )
        })
        .collect()
}

/// Partition `p` holds the items `a` and `d`, the rows PREPARE planted for
/// `b` and `c`, and the item `z` of the transaction that held its key. A
/// Query and a Scan of storage with a Limit read `b` and `c` as held keys,
/// each one row of the Limit, and a read can end at one with its key as the
/// LastEvaluatedKey, so the engine reads on after it. The items alone
/// (`DataEngine::query`) leave such a read empty with the key.
#[tokio::test]
async fn test_a_storage_read_with_a_limit_reports_held_keys() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (table, _drop) = indexed_table(&engine, "TxnPlantedQueryPages").await;
    let none = ExpressionMaps::default();
    for sort in ["a", "d"] {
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
    plant_rows(&engine, &table, "z", &["b", "c"], || async {}).await;

    let condition = KeyCondition {
        pk_path: vec![PathElement::Attribute("id".to_owned())],
        pk_value: Expr::Placeholder(":pk".to_owned()),
        sk_condition: None,
        extra_pk_conditions: vec![],
        extra_sk_conditions: vec![],
    };
    let maps = ExpressionMaps::new(HashMap::new(), HashMap::from([(":pk".to_owned(), s("p"))]));
    let query = |limit: i64, forward: bool| {
        let (engine, table, condition, maps) = (&engine, &table, &condition, &maps);
        move |start: Option<Item>| async move {
            engine
                .query_rows(
                    table,
                    condition,
                    maps,
                    forward,
                    Some(limit),
                    start.as_ref(),
                    None,
                    ReadOptions::default(),
                )
                .await
        }
    };
    let scan = |limit: i64| {
        let (engine, table) = (&engine, &table);
        move |start: Option<Item>| async move {
            engine
                .scan_rows(
                    table,
                    Some(limit),
                    start.as_ref(),
                    None,
                    None,
                    None,
                    ReadOptions::default(),
                )
                .await
        }
    };
    let forward_1 = page_shapes(&[
        (&["a"], Some("a")),
        (&["held b"], Some("b")),
        (&["held c"], Some("c")),
        (&["d"], Some("d")),
        (&["z"], None),
    ]);
    assert_eq!(
        pages(query(1, true)).await,
        forward_1,
        "Query Limit 1, forward"
    );
    assert_eq!(pages(scan(1)).await, forward_1, "Scan Limit 1");
    let forward_2 = page_shapes(&[
        (&["a", "held b"], Some("b")),
        (&["held c", "d"], Some("d")),
        (&["z"], None),
    ]);
    assert_eq!(
        pages(query(2, true)).await,
        forward_2,
        "Query Limit 2, forward"
    );
    assert_eq!(pages(scan(2)).await, forward_2, "Scan Limit 2");
    assert_eq!(
        pages(query(3, true)).await,
        page_shapes(&[(&["a", "held b", "held c"], Some("c")), (&["d", "z"], None)]),
        "Query Limit 3, forward"
    );
    assert_eq!(
        pages(query(2, false)).await,
        page_shapes(&[
            (&["z", "d"], Some("d")),
            (&["held c", "held b"], Some("b")),
            (&["a"], None),
        ]),
        "Query Limit 2, backward"
    );

    // The items alone: the page of two held keys is empty, with the key.
    let (items, last) = tokio::time::timeout(
        Duration::from_secs(30),
        engine.query(
            &table,
            &condition,
            &maps,
            true,
            Some(2),
            Some(&crate::transact_write_uncommitted_reads::key("p", "a")),
            None,
            ReadOptions::default(),
        ),
    )
    .await
    .expect("a read within 30 s")
    .unwrap();
    assert!(items.is_empty(), "{items:?}");
    assert_eq!(last.as_ref().map(sort_of).as_deref(), Some("c"));
}

/// The `UpdateTable` input that adds the GSI `late`, keyed on `zl`.
fn late_index(table_name: &str) -> UpdateTableInput {
    let string = |name: &str| AttributeDefinition {
        attribute_name: name.to_owned(),
        attribute_type: ScalarAttributeType::S,
    };
    UpdateTableInput {
        sse_specification: None,
        replica_updates: None,
        warm_throughput: None,
        table_name: table_name.to_owned(),
        billing_mode: None,
        table_throughput_mode: None,
        provisioned_throughput: None,
        deletion_protection_enabled: None,
        global_secondary_index_updates: Some(vec![GlobalSecondaryIndexUpdate {
            create: Some(CreateGsiAction {
                index_name: "late".to_owned(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "zl".to_owned(),
                    key_type: KeyType::Hash,
                }],
                projection: Projection {
                    projection_type: ProjectionType::All,
                    non_key_attributes: None,
                },
                provisioned_throughput: None,
                warm_throughput: None,
            }),
            update: None,
            delete: None,
        }]),
        attribute_definitions: Some(vec![
            string("id"),
            string("sort"),
            string("zl"),
            string("zg"),
        ]),
        stream_specification: None,
        table_class: None,
        on_demand_throughput: None,
        vector_index_updates: None,
    }
}

/// The status of the index `name` of the table `table_id` in the catalog.
async fn index_status(engine: &CassandraEngine, table_id: &str, name: &str) -> String {
    use cdrs_tokio::types::IntoRustByName as _;
    let rows = extenddb_storage_cassandra::cassandra_util::query_rows::<
        extenddb_storage::error::StorageError,
    >(
        &engine.session_arc(),
        &format!(
            "SELECT index_status FROM {}.indexes WHERE table_id = ? AND index_name = ?",
            engine.catalog_keyspace()
        ),
        cdrs_tokio::query_values!(table_id, name),
        "index_status",
    )
    .await
    .unwrap();
    rows.first()
        .and_then(|row| row.get_by_name("index_status").ok().flatten())
        .unwrap_or_default()
}

/// A GSI added while a stopped rollback leaves the row PREPARE planted for
/// (`p`, `a`) holds no row for it: a Query of the GSI on `a`'s key answers no
/// item. The item `b` committed before the GSI was added is indexed, and so is
/// `m`, a committed item whose row carries `created_to_prepare` and no marker.
#[tokio::test]
async fn test_a_gsi_backfill_does_not_index_a_planted_row() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(
        CassandraEngine::new(&test_config(), "us-east-1")
            .await
            .unwrap(),
    );
    let (table, _drop) = indexed_table(&engine, "TxnPlantedBackfill").await;
    plant_rows(&engine, &table, "b", &["a"], || async {}).await;
    // A committed item whose row carries created_to_prepare and no marker
    // (a single-item write over a row a faulty release left, #1772) is an
    // item, and the backfill indexes it.
    engine
        .put_item(
            &table,
            item("p", "m", "committed"),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .unwrap();
    flag_created_to_prepare(&engine, &table, "m").await;
    tokio::time::sleep(Duration::from_millis(350)).await;
    engine.process_control_plane_transitions().await.unwrap();

    let shutdown = extenddb_storage::CancellationToken::new();
    let _worker = extenddb_storage_cassandra::workers::spawn_gsi_backfill_recovery_for_tests(
        engine.clone(),
        &table.account_id,
        Duration::from_secs(120),
        Duration::from_secs(60),
        shutdown.clone(),
    );
    engine
        .update_table(&table.account_id, late_index(&table.table_name))
        .await
        .expect("add the index");
    // The backfill recreates the index table first, and its schema change
    // can take a minute on a loaded node.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(180);
    loop {
        engine.process_control_plane_transitions().await.unwrap();
        let status = index_status(&engine, &table.table_id, "late").await;
        if status == "ACTIVE" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the index is still {status}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    let on = |zl: &str| {
        let condition = KeyCondition {
            pk_path: vec![PathElement::Attribute("zl".to_owned())],
            pk_value: Expr::Placeholder(":pk".to_owned()),
            sk_condition: None,
            extra_pk_conditions: vec![],
            extra_sk_conditions: vec![],
        };
        let maps = ExpressionMaps::new(HashMap::new(), HashMap::from([(":pk".to_owned(), s(zl))]));
        (condition, maps)
    };
    let (condition, maps) = on("l-b");
    let (indexed, _) = engine
        .query(
            &table,
            &condition,
            &maps,
            true,
            None,
            None,
            Some("late"),
            ReadOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        indexed.iter().map(sort_of).collect::<Vec<_>>(),
        ["b"],
        "the backfill did not index the committed item"
    );
    let (condition, maps) = on("l-a");
    let (planted, _) = engine
        .query(
            &table,
            &condition,
            &maps,
            true,
            None,
            None,
            Some("late"),
            ReadOptions::default(),
        )
        .await
        .unwrap();
    assert!(
        planted.is_empty(),
        "the backfill indexed the planted row: {planted:?}"
    );
    let (condition, maps) = on("l-m");
    let (flagged, _) = engine
        .query(
            &table,
            &condition,
            &maps,
            true,
            None,
            None,
            Some("late"),
            ReadOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        flagged.iter().map(sort_of).collect::<Vec<_>>(),
        ["m"],
        "the backfill did not index the flagged row without a marker"
    );
    shutdown.cancel();
}

/// Sets `created_to_prepare` on the row at (`p`, `sort`) with CQL.
async fn flag_created_to_prepare(engine: &CassandraEngine, table: &TableKeyInfo, sort: &str) {
    let cql = format!(
        "UPDATE {}.items_{} SET created_to_prepare = true WHERE pk = ? AND sk_s = ?",
        engine.account_keyspace(&table.account_id),
        table.table_id.replace('-', "_")
    );
    let pk = extenddb_storage::util::pk_to_text(&s("p"))
        .unwrap()
        .into_owned();
    engine
        .session_arc()
        .query_with_values(cql, cdrs_tokio::query_values!(pk, sort))
        .await
        .expect("set created_to_prepare");
}

/// An earlier release committed a transacted item without clearing
/// `created_to_prepare`; the commit wrote `last_committed_txn_timestamp`. A
/// transaction held after PREPARE of an Update sets its marker on that row,
/// and every read answers the stored item. A row that carries the flag and no
/// marker, as a single-item write over such a row leaves it, is an item too.
#[tokio::test]
async fn test_a_committed_row_that_kept_created_to_prepare_is_an_item() {
    use crate::transact_write_uncommitted_reads::{assert_reads, put, set_val};
    use extenddb_core::types::ReturnValuesOnConditionCheckFailure;
    use extenddb_storage::TransactWriteOp;
    use extenddb_storage_cassandra::test_hooks::transact_prepared::pause_after_prepare;

    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (table, _drop) = indexed_table(&engine, "TxnPlantedFlagKept").await;
    let none = ExpressionMaps::default();
    let committed = item("p", "l", "committed");
    engine
        .transact_write_items(&[put(&table, &committed, &none)], None)
        .await
        .unwrap();
    flag_created_to_prepare(&engine, &table, "l").await;
    engine
        .put_item(
            &table,
            item("p", "m", "committed"),
            false,
            None,
            &none,
            None,
        )
        .await
        .unwrap();
    flag_created_to_prepare(&engine, &table, "m").await;
    assert_reads(&engine, &table, "p", "m", Some("committed"), "no marker").await;

    let (actions, maps) = set_val("uncommitted");
    let l = crate::transact_write_uncommitted_reads::key("p", "l");
    let ops = vec![TransactWriteOp::Update {
        key_info: &table,
        key: &l,
        actions: &actions,
        condition: None,
        maps: &maps,
        return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
        stream: None,
    }];
    let pause = pause_after_prepare(&table.account_id);
    let transaction = engine.transact_write_items(&ops, None);
    let held = async {
        pause.reached().await;
        assert_reads(&engine, &table, "p", "l", Some("committed"), "held").await;
        pause.release();
    };
    let (result, ()) = tokio::join!(transaction, held);
    result.expect("the transaction commits once released");
    assert_reads(&engine, &table, "p", "l", Some("uncommitted"), "committed").await;
}
