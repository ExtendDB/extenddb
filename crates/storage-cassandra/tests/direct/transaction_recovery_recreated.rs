// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Recovery of a COMMITTING entry whose table is deleted and created again
//! under the same name while recovery holds inside its read of a table by
//! id (#1718), at the TTL reconcile and the index row steps of the commit
//! arm. The key info read back belongs to the new table, so recovery treats
//! the old table as gone at that step: the new table's TTL queue and index
//! get nothing of the old item.

use std::sync::Arc;

use cdrs_tokio::types::IntoRustByName as _;
use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, CreateTableInput, DeleteTableInput, GsiInput, Item,
    KeySchemaElement, KeyType, Projection, ProjectionType, ScalarAttributeType, TableKeyInfo,
};
use extenddb_storage::DataEngine as _;
use extenddb_storage::MetadataEngine as _;
use extenddb_storage::TableEngine as _;
use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::cassandra_util::query_rows;
use extenddb_storage_cassandra::data::transaction_ledger::TransactionState;
use extenddb_storage_cassandra::test_hooks::transact_token::{self, TokenPoint};
use uuid::Uuid;

use crate::helpers::{TestTable, setup_engine};
use crate::transact_token_support::reached;
use crate::transaction_recovery_tables::{activate, plant_marker};

/// The CQL name of the data table of `key_info`.
fn data_table_of(engine: &CassandraEngine, key_info: &TableKeyInfo) -> String {
    format!(
        "{}.items_{}",
        engine.account_keyspace(&key_info.account_id),
        key_info.table_id.replace('-', "_")
    )
}

/// CreateTable in `account` with hash key `id` and GSI `GsiIdx` on `gpk`.
async fn create_with_gsi(engine: &CassandraEngine, account: &str, name: &str) -> TableKeyInfo {
    let key_schema = vec![KeySchemaElement {
        attribute_name: "id".into(),
        key_type: KeyType::Hash,
    }];
    let attribute_definitions = vec![
        AttributeDefinition {
            attribute_name: "id".into(),
            attribute_type: ScalarAttributeType::S,
        },
        AttributeDefinition {
            attribute_name: "gpk".into(),
            attribute_type: ScalarAttributeType::S,
        },
    ];
    let gsi = GsiInput {
        index_name: "GsiIdx".into(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "gpk".into(),
            key_type: KeyType::Hash,
        }],
        projection: Projection {
            projection_type: ProjectionType::All,
            non_key_attributes: None,
        },
        provisioned_throughput: None,
        warm_throughput: None,
    };
    let description = engine
        .create_table(
            account,
            CreateTableInput {
                table_name: name.into(),
                key_schema: key_schema.clone(),
                attribute_definitions: attribute_definitions.clone(),
                local_secondary_indexes: None,
                global_secondary_indexes: Some(vec![gsi]),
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
            },
        )
        .await
        .expect("create the table again");
    TableKeyInfo {
        table_name: name.into(),
        account_id: account.into(),
        table_id: description.table_id,
        key_schema: key_schema.clone(),
        base_key_schema: key_schema,
        attribute_definitions,
        has_lsi: false,
        global_secondary_indexes: Vec::new(),
        local_secondary_indexes: Vec::new(),
        vector_indexes: Vec::new(),
        stream_specification: None,
        creation_date_time: 0.0,
    }
}

/// The rows of the account's `gsi_pending` queue and of the `GsiIdx` index
/// table of `key_info`.
async fn index_rows(engine: &CassandraEngine, key_info: &TableKeyInfo) -> (usize, usize) {
    let keyspace = engine.account_keyspace(&key_info.account_id);
    let pending = query_rows::<StorageError>(
        &engine.session_arc(),
        &format!("SELECT id FROM {keyspace}.gsi_pending"),
        cdrs_tokio::query_values!(),
        "gsi_pending",
    )
    .await
    .unwrap()
    .len();
    let rows = query_rows::<StorageError>(
        &engine.session_arc(),
        &format!(
            "SELECT index_id FROM {}.indexes WHERE table_id = ? AND index_name = ?",
            engine.catalog_keyspace()
        ),
        cdrs_tokio::query_values!(key_info.table_id.as_str(), "GsiIdx"),
        "index id",
    )
    .await
    .unwrap();
    let index_id: String = rows[0].get_r_by_name("index_id").unwrap();
    let table = extenddb_storage_cassandra::data::ddl::index_table_name(&index_id);
    let index = query_rows::<StorageError>(
        &engine.session_arc(),
        &format!("SELECT * FROM {keyspace}.{table}"),
        cdrs_tokio::query_values!(),
        "index rows",
    )
    .await
    .unwrap()
    .len();
    (pending, index)
}

/// The expirations queued under `table_id`.
async fn ttl_rows(engine: &CassandraEngine, keyspace: &str, table_id: &str) -> Vec<i64> {
    query_rows::<StorageError>(
        &engine.session_arc(),
        &format!(
            "SELECT expires_at FROM {keyspace}.ttl_expirations WHERE table_id = ? ALLOW FILTERING"
        ),
        cdrs_tokio::query_values!(table_id),
        "the TTL queue",
    )
    .await
    .unwrap()
    .iter()
    .map(|row| row.get_r_by_name("expires_at").unwrap())
    .collect()
}

/// Which commit step holds while the table is created again.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Step {
    /// The second read of a table by id: the TTL reconcile.
    TtlReconcile,
    /// The third: the index row sync.
    IndexRows,
}

/// Recover a COMMITTING Put on table `name`, held at `step`; delete the
/// table and create it again under the same name (with TTL on, or with the
/// same GSI), then release. The entry is resolved, and the new table's TTL
/// queue and index are as they were before the release.
async fn recreate_at(step: Step, name: &str) {
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::with_gsi(&engine, name, "GsiIdx", "gpk").await;
    activate(&engine).await;
    let account = table.key_info.account_id.clone();
    let keyspace = engine.account_keyspace(&account);
    let old_data = data_table_of(&engine, &table.key_info);

    let pre = Item::from([
        ("id".to_owned(), AttributeValue::S("e".into())),
        ("gpk".to_owned(), AttributeValue::S("g1".into())),
    ]);
    let mut committed = pre.clone();
    let expires = chrono::Utc::now().timestamp() + 3600;
    committed.insert("expires_at".into(), AttributeValue::N(expires.to_string()));
    committed.insert("gpk".into(), AttributeValue::S("g2".into()));
    engine
        .put_item(
            &table.key_info,
            pre.clone(),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .unwrap();
    let ops = serde_json::json!([{
        "op": "PUT", "table_id": table.key_info.table_id, "pk": "e",
        "sk_col": null, "sk_val": null,
        "item_data": serde_json::to_string(&committed).unwrap(),
        "pre_commit_item_data": serde_json::to_string(&pre).unwrap(),
    }]);
    let txn_id = Uuid::new_v4();
    engine
        .write_ledger_entry(
            &keyspace,
            txn_id,
            TransactionState::Committing,
            0,
            None,
            None,
            &ops.to_string(),
        )
        .await
        .unwrap();
    plant_marker(&engine, &old_data, "e", txn_id).await;

    // The first read (the live table check) passes; hold at the step's read.
    let first = transact_token::pause_at(TokenPoint::BeforeTableKeyInfo, &account);
    let pass = {
        let engine = Arc::clone(&engine);
        let keyspace = keyspace.clone();
        tokio::spawn(async move { engine.recover_transaction(&keyspace, txn_id).await })
    };
    reached(&first).await;
    let mut held = transact_token::pause_at(TokenPoint::BeforeTableKeyInfo, &account);
    first.release();
    if step == Step::IndexRows {
        reached(&held).await;
        let next = transact_token::pause_at(TokenPoint::BeforeTableKeyInfo, &account);
        held.release();
        held = next;
    }
    reached(&held).await;

    engine
        .delete_table(
            &account,
            DeleteTableInput {
                table_name: name.into(),
            },
        )
        .await
        .expect("delete the table");
    let _ = engine.process_control_plane_transitions().await;
    let (again, _again_table) = if step == Step::TtlReconcile {
        let again = TestTable::with_account(&engine, &account, name, false).await;
        (again.key_info.clone(), Some(again))
    } else {
        (create_with_gsi(&engine, &account, name).await, None)
    };
    activate(&engine).await;
    assert_ne!(again.table_id, table.key_info.table_id);
    if step == Step::TtlReconcile {
        engine
            .update_ttl(&account, name, "expires_at", true)
            .await
            .expect("enable TTL");
        engine
            .create_ttl_index(&account, name, "expires_at")
            .await
            .expect("prepare the TTL queue");
    }
    let index_before = if step == Step::IndexRows {
        Some(index_rows(&engine, &again).await)
    } else {
        None
    };

    held.release();
    let pass = pass.await.expect("join");
    assert!(pass.is_ok(), "recovery of the entry: {pass:?}");
    assert!(
        engine
            .read_ledger_entry(&keyspace, txn_id)
            .await
            .unwrap()
            .is_none(),
        "the entry stayed"
    );
    let queued = ttl_rows(&engine, &keyspace, &again.table_id).await;
    assert!(queued.is_empty(), "the new table's TTL queue: {queued:?}");
    if step == Step::IndexRows {
        assert_eq!(
            Some(index_rows(&engine, &again).await),
            index_before,
            "the new table's index rows and pending queue"
        );
    }
}

#[tokio::test]
async fn a_table_created_again_during_the_ttl_step_gets_no_expiration() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    recreate_at(Step::TtlReconcile, "RecreatedAtTtl").await;
}

#[tokio::test]
async fn a_table_created_again_during_the_index_step_gets_no_index_row() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    recreate_at(Step::IndexRows, "RecreatedAtIndex").await;
}
