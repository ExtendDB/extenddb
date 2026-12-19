// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Recovery of a ledger entry against the table its operations name (#1718):
//! a rollback clears its marker while the table's catalog row is DELETING
//! or the table is reported UPDATING, a commit registers the expiration of
//! the item it writes, and a commit on a table deleted and created again
//! under the same name leaves the new table alone.

use cdrs_tokio::types::IntoRustByName as _;
use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{AttributeValue, Item};
use extenddb_storage::DataEngine as _;
use extenddb_storage::MetadataEngine as _;
use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::cassandra_util::{apply_lwt, execute, query_rows};
use extenddb_storage_cassandra::data::transaction_ledger::TransactionState;
use uuid::Uuid;

use crate::helpers::{TestTable, setup_engine};

/// Move the tables of the test to ACTIVE once their CREATING window ends
/// (there is no control plane worker in the direct tests).
pub async fn activate(engine: &CassandraEngine) {
    tokio::time::sleep(std::time::Duration::from_millis(350)).await;
    engine
        .process_control_plane_transitions()
        .await
        .expect("process table transitions");
}

/// A table made through CreateTable and moved to ACTIVE.
async fn live_table(engine: &CassandraEngine, name: &str) -> TestTable {
    let table = TestTable::new(engine, name, false).await;
    activate(engine).await;
    assert_eq!(
        status(engine, &table).await,
        extenddb_core::types::TableStatus::Active
    );
    table
}

/// The status DescribeTable reports for `table`.
async fn status(engine: &CassandraEngine, table: &TestTable) -> extenddb_core::types::TableStatus {
    use extenddb_storage::TableEngine as _;
    engine
        .describe_table(
            &table.key_info.account_id,
            extenddb_core::types::DescribeTableInput {
                table_name: table.key_info.table_name.clone(),
            },
        )
        .await
        .expect("describe")
        .table_status
}

/// Plant the marker of `txn_id` on key `pk` of `data_table`, as PREPARE does.
pub async fn plant_marker(engine: &CassandraEngine, data_table: &str, pk: &str, txn_id: Uuid) {
    assert!(
        apply_lwt::<StorageError>(
            &engine.session_arc(),
            &format!(
                "UPDATE {data_table} SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
                 WHERE pk = ? IF prepared_txn_id = null"
            ),
            cdrs_tokio::query_values!(txn_id, 1_i64, pk),
            "prepare by hand",
        )
        .await
        .unwrap(),
        "the marker applied"
    );
}

/// The marker on key `pk` of `data_table`.
async fn marker(engine: &CassandraEngine, data_table: &str, pk: &str) -> Option<Uuid> {
    let rows = query_rows::<StorageError>(
        &engine.session_arc(),
        &format!("SELECT prepared_txn_id FROM {data_table} WHERE pk = ?"),
        cdrs_tokio::query_values!(pk),
        "marker",
    )
    .await
    .unwrap();
    rows.first()
        .and_then(|row| row.get_by_name("prepared_txn_id").ok().flatten())
}

fn delete_op(table_id: &str, pk: &str) -> serde_json::Value {
    serde_json::json!({
        "op": "DELETE", "table_id": table_id, "pk": pk,
        "sk_col": null, "sk_val": null, "item_data": null,
    })
}

/// Write a ledger entry in `state` with `ops`.
pub async fn write_entry(
    engine: &CassandraEngine,
    keyspace: &str,
    state: TransactionState,
    ops: &serde_json::Value,
) -> Uuid {
    let txn_id = Uuid::new_v4();
    engine
        .write_ledger_entry(keyspace, txn_id, state, 0, None, None, &ops.to_string())
        .await
        .unwrap();
    txn_id
}

/// Recover `txn_id` and check the entry is gone and the marker on `pk` of
/// `data_table` is cleared.
async fn recover_and_check(
    engine: &CassandraEngine,
    keyspace: &str,
    txn_id: Uuid,
    data_table: &str,
    pk: &str,
) {
    engine
        .recover_transaction(keyspace, txn_id)
        .await
        .expect("recover_transaction");
    assert!(
        engine
            .read_ledger_entry(keyspace, txn_id)
            .await
            .unwrap()
            .is_none(),
        "the entry stayed"
    );
    assert_eq!(
        marker(engine, data_table, pk).await,
        None,
        "the marker stayed"
    );
}

/// A PREPARING entry on a table whose catalog row is DELETING while its data
/// table is still there (a failed restore leaves its table so, and DeleteTable
/// writes the status before it drops the data table): the rollback clears
/// the marker and deletes the entry.
#[tokio::test]
async fn a_rollback_on_a_deleting_table_clears_its_marker() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let table = live_table(&engine, "RollbackDeleting").await;
    let keyspace = engine.account_keyspace(&table.key_info.account_id);
    let data_table = crate::helpers::data_table(&engine, &table);
    execute::<StorageError>(
        &engine.session_arc(),
        &format!(
            "UPDATE {}.tables SET table_status = 'DELETING' WHERE account_id = ? AND table_name = ?",
            engine.catalog_keyspace()
        ),
        cdrs_tokio::query_values!(
            table.key_info.account_id.as_str(),
            table.key_info.table_name.as_str()
        ),
        "set DELETING",
    )
    .await
    .unwrap();

    let ops = serde_json::json!([delete_op(&table.key_info.table_id, "k")]);
    let txn_id = write_entry(&engine, &keyspace, TransactionState::Preparing, &ops).await;
    plant_marker(&engine, &data_table, "k", txn_id).await;
    recover_and_check(&engine, &keyspace, txn_id, &data_table, "k").await;
}

/// A PREPARING entry on a table that UpdateTable reports as UPDATING (its
/// row ACTIVE with `status_transition_at` ahead of now, as UpdateTable writes
/// it): the rollback clears the marker and deletes the entry.
#[tokio::test]
async fn a_rollback_on_an_updating_table_clears_its_marker() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use extenddb_core::types::TableStatus;

    let engine = setup_engine().await;
    let table = live_table(&engine, "RollbackUpdating").await;
    let keyspace = engine.account_keyspace(&table.key_info.account_id);
    let data_table = crate::helpers::data_table(&engine, &table);
    let until = chrono::Utc::now().timestamp_millis() + 600_000;
    execute::<StorageError>(
        &engine.session_arc(),
        &format!(
            "UPDATE {}.tables SET status_transition_at = ? WHERE account_id = ? AND table_name = ?",
            engine.catalog_keyspace()
        ),
        cdrs_tokio::query_values!(
            until,
            table.key_info.account_id.as_str(),
            table.key_info.table_name.as_str()
        ),
        "open the UPDATING window",
    )
    .await
    .unwrap();
    assert_eq!(status(&engine, &table).await, TableStatus::Updating);

    let ops = serde_json::json!([delete_op(&table.key_info.table_id, "k")]);
    let txn_id = write_entry(&engine, &keyspace, TransactionState::Preparing, &ops).await;
    plant_marker(&engine, &data_table, "k", txn_id).await;
    recover_and_check(&engine, &keyspace, txn_id, &data_table, "k").await;
}

/// A COMMITTING entry whose Put writes an item with an expiration on a table
/// with TTL enabled: recovery commits the item and registers its expiration
/// in the TTL queue.
#[tokio::test]
async fn a_recovered_commit_registers_the_expiration_of_its_item() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let table = live_table(&engine, "RecoveryTtl").await;
    let account = table.key_info.account_id.clone();
    let name = table.key_info.table_name.clone();
    let keyspace = engine.account_keyspace(&account);
    let data_table = crate::helpers::data_table(&engine, &table);
    engine
        .update_ttl(&account, &name, "expires_at", true)
        .await
        .expect("enable TTL");
    engine
        .create_ttl_index(&account, &name, "expires_at")
        .await
        .expect("prepare the TTL queue");

    let pre = Item::from([("id".to_owned(), AttributeValue::S("e".to_owned()))]);
    let mut committed = pre.clone();
    let expires = chrono::Utc::now().timestamp() + 3600;
    committed.insert(
        "expires_at".to_owned(),
        AttributeValue::N(expires.to_string()),
    );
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
    let txn_id = write_entry(&engine, &keyspace, TransactionState::Committing, &ops).await;
    plant_marker(&engine, &data_table, "e", txn_id).await;
    recover_and_check(&engine, &keyspace, txn_id, &data_table, "e").await;

    assert_eq!(
        ttl_rows(&engine, &keyspace, &table.key_info.table_id).await,
        [expires],
        "the expiration of the recovered item"
    );
}

/// The expirations queued under `table_id` in `keyspace`.
pub async fn ttl_rows(engine: &CassandraEngine, keyspace: &str, table_id: &str) -> Vec<i64> {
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

/// A COMMITTING entry on a table that is deleted and created again under the
/// same name while recovery holds between its read of the table's name by
/// id and its read of the key info by that name. The key info read back
/// belongs to the new table, so recovery treats the entry's table as gone:
/// it resolves the entry and leaves the new table's row and its marker
/// alone.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn a_commit_on_a_table_created_again_under_its_name_leaves_the_new_table_alone() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use extenddb_core::types::DeleteTableInput;
    use extenddb_storage::TableEngine as _;
    use extenddb_storage_cassandra::test_hooks::transact_token::{self, TokenPoint};
    use std::sync::Arc;

    let engine = Arc::new(setup_engine().await);
    let table = live_table(&engine, "RecoveryRecreated").await;
    let account = table.key_info.account_id.clone();
    let keyspace = engine.account_keyspace(&account);
    let old_data = crate::helpers::data_table(&engine, &table);
    let ops = serde_json::json!([delete_op(&table.key_info.table_id, "k")]);
    let txn_id = write_entry(&engine, &keyspace, TransactionState::Committing, &ops).await;
    plant_marker(&engine, &old_data, "k", txn_id).await;

    let between = transact_token::pause_at(TokenPoint::BeforeTableKeyInfo, &account);
    let pass = {
        let engine = Arc::clone(&engine);
        let keyspace = keyspace.clone();
        tokio::spawn(async move { engine.recover_transaction(&keyspace, txn_id).await })
    };
    crate::transact_token_support::reached(&between).await;
    engine
        .delete_table(
            &account,
            DeleteTableInput {
                table_name: table.key_info.table_name.clone(),
            },
        )
        .await
        .expect("delete the table");
    let _ = engine.process_control_plane_transitions().await;
    let again = TestTable::with_account(&engine, &account, &table.key_info.table_name, false).await;
    activate(&engine).await;
    assert_ne!(again.key_info.table_id, table.key_info.table_id);
    let new_data = crate::helpers::data_table(&engine, &again);
    let other = Uuid::new_v4();
    plant_marker(&engine, &new_data, "k", other).await;

    between.release();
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
    assert_eq!(
        marker(&engine, &new_data, "k").await,
        Some(other),
        "the new table's marker"
    );
}
