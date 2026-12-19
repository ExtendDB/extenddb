// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct integration tests for transaction ledger operations.

use std::sync::Arc;

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{AttributeValue, Item};
use extenddb_storage::DataEngine as _;
use extenddb_storage::ReadOptions;
use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::data::transaction_ledger::TransactionState;
use uuid::Uuid;

use crate::helpers::{ensure_test_account, setup_engine, unique_dropped_test_account};

#[tokio::test]
async fn test_write_and_read_ledger_entry() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (account_id, _dropped) = unique_dropped_test_account();
    ensure_test_account(&engine, &account_id).await.unwrap();
    let keyspace = engine.account_keyspace(&account_id);

    let txn_id = Uuid::new_v4();
    let started_at = 1000000;
    let items_blob = r#"[{"table":"t1","pk":"a","sk":"b"}]"#;

    // Write ledger entry
    engine
        .write_ledger_entry(
            &keyspace,
            txn_id,
            TransactionState::Preparing,
            started_at,
            Some("client-token-1"),
            Some("fingerprint-1"),
            items_blob,
        )
        .await
        .expect("Write ledger entry failed");

    // Read it back
    let entry = engine
        .read_ledger_entry(&keyspace, txn_id)
        .await
        .expect("Read ledger entry failed")
        .expect("Entry should exist");

    assert_eq!(entry.txn_id, txn_id);
    assert_eq!(entry.state, "PREPARING");
    assert_eq!(entry.started_at, started_at);
    assert_eq!(entry.client_token, Some("client-token-1".to_string()));
    assert_eq!(entry.request_fingerprint, Some("fingerprint-1".to_string()));
    assert_eq!(entry.items_blob, items_blob);
}

#[tokio::test]
async fn test_write_duplicate_txn_id_fails() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (account_id, _dropped) = unique_dropped_test_account();
    ensure_test_account(&engine, &account_id).await.unwrap();
    let keyspace = engine.account_keyspace(&account_id);

    let txn_id = Uuid::new_v4();
    let items_blob = r#"[{"table":"t1"}]"#;

    // First write succeeds
    engine
        .write_ledger_entry(
            &keyspace,
            txn_id,
            TransactionState::Preparing,
            1000000,
            None,
            None,
            items_blob,
        )
        .await
        .expect("First write should succeed");

    // Second write with same txn_id fails
    let result = engine
        .write_ledger_entry(
            &keyspace,
            txn_id,
            TransactionState::Preparing,
            2000000,
            None,
            None,
            items_blob,
        )
        .await;

    assert!(result.is_err(), "Duplicate txn_id should fail");
    match result {
        Err(StorageError::Internal(msg)) => {
            assert!(msg.contains("already exists"), "Error message: {}", msg);
        }
        _ => panic!("Expected Internal error with 'already exists'"),
    }
}

#[tokio::test]
async fn test_update_ledger_state() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (account_id, _dropped) = unique_dropped_test_account();
    ensure_test_account(&engine, &account_id).await.unwrap();
    let keyspace = engine.account_keyspace(&account_id);

    let txn_id = Uuid::new_v4();
    let items_blob = r#"[{"table":"t1"}]"#;

    // Create entry
    engine
        .write_ledger_entry(
            &keyspace,
            txn_id,
            TransactionState::Preparing,
            1000000,
            None,
            None,
            items_blob,
        )
        .await
        .unwrap();

    // A transition from a state the entry is not in does not apply.
    assert!(
        !engine
            .transition_ledger_state(
                &keyspace,
                txn_id,
                TransactionState::Cancelling,
                TransactionState::Committing
            )
            .await
            .unwrap()
    );

    // Update state to committing
    assert!(
        engine
            .transition_ledger_state(
                &keyspace,
                txn_id,
                TransactionState::Preparing,
                TransactionState::Committing
            )
            .await
            .expect("Update state failed")
    );

    // Verify state changed
    let entry = engine
        .read_ledger_entry(&keyspace, txn_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.state, "COMMITTING");

    // Update to cancelling
    assert!(
        engine
            .transition_ledger_state(
                &keyspace,
                txn_id,
                TransactionState::Committing,
                TransactionState::Cancelling
            )
            .await
            .unwrap()
    );

    let entry = engine
        .read_ledger_entry(&keyspace, txn_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.state, "CANCELLING");

    // A transition of a deleted entry does not apply and leaves no entry.
    engine.delete_ledger_entry(&keyspace, txn_id).await.unwrap();
    assert!(
        !engine
            .transition_ledger_state(
                &keyspace,
                txn_id,
                TransactionState::Cancelling,
                TransactionState::Committing
            )
            .await
            .unwrap()
    );
    assert!(
        engine
            .read_ledger_entry(&keyspace, txn_id)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn test_delete_ledger_entry() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (account_id, _dropped) = unique_dropped_test_account();
    ensure_test_account(&engine, &account_id).await.unwrap();
    let keyspace = engine.account_keyspace(&account_id);

    let txn_id = Uuid::new_v4();
    let items_blob = r#"[{"table":"t1"}]"#;

    // Create entry
    engine
        .write_ledger_entry(
            &keyspace,
            txn_id,
            TransactionState::Preparing,
            1000000,
            None,
            None,
            items_blob,
        )
        .await
        .unwrap();

    // Verify it exists
    assert!(
        engine
            .read_ledger_entry(&keyspace, txn_id)
            .await
            .unwrap()
            .is_some()
    );

    // Delete it
    engine
        .delete_ledger_entry(&keyspace, txn_id)
        .await
        .expect("Delete failed");

    // Verify it's gone
    assert!(
        engine
            .read_ledger_entry(&keyspace, txn_id)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn test_scan_old_transactions() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (account_id, _dropped) = unique_dropped_test_account();
    ensure_test_account(&engine, &account_id).await.unwrap();
    let keyspace = engine.account_keyspace(&account_id);

    let items_blob = r#"[{"table":"t1"}]"#;

    // Create transactions with different timestamps
    let old_txn_1 = Uuid::new_v4();
    let old_txn_2 = Uuid::new_v4();
    let recent_txn = Uuid::new_v4();

    engine
        .write_ledger_entry(
            &keyspace,
            old_txn_1,
            TransactionState::Preparing,
            1000,
            None,
            None,
            items_blob,
        )
        .await
        .unwrap();
    engine
        .write_ledger_entry(
            &keyspace,
            old_txn_2,
            TransactionState::Committing,
            2000,
            None,
            None,
            items_blob,
        )
        .await
        .unwrap();
    engine
        .write_ledger_entry(
            &keyspace,
            recent_txn,
            TransactionState::Preparing,
            100000,
            None,
            None,
            items_blob,
        )
        .await
        .unwrap();

    // Scan for transactions older than 50000
    let old_txns = engine
        .scan_old_transactions(&keyspace, 50000)
        .await
        .expect("Scan failed");

    assert_eq!(old_txns.len(), 2, "Should find 2 old transactions");

    let old_ids: Vec<Uuid> = old_txns.iter().map(|e| e.txn_id).collect();
    assert!(old_ids.contains(&old_txn_1));
    assert!(old_ids.contains(&old_txn_2));
    assert!(!old_ids.contains(&recent_txn));
}

#[tokio::test]
async fn test_read_nonexistent_ledger_entry() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (account_id, _dropped) = unique_dropped_test_account();
    ensure_test_account(&engine, &account_id).await.unwrap();
    let keyspace = engine.account_keyspace(&account_id);

    let txn_id = Uuid::new_v4();
    let entry = engine
        .read_ledger_entry(&keyspace, txn_id)
        .await
        .expect("Query should succeed");

    assert!(entry.is_none(), "Should return None for nonexistent entry");
}

/// The first member of a ledger entry in
/// `test_recovery_tries_every_member_after_one_fails`.
#[cfg(feature = "test-hooks")]
#[derive(Clone, Copy, Debug, PartialEq)]
enum FirstMember {
    /// The entry has no first member.
    Absent,
    /// A ConditionCheck of the key "gone" of the table under test, whose
    /// recovery a fault hook fails at every pass.
    Fails,
    /// The same, failed at pass 1 only, so a second pass runs.
    FailsOnce,
    /// A Put of the key "gone" of the table under test. Its commit applies
    /// and its sync fails at every pass, because its pre-commit image does
    /// not parse.
    SyncFails,
}

/// What the table of the member under test in
/// `test_recovery_tries_every_member_after_one_fails` has besides its key.
#[cfg(feature = "test-hooks")]
#[derive(Clone, Copy, Debug, PartialEq)]
enum Extra {
    /// Nothing.
    Plain,
    /// A synchronous GSI on `v`.
    Gsi,
    /// TTL on `expires_at`.
    Ttl,
}

/// The `expires_at` of the committed image in
/// `test_recovery_tries_every_member_after_one_fails`: 2100-01-01.
#[cfg(feature = "test-hooks")]
const EXPIRES_AT: i64 = 4_102_444_800;

/// What the key of the member under test holds before recovery in
/// `test_recovery_tries_every_member_after_one_fails`, and what the key holds
/// before the Puts in `test_one_of_many_conditional_puts_of_a_key_succeeds`.
#[cfg_attr(not(feature = "test-hooks"), allow(dead_code))]
#[derive(Clone, Copy, Debug, PartialEq)]
enum KeyRow {
    /// No row.
    NoRow,
    /// The item `v = "x"`, which holds this transaction's marker.
    Marked,
    /// Only `partition_max_delete_timestamp`, which recovery of a Delete
    /// wrote on a key with no row before #1684 was fixed. On a table with a
    /// sort key the column is static, and the key has no row.
    Stamp,
    /// No item, and the marker of another transaction that is still live.
    Held,
}

/// Recovery tries every member of a transaction, also after one fails. The
/// member under test is a Put of `v = "y"` or a Delete of an item `v = "x"` that
/// holds this transaction's marker, or a Delete of a key with no row, as the
/// live commit leaves it before a crash (#1684). A PREPARING entry leaves the
/// item `v = "x"` and a COMMITTING entry commits it. Recovery returns the
/// error of a member that fails and keeps the ledger entry. The members that
/// commit are synced: a committed Put moves its index row to `v = "y"` and
/// queues its TTL entry, and a Delete on a table with a sort key leaves the
/// partition's delete timestamp. A member whose sync fails does not stop the
/// syncs of the members after it. After the passes, a committed Delete leaves
/// no row and no index row, and a TransactWriteItems Put of the key succeeds. Recovery leaves a row it does
/// not hold: the row that holds only `partition_max_delete_timestamp`, which
/// the Put then takes as a key with no item, and the marker of a live
/// transaction, on which the Put answers TransactionConflict.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn test_recovery_tries_every_member_after_one_fails() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use Extra::{Gsi, Plain, Ttl};
    use FirstMember::{Absent, Fails, FailsOnce, SyncFails};
    use KeyRow::{Held, Marked, NoRow, Stamp};
    use TransactionState::{Committing, Preparing};
    let engine = setup_engine().await;
    let maps = ExpressionMaps::default();
    let mut failures = Vec::new();
    // (state, sort key, table, first member, second member, its key's row, v after recovery)
    for (state, has_sort_key, extra, first, op, row, recovered) in [
        (Preparing, false, Plain, Fails, "PUT", Marked, Some("x")),
        (Preparing, true, Plain, Fails, "PUT", Marked, Some("x")),
        (Committing, false, Plain, Fails, "PUT", Marked, Some("y")),
        (Committing, true, Plain, Fails, "PUT", Marked, Some("y")),
        (Committing, false, Gsi, Fails, "PUT", Marked, Some("y")),
        (Committing, false, Ttl, Fails, "PUT", Marked, Some("y")),
        (Committing, false, Gsi, Fails, "DELETE", Marked, None),
        (Committing, false, Gsi, SyncFails, "DELETE", Marked, None),
        (Committing, false, Plain, FailsOnce, "DELETE", Marked, None),
        (Committing, true, Plain, FailsOnce, "DELETE", Marked, None),
        (Committing, false, Plain, Absent, "DELETE", NoRow, None),
        (Committing, true, Plain, Absent, "DELETE", NoRow, None),
        (Committing, false, Plain, Absent, "DELETE", Stamp, None),
        (Committing, true, Plain, Absent, "DELETE", Stamp, None),
        (Committing, false, Plain, Absent, "DELETE", Held, None),
    ] {
        let case = format!(
            "{state:?} {op} after {first:?}, sort key {has_sort_key}, {extra:?}, row {row:?}"
        );
        let gsi = extra == Gsi;
        let table = if gsi {
            crate::helpers::TestTable::with_gsi(&engine, "RecoveryEveryMember", "GsiIdx", "v").await
        } else {
            crate::helpers::TestTable::new(&engine, "RecoveryEveryMember", has_sort_key).await
        };
        if gsi {
            activate_with_sync_gsi(&engine, &table.key_info.table_id, "GsiIdx").await;
        } else {
            crate::stream_disable::activate(&engine).await;
        }
        if extra == Ttl {
            use extenddb_storage::MetadataEngine as _;
            let (account, name) = (&table.key_info.account_id, &table.key_info.table_name);
            engine
                .update_ttl(account, name, "expires_at", true)
                .await
                .expect("enable TTL");
            engine
                .create_ttl_index(account, name, "expires_at")
                .await
                .expect("create the TTL queue");
        }
        let keyspace = engine.account_keyspace(&table.key_info.account_id);
        let sk_val = has_sort_key.then_some("s");
        let key = crate::helpers::key("kept", sk_val.map(|s| AttributeValue::S(s.to_owned())));
        let txn_id = Uuid::new_v4();
        let sk = sk_val.map(cdrs_tokio::types::value::Value::from);
        match row {
            NoRow => {}
            Marked => {
                crate::helpers::put(&engine, &table, key.clone()).await;
                // On a TTL table the put clears the marker columns in its
                // batch at its own clock reading in microseconds (#1541), and
                // the marker's LWT writes at the Paxos ballot timestamp: the
                // millisecond times 1,000 plus a counter. In the same
                // millisecond the cleared columns hide the marker, so plant
                // it again until the row holds it, up to 10 plants.
                for plants in 1.. {
                    crate::helpers::prepare_row(&engine, &table, "kept", sk.clone(), txn_id).await;
                    let marker = base_row_state(
                        &engine,
                        &keyspace,
                        &table.key_info.table_id,
                        "kept",
                        sk_val,
                    )
                    .await
                    .and_then(|(_, marker)| marker);
                    if marker == Some(txn_id) {
                        break;
                    }
                    assert!(
                        plants < 10,
                        "{case}: no marker on the row after {plants} plants"
                    );
                }
            }
            Stamp => crate::helpers::emptied_partition(&engine, &table, "kept", &[]).await,
            Held => crate::helpers::claim_row(&engine, &table, "kept", sk).await,
        }
        let index_rows = || {
            gsi_rows_for(
                &engine,
                &keyspace,
                &table.key_info.table_id,
                "GsiIdx",
                "kept",
            )
        };
        if gsi {
            assert_eq!(
                index_rows().await,
                ["x"],
                "{case}: the index row before recovery"
            );
        }
        let mut pre = key.clone();
        pre.insert("v".to_owned(), AttributeValue::S("x".to_owned()));
        let mut committed = key.clone();
        committed.insert("v".to_owned(), AttributeValue::S("y".to_owned()));
        committed.insert(
            "expires_at".to_owned(),
            AttributeValue::N(EXPIRES_AT.to_string()),
        );
        let committed = serde_json::to_string(&committed).unwrap();
        let mut ops = vec![serde_json::json!({
            "op": op, "table_id": table.key_info.table_id, "pk": "kept",
            "sk_col": has_sort_key.then_some("sk_s"), "sk_val": sk_val,
            "item_data": (op == "PUT").then_some(&committed),
            "pre_commit_item_data": (row == Marked).then(|| serde_json::to_string(&pre).unwrap()),
        })];
        if first == SyncFails {
            ops.insert(
                0,
                serde_json::json!({"op": "PUT", "table_id": table.key_info.table_id,
                "pk": "gone", "sk_col": has_sort_key.then_some("sk_s"), "sk_val": sk_val,
                "item_data": committed, "pre_commit_item_data": "{1:2}"}),
            );
        } else if first != Absent {
            // The first member is a ConditionCheck of the key `gone` of the
            // same table, whose recovery a fault hook fails: on every pass
            // for Fails, on the first pass only for FailsOnce. On a pass where
            // it is not failed it finds no marker and changes nothing.
            ops.insert(
                0,
                serde_json::json!({"op": "CHECK", "table_id": table.key_info.table_id,
                "pk": "gone", "sk_col": has_sort_key.then_some("sk_s"), "sk_val": sk_val}),
            );
            let count = if first == FailsOnce { 1 } else { usize::MAX };
            extenddb_storage_cassandra::test_hooks::fail_recovery_ops(
                &table.key_info.table_id,
                "gone",
                count,
            );
        }
        let ops = serde_json::Value::from(ops).to_string();
        engine
            .write_ledger_entry(&keyspace, txn_id, state, 0, None, None, &ops)
            .await
            .unwrap();
        let mut passes = vec![engine.recover_transaction(&keyspace, txn_id).await];
        if gsi && index_rows().await != Vec::from_iter(recovered) {
            failures.push(format!(
                "{case}: index rows after pass 1: {:?}",
                index_rows().await
            ));
        }
        if first == FailsOnce {
            passes.push(engine.recover_transaction(&keyspace, txn_id).await);
        }
        let fails = matches!(first, Fails | SyncFails);
        let kept = engine
            .read_ledger_entry(&keyspace, txn_id)
            .await
            .unwrap()
            .is_some();
        let failed_once = matches!(passes[0], Err(StorageError::Internal(_)));
        if matches!(passes.last(), Some(Err(StorageError::Internal(_)))) != fails
            || kept != fails
            || (first == FailsOnce && !failed_once)
        {
            failures.push(format!(
                "{case}: passes {passes:?}, ledger entry kept {kept}"
            ));
        }

        let item = engine
            .get_item(&table.key_info, &key, ReadOptions::default())
            .await
            .unwrap();
        let v = item.as_ref().and_then(|item| item.get("v"));
        if v != recovered.map(|r| AttributeValue::S(r.to_owned())).as_ref() {
            failures.push(format!("{case}: v is {v:?}, not {recovered:?}"));
        }
        let sk_where = sk_val.map_or(String::new(), |sk| format!(" AND sk_s = '{sk}'"));
        let rows = extenddb_storage_cassandra::cassandra_util::query_rows::<StorageError>(
            &engine.session_arc(),
            &format!(
                "SELECT pk FROM {} WHERE pk = 'kept'{sk_where}",
                crate::helpers::data_table(&engine, &table)
            ),
            cdrs_tokio::query_values!(),
            "rows of kept",
        )
        .await
        .unwrap()
        .len();
        // A row recovery does not hold stays: the marker of a live
        // transaction, and the row that holds only the delete timestamp.
        let left = row == Held || (row == Stamp && !has_sort_key);
        if rows != usize::from(recovered.is_some() || left) {
            failures.push(format!("{case}: {rows} rows of the key"));
        }
        use cdrs_tokio::types::IntoRustByName as _;
        if extra == Ttl {
            let queued: Vec<i64> =
                extenddb_storage_cassandra::cassandra_util::query_rows::<StorageError>(
                    &engine.session_arc(),
                    &format!(
                        "SELECT expires_at FROM {keyspace}.ttl_expirations \
                         WHERE table_id = ? ALLOW FILTERING"
                    ),
                    cdrs_tokio::query_values!(table.key_info.table_id.as_str()),
                    "TTL queue",
                )
                .await
                .unwrap()
                .iter()
                .map(|row| row.get_r_by_name("expires_at").unwrap())
                .collect();
            if queued != Vec::from_iter((recovered == Some("y")).then_some(EXPIRES_AT)) {
                failures.push(format!("{case}: TTL queue {queued:?}"));
            }
        }
        if has_sort_key && op == "DELETE" {
            let stamp: Option<i64> =
                extenddb_storage_cassandra::cassandra_util::query_rows::<StorageError>(
                    &engine.session_arc(),
                    &format!(
                        "SELECT partition_max_delete_timestamp FROM {} WHERE pk = 'kept' LIMIT 1",
                        crate::helpers::data_table(&engine, &table)
                    ),
                    cdrs_tokio::query_values!(),
                    "partition delete timestamp",
                )
                .await
                .unwrap()
                .first()
                .and_then(|row| row.get_by_name("partition_max_delete_timestamp").unwrap());
            if stamp.is_none() {
                failures.push(format!("{case}: no partition delete timestamp"));
            }
        }
        let started = std::time::Instant::now();
        let put = vec![extenddb_storage::TransactWriteOp::Put {
            key_info: &table.key_info,
            item: &key,
            condition: None,
            maps: &maps,
            return_values_on_ccf: extenddb_core::types::ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        }];
        let put = engine.transact_write_items(&put, None).await;
        let conflict = matches!(&put, Err(StorageError::TransactionCanceled(reasons))
            if reasons.iter().any(|r| r.code == "TransactionConflict"));
        if put.is_ok() == (row == Held) || (row == Held && !conflict) {
            let ms = started.elapsed().as_millis();
            failures.push(format!(
                "{case}: TransactWriteItems Put in {ms} ms: {put:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

// ---------------------------------------------------------------------------
// COMMITTING recovery and secondary-index rows.
// ---------------------------------------------------------------------------

/// Read the base row's `version` and `prepared_txn_id` for key `pk` and string
/// sort key `sk`, or `None` when the key has no row.
async fn base_row_state(
    engine: &extenddb_storage_cassandra::CassandraEngine,
    keyspace: &str,
    table_id: &str,
    pk: &str,
    sk: Option<&str>,
) -> Option<(Option<i64>, Option<Uuid>)> {
    use cdrs_tokio::types::IntoRustByName as _;
    let table = format!("items_{}", table_id.replace('-', "_"));
    let sk = sk.map_or(String::new(), |sk| format!(" AND sk_s = '{sk}'"));
    let cql = format!("SELECT version, prepared_txn_id FROM {keyspace}.{table} WHERE pk = ?{sk}");
    let rows = extenddb_storage_cassandra::cassandra_util::query_rows::<StorageError>(
        &engine.session_arc(),
        &cql,
        cdrs_tokio::query_values!(pk),
        "base_row_state",
    )
    .await
    .unwrap();
    let row = rows.into_iter().next()?;
    Some((
        row.get_by_name("version").ok().flatten(),
        row.get_by_name("prepared_txn_id").ok().flatten(),
    ))
}

/// GSI keys of every index row for item `id`, read straight from the index table.
async fn gsi_rows_for(
    engine: &extenddb_storage_cassandra::CassandraEngine,
    keyspace: &str,
    table_id: &str,
    gsi_name: &str,
    id: &str,
) -> Vec<String> {
    use cdrs_tokio::types::IntoRustByName as _;
    let catalog = engine.catalog_keyspace();
    let cql =
        format!("SELECT index_id FROM {catalog}.indexes WHERE table_id = ? AND index_name = ?");
    let rows = extenddb_storage_cassandra::cassandra_util::query_rows::<StorageError>(
        &engine.session_arc(),
        &cql,
        cdrs_tokio::query_values!(table_id, gsi_name),
        "gsi_rows_for",
    )
    .await
    .unwrap();
    let index_id: String = rows[0].get_r_by_name("index_id").unwrap();
    let idx_table = extenddb_storage_cassandra::data::ddl::index_table_name(&index_id);
    let cql = format!("SELECT pk, base_pk FROM {keyspace}.{idx_table}");
    let rows = extenddb_storage_cassandra::cassandra_util::query_rows::<StorageError>(
        &engine.session_arc(),
        &cql,
        cdrs_tokio::query_values!(),
        "gsi_rows_for",
    )
    .await
    .unwrap();
    let mut keys: Vec<String> = rows
        .iter()
        .filter(|row| {
            let base_pk: String = row.get_r_by_name("base_pk").unwrap();
            base_pk == id
        })
        .map(|row| {
            let pk: String = row.get_r_by_name("pk").unwrap();
            pk
        })
        .collect();
    keys.sort();
    keys
}

fn ledger_put_op(table_id: &str, pk: &str, pre: &Item, committed: &Item) -> String {
    serde_json::json!([{
        "op": "PUT",
        "table_id": table_id,
        "pk": pk,
        "sk_col": null,
        "sk_val": null,
        "item_data": serde_json::to_string(committed).unwrap(),
        "pre_commit_item_data": serde_json::to_string(pre).unwrap(),
    }])
    .to_string()
}

/// Move the just-created table to ACTIVE (there is no control-plane worker in
/// the direct tests) and make its GSI synchronous so index rows are readable
/// right after each write.
async fn activate_with_sync_gsi(
    engine: &extenddb_storage_cassandra::CassandraEngine,
    table_id: &str,
    gsi_name: &str,
) {
    tokio::time::sleep(std::time::Duration::from_millis(350)).await;
    engine
        .process_control_plane_transitions()
        .await
        .expect("process table transitions");
    let catalog = engine.catalog_keyspace();
    let cql = format!(
        "UPDATE {catalog}.indexes SET propagation_delay_ms = ? WHERE table_id = ? AND index_name = ?"
    );
    extenddb_storage_cassandra::cassandra_util::execute::<StorageError>(
        &engine.session_arc(),
        &cql,
        cdrs_tokio::query_values!(0_i32, table_id, gsi_name),
        "set_gsi_delay",
    )
    .await
    .unwrap();
}

fn gsi_item(id: &str, gpk: &str, val: &str) -> Item {
    let mut item = Item::new();
    item.insert("id".to_string(), AttributeValue::S(id.to_string()));
    item.insert("gpk".to_string(), AttributeValue::S(gpk.to_string()));
    item.insert("val".to_string(), AttributeValue::S(val.to_string()));
    item
}

#[tokio::test]
async fn test_committing_recovery_leaves_a_row_a_later_writer_owns_alone() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    // A transaction committed K2 over K1 and crashed before deleting its
    // ledger entry; a later ordinary write then moved the item to K3. Recovery
    // finds a COMMITTING entry whose commit fence no longer applies. It must
    // not write K2's index row: the later writer owns the row and its index
    // batch, and a K2 row stamped above K3's would be a permanent phantom.
    let engine = Arc::new(setup_engine().await);
    let table =
        crate::helpers::TestTable::with_gsi(&engine, "RecoveryStaleTable", "GsiIdx", "gpk").await;
    let keyspace = engine.account_keyspace(&table.key_info.account_id);
    let table_id = table.key_info.table_id.clone();
    activate_with_sync_gsi(&engine, &table_id, "GsiIdx").await;
    let maps = ExpressionMaps::default();

    let k1 = gsi_item("rec", "K1", "1");
    let k2 = gsi_item("rec", "K2", "2");
    let k3 = gsi_item("rec", "K3", "3");
    engine
        .put_item(&table.key_info, k1.clone(), false, None, &maps, None)
        .await
        .unwrap();
    engine
        .put_item(&table.key_info, k3.clone(), false, None, &maps, None)
        .await
        .unwrap();
    let (version_before, prepared) = base_row_state(&engine, &keyspace, &table_id, "rec", None)
        .await
        .expect("the row of rec");
    assert!(prepared.is_none());
    assert_eq!(
        gsi_rows_for(&engine, &keyspace, &table_id, "GsiIdx", "rec").await,
        vec!["K3"]
    );

    let txn_id = Uuid::new_v4();
    engine
        .write_ledger_entry(
            &keyspace,
            txn_id,
            TransactionState::Committing,
            0,
            None,
            None,
            &ledger_put_op(&table_id, "rec", &k1, &k2),
        )
        .await
        .unwrap();
    engine.recover_transaction(&keyspace, txn_id).await.unwrap();

    let (version_after, _) = base_row_state(&engine, &keyspace, &table_id, "rec", None)
        .await
        .expect("the row of rec");
    assert_eq!(
        version_after, version_before,
        "recovery rewrote a row it does not own"
    );
    assert_eq!(
        gsi_rows_for(&engine, &keyspace, &table_id, "GsiIdx", "rec").await,
        vec!["K3"],
        "recovery resurrected the stale committed image's index row"
    );
    assert!(
        engine
            .read_ledger_entry(&keyspace, txn_id)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn test_committing_recovery_repairs_the_index_rows_of_a_row_it_commits() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    // The row is still fenced by the crashed transaction: PREPARE marked it
    // and the commit never landed. Recovery commits K2 with a concrete version
    // and replaces K1's index row with K2's.
    let engine = Arc::new(setup_engine().await);
    let table =
        crate::helpers::TestTable::with_gsi(&engine, "RecoveryOwnedTable", "GsiIdx", "gpk").await;
    let keyspace = engine.account_keyspace(&table.key_info.account_id);
    let table_id = table.key_info.table_id.clone();
    activate_with_sync_gsi(&engine, &table_id, "GsiIdx").await;
    let maps = ExpressionMaps::default();

    let k1 = gsi_item("own", "K1", "1");
    let k2 = gsi_item("own", "K2", "2");
    engine
        .put_item(&table.key_info, k1.clone(), false, None, &maps, None)
        .await
        .unwrap();
    let (version_before, _) = base_row_state(&engine, &keyspace, &table_id, "own", None)
        .await
        .expect("the row of own");

    let txn_id = Uuid::new_v4();
    crate::helpers::prepare_row(&engine, &table, "own", None, txn_id).await;
    engine
        .write_ledger_entry(
            &keyspace,
            txn_id,
            TransactionState::Committing,
            0,
            None,
            None,
            &ledger_put_op(&table_id, "own", &k1, &k2),
        )
        .await
        .unwrap();
    engine.recover_transaction(&keyspace, txn_id).await.unwrap();

    let (version_after, prepared) = base_row_state(&engine, &keyspace, &table_id, "own", None)
        .await
        .expect("the row of own");
    assert!(prepared.is_none(), "recovery left the fence in place");
    assert!(
        version_after.is_some() && version_after > version_before,
        "{version_after:?} vs {version_before:?}"
    );
    assert_eq!(
        gsi_rows_for(&engine, &keyspace, &table_id, "GsiIdx", "own").await,
        vec!["K2"]
    );
    let mut key = Item::new();
    key.insert("id".to_string(), AttributeValue::S("own".to_string()));
    let got = engine
        .get_item(&table.key_info, &key, ReadOptions::default())
        .await
        .unwrap();
    assert_eq!(
        got.and_then(|i| i.get("gpk").cloned()),
        Some(AttributeValue::S("K2".to_string()))
    );
}

#[tokio::test]
async fn test_committing_recovery_repairs_the_index_rows_of_a_commit_that_landed_before_the_crash()
{
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    // The live commit's LWT landed: the row holds K2, unfenced, with this
    // transaction's commit timestamp. The crash came before its index batch,
    // so the GSI still holds K1's row. Recovery's commit fence does not apply;
    // it re-syncs the row from the ledger's two images at the row's version.
    let engine = Arc::new(setup_engine().await);
    let table =
        crate::helpers::TestTable::with_gsi(&engine, "RecoveryLandedTable", "GsiIdx", "gpk").await;
    let keyspace = engine.account_keyspace(&table.key_info.account_id);
    let table_id = table.key_info.table_id.clone();
    activate_with_sync_gsi(&engine, &table_id, "GsiIdx").await;
    let maps = ExpressionMaps::default();

    let k1 = gsi_item("landed", "K1", "1");
    let k2 = gsi_item("landed", "K2", "2");
    engine
        .put_item(&table.key_info, k1.clone(), false, None, &maps, None)
        .await
        .unwrap();
    let (version_before, _) = base_row_state(&engine, &keyspace, &table_id, "landed", None)
        .await
        .expect("the row of landed");
    let committed_version = version_before.unwrap() + 10;
    let txn_timestamp = 1_700_000_000_000_i64;
    let data_table = format!("items_{}", table_id.replace('-', "_"));
    extenddb_storage_cassandra::cassandra_util::execute::<StorageError>(
        &engine.session_arc(),
        &format!(
            "UPDATE {keyspace}.{data_table} SET item_data = ?, version = ?, \
             last_committed_txn_timestamp = ? WHERE pk = ?"
        ),
        cdrs_tokio::query_values!(
            serde_json::to_string(&k2).unwrap(),
            committed_version,
            txn_timestamp,
            "landed"
        ),
        "the live commit's base write",
    )
    .await
    .unwrap();
    assert_eq!(
        gsi_rows_for(&engine, &keyspace, &table_id, "GsiIdx", "landed").await,
        vec!["K1"]
    );

    let txn_id = Uuid::new_v4();
    engine
        .write_ledger_entry(
            &keyspace,
            txn_id,
            TransactionState::Committing,
            txn_timestamp,
            None,
            None,
            &ledger_put_op(&table_id, "landed", &k1, &k2),
        )
        .await
        .unwrap();
    engine.recover_transaction(&keyspace, txn_id).await.unwrap();

    assert_eq!(
        gsi_rows_for(&engine, &keyspace, &table_id, "GsiIdx", "landed").await,
        vec!["K2"],
        "recovery left the index rows of the landed commit unrepaired"
    );
    let (version_after, _) = base_row_state(&engine, &keyspace, &table_id, "landed", None)
        .await
        .expect("the row of landed");
    assert_eq!(
        version_after,
        Some(committed_version),
        "recovery rewrote the row"
    );
}

// ---------------------------------------------------------------------------
// PREPARING recovery: the rollback of a Delete.
// ---------------------------------------------------------------------------

/// What the key of the Delete in
/// `test_preparing_recovery_leaves_the_key_of_a_delete_as_it_was` holds when
/// recovery rolls the transaction back.
#[derive(Debug, Clone, Copy, PartialEq)]
enum DeletedKey {
    /// No item, and the Delete's marker.
    NoItem,
    /// An item, and the Delete's marker.
    Item,
    /// No item, and the marker of another transaction.
    OtherMarker,
}

/// A transaction with one unconditional Delete stopped in PREPARE, and
/// recovery rolls it back. The key must be left as it was, on a table
/// without a sort key and on a table with one. GetItem answers as before.
/// The marker of another transaction stays. Otherwise a transactional Put of
/// the key succeeds; on a key with no item, its PREPARE marker is an
/// `INSERT ... IF NOT EXISTS`.
#[tokio::test]
async fn test_preparing_recovery_leaves_the_key_of_a_delete_as_it_was() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use extenddb_core::types::ReturnValuesOnConditionCheckFailure;
    use extenddb_storage::TransactWriteOp;

    let engine = setup_engine().await;
    let maps = ExpressionMaps::default();
    let mut failed_puts = Vec::new();
    for has_sort_key in [false, true] {
        let table =
            crate::helpers::TestTable::new(&engine, "RecoveryRollbackDelete", has_sort_key).await;
        let keyspace = engine.account_keyspace(&table.key_info.account_id);
        let sk_val = has_sort_key.then_some("s");
        for held in [
            DeletedKey::NoItem,
            DeletedKey::Item,
            DeletedKey::OtherMarker,
        ] {
            let case = format!("sort key {has_sort_key}, {held:?}");
            let pk = format!("{held:?}");
            let key = crate::helpers::key(&pk, sk_val.map(|s| AttributeValue::S(s.to_owned())));
            if held == DeletedKey::Item {
                crate::helpers::put(&engine, &table, key.clone()).await;
            }
            let before = engine
                .get_item(&table.key_info, &key, ReadOptions::default())
                .await
                .unwrap();

            // The marker PREPARE of a Delete writes. On a key with no item,
            // it is a row with the two marker columns and no item_data.
            let txn_id = Uuid::new_v4();
            let marker = match held {
                DeletedKey::OtherMarker => Uuid::new_v4(),
                DeletedKey::NoItem | DeletedKey::Item => txn_id,
            };
            let sk = sk_val.map(cdrs_tokio::types::value::Value::from);
            crate::helpers::prepare_row(&engine, &table, &pk, sk, marker).await;
            let ops = serde_json::json!([{
                "op": "DELETE",
                "table_id": table.key_info.table_id,
                "pk": pk,
                "sk_col": has_sort_key.then_some("sk_s"),
                "sk_val": sk_val,
                "item_data": null,
            }])
            .to_string();
            engine
                .write_ledger_entry(
                    &keyspace,
                    txn_id,
                    TransactionState::Preparing,
                    0,
                    None,
                    None,
                    &ops,
                )
                .await
                .unwrap();
            engine.recover_transaction(&keyspace, txn_id).await.unwrap();

            let after = engine
                .get_item(&table.key_info, &key, ReadOptions::default())
                .await
                .unwrap();
            assert_eq!(after, before, "{case}");
            if held == DeletedKey::OtherMarker {
                let left =
                    base_row_state(&engine, &keyspace, &table.key_info.table_id, &pk, sk_val)
                        .await
                        .map(|(_, left)| left);
                assert_eq!(left, Some(Some(marker)), "{case}: the other marker");
                continue;
            }
            let put = [TransactWriteOp::Put {
                key_info: &table.key_info,
                item: &key,
                condition: None,
                maps: &maps,
                return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                stream: None,
            }];
            if let Err(error) = engine.transact_write_items(&put, None).await {
                failed_puts.push(format!("{case}: {error:?}"));
            }
        }
    }
    assert!(failed_puts.is_empty(), "{failed_puts:#?}");
}

// ---------------------------------------------------------------------------
// PREPARE of a new item that many transactions write at once.
// ---------------------------------------------------------------------------

/// 50 TransactWriteItems, each with one Put of the key `contended` and the
/// condition `attribute_not_exists(id)`, run at once on a key with no row and
/// on the row that holds only `partition_max_delete_timestamp`. One Put
/// succeeds and its item is stored. Each other one is cancelled with
/// ConditionalCheckFailed or TransactionConflict. When the
/// `INSERT ... IF NOT EXISTS` of a Put's PREPARE does not apply, PREPARE runs
/// `UPDATE ... IF item_data = null AND prepared_txn_id = null`, which must not
/// apply to the row of an item another Put committed.
#[tokio::test]
async fn test_one_of_many_conditional_puts_of_a_key_succeeds() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use crate::transact_write_stream_records::{attribute_not_exists_id, item_with, key_for};
    use extenddb_core::types::ReturnValuesOnConditionCheckFailure;
    use extenddb_storage::TransactWriteOp;

    const PUTS: usize = 50;
    let engine = setup_engine().await;
    let maps = ExpressionMaps::default();
    let condition = attribute_not_exists_id();
    let items: Vec<Item> = (0..PUTS)
        .map(|i| item_with("contended", &format!("put {i}")))
        .collect();
    let mut failures = Vec::new();
    for row in [KeyRow::NoRow, KeyRow::Stamp] {
        let table = crate::helpers::TestTable::new(&engine, "ConditionalPuts", false).await;
        if row == KeyRow::Stamp {
            crate::helpers::emptied_partition(&engine, &table, "contended", &[]).await;
        }
        let puts: Vec<_> = items
            .iter()
            .map(|item| {
                [TransactWriteOp::Put {
                    key_info: &table.key_info,
                    item,
                    condition: Some(&condition),
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: None,
                }]
            })
            .collect();
        let answers = futures::future::join_all(
            puts.iter()
                .map(|put| engine.transact_write_items(put, None)),
        )
        .await;
        let mut winners = Vec::new();
        let mut counts = std::collections::BTreeMap::<String, usize>::new();
        for (answer, item) in answers.into_iter().zip(&items) {
            let answer = match answer {
                Ok(_) => {
                    winners.push(item);
                    "Ok".to_owned()
                }
                Err(StorageError::TransactionCanceled(reasons)) => reasons[0].code.clone(),
                Err(error) => format!("{error:?}"),
            };
            *counts.entry(answer).or_default() += 1;
        }
        eprintln!("row {row:?}: {counts:?}");
        let stored = engine
            .get_item(
                &table.key_info,
                &key_for("contended"),
                ReadOptions::default(),
            )
            .await
            .unwrap();
        let unexpected = counts.keys().any(|answer| {
            !["Ok", "ConditionalCheckFailed", "TransactionConflict"].contains(&answer.as_str())
        });
        if winners.len() != 1 || unexpected || stored.as_ref() != winners.first().copied() {
            failures.push(format!(
                "row {row:?}: answers {counts:?}, stored {stored:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
