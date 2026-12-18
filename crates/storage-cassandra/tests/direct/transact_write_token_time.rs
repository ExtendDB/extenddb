// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The time a replay of a `ClientRequestToken` answers (#1718): the time the
//! first send reserved the token, through the pin, the send's own commit
//! mark, a recovery pass that marks the token of a dropped send or of a
//! failed mark, and the end of the reservation's TTL. The engine leaves out
//! of a replay a table created after that time (a table deleted and created
//! again between the first send and the replay), so a time written later
//! keeps that table.

use std::sync::Arc;
use std::time::Duration;

use extenddb_core::types::DeleteTableInput;
use extenddb_storage::TableEngine as _;
use extenddb_storage::TransactWriteImages;
use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::test_hooks::transact_token;

use crate::helpers::{TestTable, setup_engine};
use crate::transact_token_support::{Send, new_token, reached, recover};

/// Between the steps of a test, so that the times compared differ by more
/// than the millisecond the catalog and the token row store.
const STEP: Duration = Duration::from_millis(50);

/// The time a replay answers, epoch seconds.
fn replay_time(answer: &Result<TransactWriteImages, StorageError>) -> f64 {
    match answer {
        Err(StorageError::IdempotentReplay {
            created_at: Some(at),
        }) => *at,
        other => panic!("expected a replay with the token's time: {other:?}"),
    }
}

/// Create the table `name` in `account` and move it to ACTIVE; its time of
/// creation as the engine reads it for a replay.
async fn create_table_at(engine: &CassandraEngine, account: &str, name: &str) -> (TestTable, f64) {
    tokio::time::sleep(STEP).await;
    let table = TestTable::with_account(engine, account, name, false).await;
    tokio::time::sleep(Duration::from_millis(350)).await;
    engine
        .process_control_plane_transitions()
        .await
        .expect("process table transitions");
    let created = engine
        .table_key_info(account, name)
        .await
        .expect("key info of the new table")
        .creation_date_time;
    tokio::time::sleep(STEP).await;
    (table, created)
}

/// A table created after the reservation and before the pin, and one created
/// after the commit and before the send's own mark, are both newer than the
/// token's time, so a replay leaves both out.
#[tokio::test]
async fn a_send_keeps_the_reservation_time_through_its_pin_and_its_mark() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenTimeOwn", false).await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::puts(&["a"]);

    let reserved = transact_token::pause_after_token_reserved(&account);
    let resolved = transact_token::pause_before_token_resolved(&account);
    let first = request.send(&engine, &table.key_info, &token);
    reached(&reserved).await;
    let (_before_pin, before_pin_at) = create_table_at(&engine, &account, "TokenTimePin").await;
    reserved.release();
    reached(&resolved).await;
    let (_before_mark, before_mark_at) = create_table_at(&engine, &account, "TokenTimeMark").await;
    resolved.release();
    first.await.expect("join").expect("the first send commits");

    let at = replay_time(&request.run(&engine, &table.key_info, &token).await);
    assert!(
        at < before_pin_at,
        "token time {at:.3} is not before the table created before the pin, {before_pin_at:.3}"
    );
    assert!(
        at < before_mark_at,
        "token time {at:.3} is not before the table created before the mark, {before_mark_at:.3}"
    );
}

/// A send dropped after its commit and before its mark leaves the token to
/// the recovery worker. A member table deleted and created again before the
/// recovery pass is newer than the token's time after the pass, so a replay
/// leaves it out.
#[tokio::test]
async fn recovery_of_a_dropped_send_keeps_the_reservation_time() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenTimeDropped", false).await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::puts(&["a"]);

    let held = transact_token::pause_before_token_resolved(&account);
    let first = request.send(&engine, &table.key_info, &token);
    reached(&held).await;
    first.abort();
    assert!(first.await.is_err(), "the first send was not dropped");

    engine
        .delete_table(
            &account,
            DeleteTableInput {
                table_name: "TokenTimeDropped".into(),
            },
        )
        .await
        .expect("delete the member table");
    let _ = engine.process_control_plane_transitions().await;
    let (again, again_at) = create_table_at(&engine, &account, "TokenTimeDropped").await;
    assert_ne!(again.key_info.table_id, table.key_info.table_id);

    assert_eq!(recover(&engine, &table.key_info, &token).await, 1);
    let at = replay_time(&request.run(&engine, &table.key_info, &token).await);
    assert!(
        at < again_at,
        "token time {at:.3} is not before the member table created again, {again_at:.3}"
    );
}

/// A commit whose own mark failed is marked by the recovery worker later. A
/// table created between the two is newer than the token's time.
#[tokio::test]
async fn recovery_after_a_failed_mark_keeps_the_reservation_time() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenTimeMarkFails", false).await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::puts(&["a"]);

    transact_token::fail_token_marks(&account, 1);
    request
        .run(&engine, &table.key_info, &token)
        .await
        .expect("the committed send answers the commit");
    let (_later, later_at) = create_table_at(&engine, &account, "TokenTimeLater").await;

    assert_eq!(recover(&engine, &table.key_info, &token).await, 1);
    let at = replay_time(&request.run(&engine, &table.key_info, &token).await);
    assert!(
        at < later_at,
        "token time {at:.3} is not before the table created before recovery, {later_at:.3}"
    );
}

/// The committed row keeps its time after the reservation's TTL ends: the
/// pin wrote it again without the TTL.
#[tokio::test]
async fn a_committed_token_keeps_its_time_past_the_reservation_ttl() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenTimeTtl", false).await;
    let account = table.key_info.account_id.clone();
    transact_token::set_in_flight_ttl(&account, 2);
    let token = new_token();
    let request = Send::puts(&["a"]);

    request
        .run(&engine, &table.key_info, &token)
        .await
        .expect("commit");
    let first = replay_time(&request.run(&engine, &table.key_info, &token).await);
    tokio::time::sleep(Duration::from_secs(4)).await;
    let later = replay_time(&request.run(&engine, &table.key_info, &token).await);
    assert!(
        (later - first).abs() < 1e-6,
        "the token's time moved past the TTL: {first:.3} then {later:.3}"
    );
}
