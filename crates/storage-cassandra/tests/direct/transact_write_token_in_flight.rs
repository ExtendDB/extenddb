// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A `TransactWriteItems` sent with the `ClientRequestToken` of a send that
//! has not finished (#1718).
//!
//! Measured on DynamoDB (us-east-1, 2026-12-08 and 2026-12-09), with
//! concurrent sends of one token: a committing transaction is applied once,
//! one send reports write capacity and the others answer as replays or, when
//! they find the first send still running, `TransactionInProgressException`
//! ("Transaction from previous request is still in progress"); a cancelling
//! transaction answers `TransactionCanceledException` or
//! `TransactionInProgressException` and writes nothing; a send with other
//! items answers `IdempotentParameterMismatchException`, also while the
//! first send runs; a send after the cancel runs as a new request, and
//! commits once its condition holds.
//!
//! Each test holds the first send at a hook: inside the reservation, right
//! after the token row is written, or after its items are committed or
//! rolled back and before it resolves the token row. A test that drops the
//! held send stands for a client that disconnects or a host that stops
//! there; the recovery pass then resolves the ledger entry the send left.

use std::sync::Arc;

use extenddb_core::expression::ExpressionMaps;
use extenddb_storage::DataEngine as _;
use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::test_hooks::transact_token::{self, TokenPoint};

use crate::helpers::{TestTable, setup_engine};
use crate::transact_token_support::{
    Send, exists, is_canceled, item, ledger_entries, new_token, reached, recover, token_row,
};

/// A second send that arrives while the first is in flight answers
/// TransactionInProgress at once, writes nothing and leaves no ledger entry
/// of its own; a send after the first commits answers as a replay. The
/// first send's ledger entry exists when its token row is written.
#[tokio::test]
async fn a_send_during_a_committing_send_answers_in_progress() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenInFlightCommit", false).await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::puts(&["a", "b"]);

    let held = transact_token::pause_after_token_reserved(&account);
    let first = request.send(&engine, &table.key_info, &token);
    reached(&held).await;
    let entries = ledger_entries(&engine, &table.key_info, &token).await;
    assert_eq!(
        entries.len(),
        1,
        "the send's ledger entry when it holds the token"
    );
    let row = token_row(&engine, &account, &token).await;
    assert_eq!(row, Some(("IN_FLIGHT".to_owned(), entries[0].txn_id)));

    let second = request.run(&engine, &table.key_info, &token).await;
    assert!(
        matches!(second, Err(StorageError::TransactionInProgress)),
        "second send: {second:?}"
    );
    assert_eq!(
        ledger_entries(&engine, &table.key_info, &token).await.len(),
        1,
        "the second send left a ledger entry"
    );
    assert!(!exists(&engine, &table.key_info, "a").await);
    held.release();
    first.await.expect("join").expect("first send commits");
    assert_eq!(
        token_row(&engine, &account, &token).await,
        Some(("COMMITTED".to_owned(), entries[0].txn_id))
    );
    assert!(
        ledger_entries(&engine, &table.key_info, &token)
            .await
            .is_empty()
    );

    let third = request.run(&engine, &table.key_info, &token).await;
    assert!(
        matches!(
            third,
            Err(StorageError::IdempotentReplay {
                created_at: Some(_)
            })
        ),
        "third send: {third:?}"
    );
    assert!(exists(&engine, &table.key_info, "a").await);
    assert!(exists(&engine, &table.key_info, "b").await);
}

/// A send with other items, sent while the first holds the token, answers
/// IdempotentMismatch, as the service does, not TransactionInProgress.
#[tokio::test]
async fn a_send_with_other_items_during_a_send_answers_mismatch() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenInFlightMismatch", false).await;
    let account = table.key_info.account_id.clone();
    let token = new_token();

    let held = transact_token::pause_after_token_reserved(&account);
    let first = Send::puts(&["a"]).send(&engine, &table.key_info, &token);
    reached(&held).await;
    let other = Send::puts(&["a", "b"])
        .with_fingerprint("fedcba9876543210")
        .run(&engine, &table.key_info, &token)
        .await;
    assert!(
        matches!(other, Err(StorageError::IdempotentMismatch)),
        "other items: {other:?}"
    );
    held.release();
    first.await.expect("join").expect("first send commits");
    assert!(!exists(&engine, &table.key_info, "b").await);
}

/// A second send while the first is rolling back answers
/// TransactionInProgress; the first send deletes its token row when it
/// cancels, and a send after it runs as a new request and, with its
/// condition now true, commits.
#[tokio::test]
async fn a_send_after_a_cancelling_send_released_the_token_runs() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenInFlightCancel", false).await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::puts(&["a"]).checked("gate");

    let held = transact_token::pause_before_token_resolved(&account);
    let first = request.send(&engine, &table.key_info, &token);
    reached(&held).await;
    let second = request.run(&engine, &table.key_info, &token).await;
    assert!(
        matches!(second, Err(StorageError::TransactionInProgress)),
        "second send: {second:?}"
    );
    engine
        .put_item(
            &table.key_info,
            item("gate"),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .expect("put gate");
    held.release();
    let first = first.await.expect("join");
    assert!(is_canceled(&first), "first send: {first:?}");
    assert_eq!(
        token_row(&engine, &account, &token).await,
        None,
        "the cancelled send left its token row"
    );

    request
        .run(&engine, &table.key_info, &token)
        .await
        .expect("third send commits");
    assert!(exists(&engine, &table.key_info, "a").await);
}

/// The case #1718 reports: the first send is dropped after its rollback and
/// before it releases the token. A retry answers TransactionInProgress, not
/// a replay; the recovery pass deletes the token row with the ledger entry,
/// and a retry runs as a new request and cancels on its own condition.
#[tokio::test]
async fn a_send_dropped_before_releasing_its_token_is_recovered() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenDroppedCancel", false).await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::puts(&["a"]).checked("gate");

    let held = transact_token::pause_before_token_resolved(&account);
    let first = request.send(&engine, &table.key_info, &token);
    reached(&held).await;
    first.abort();
    assert!(first.await.is_err(), "the first send was not dropped");

    let retry = request.run(&engine, &table.key_info, &token).await;
    assert!(
        matches!(retry, Err(StorageError::TransactionInProgress)),
        "retry before recovery: {retry:?}"
    );
    assert_eq!(recover(&engine, &table.key_info, &token).await, 1);
    assert_eq!(
        token_row(&engine, &account, &token).await,
        None,
        "recovery left the token row"
    );

    let retry = request.run(&engine, &table.key_info, &token).await;
    assert!(is_canceled(&retry), "retry after recovery: {retry:?}");
    assert!(!exists(&engine, &table.key_info, "a").await);
}

/// A token row left in flight with no ledger entry (a send that stopped and
/// whose entry another process deleted without resolving the row) does not
/// hold the token: the next send deletes the row and runs.
#[tokio::test]
async fn a_token_in_flight_without_a_ledger_entry_is_released() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenNoLedger", false).await;
    let token = new_token();
    let request = Send::puts(&["a"]).checked("gate");
    stale_row(&engine, &table, &token, &request).await;

    let retry = request.run(&engine, &table.key_info, &token).await;
    assert!(is_canceled(&retry), "retry: {retry:?}");
}

/// Two sends find the same stale row. The first deletes it and reserves the
/// token; the second, held between its ledger read and its delete, then
/// deletes nothing: its delete is conditioned on the stale row's
/// transaction, so it answers TransactionInProgress and the first send's
/// reservation stands.
#[tokio::test]
async fn a_stale_row_delete_leaves_a_reservation_made_since() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenStaleRace", false).await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::puts(&["a"]);
    stale_row(&engine, &table, &token, &request).await;

    let late = transact_token::pause_at(TokenPoint::BeforeStaleRowDelete, &account);
    let second = request.send(&engine, &table.key_info, &token);
    reached(&late).await;
    let held = transact_token::pause_after_token_reserved(&account);
    let first = request.send(&engine, &table.key_info, &token);
    reached(&held).await;
    late.release();
    let second = second.await.expect("join");
    assert!(
        matches!(second, Err(StorageError::TransactionInProgress)),
        "the late send: {second:?}"
    );
    held.release();
    first.await.expect("join").expect("the first send commits");
    let replay = request.run(&engine, &table.key_info, &token).await;
    assert!(
        matches!(
            replay,
            Err(StorageError::IdempotentReplay {
                created_at: Some(_)
            })
        ),
        "after the commit: {replay:?}"
    );
}

/// Leave a token row in flight with no ledger entry: drop a send of
/// `request` before it resolves its token, then delete its ledger entry.
async fn stale_row(
    engine: &Arc<extenddb_storage_cassandra::CassandraEngine>,
    table: &TestTable,
    token: &str,
    request: &Send,
) {
    let account = &table.key_info.account_id;
    let held = transact_token::pause_before_token_resolved(account);
    let first = request.send(engine, &table.key_info, token);
    reached(&held).await;
    first.abort();
    assert!(first.await.is_err(), "the first send was not dropped");
    let keyspace = engine.account_keyspace(account);
    for entry in ledger_entries(engine, &table.key_info, token).await {
        engine
            .delete_ledger_entry(&keyspace, entry.txn_id)
            .await
            .expect("delete ledger entry");
    }
    assert!(token_row(engine, account, token).await.is_some());
}

/// The TTL a reservation writes the token row with: an hour, longer than
/// any PREPARE and the recovery worker's pass over its entry. The pin then
/// writes the row again without it, so a committed row has none.
#[tokio::test]
async fn a_reservation_writes_its_row_with_a_ttl_of_an_hour() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use cdrs_tokio::types::IntoRustByName as _;
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenInFlightTtl", false).await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let ttl = || {
        let (engine, account, token) = (Arc::clone(&engine), account.clone(), token.clone());
        async move {
            let rows = extenddb_storage_cassandra::cassandra_util::query_rows::<StorageError>(
                &engine.session_arc(),
                &format!(
                    "SELECT TTL(state) AS ttl FROM {}.transaction_tokens \
                     WHERE account_id = ? AND \"token\" = ?",
                    engine.catalog_keyspace()
                ),
                cdrs_tokio::query_values!(account.as_str(), token.as_str()),
                "token row ttl",
            )
            .await
            .expect("read the token row's TTL");
            let row = rows.first().expect("the token row");
            let ttl: Option<i32> = row.get_by_name("ttl").expect("ttl");
            ttl
        }
    };

    let held = transact_token::pause_after_token_reserved(&account);
    let first = Send::puts(&["a"]).send(&engine, &table.key_info, &token);
    reached(&held).await;
    let reserved = ttl().await.expect("the reserved row has a TTL");
    assert!(
        (3500..=3600).contains(&reserved),
        "TTL of the reserved row: {reserved} s"
    );
    held.release();
    first.await.expect("join").expect("commit");
    assert_eq!(ttl().await, None, "TTL of the committed row");
}
