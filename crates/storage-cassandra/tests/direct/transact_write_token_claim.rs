// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The recovery worker's claim of a ledger entry (#1718) when the send moves
//! the entry on between the worker's first read and its claim: the claim
//! does not apply, and the worker resolves the entry as its second read
//! finds it.
//!
//! Each test sends `ADD c :one` on one key, so a transaction that is
//! applied twice leaves `c` at 2.

use std::sync::Arc;

use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::test_hooks::pause_before_prepare_marker;
use extenddb_storage_cassandra::test_hooks::transact_token::{self, TokenPoint};

use crate::helpers::{TestTable, setup_engine};
use crate::transact_token_support::{
    Send, counter, ledger_entries, new_token, reached, recover, token_row,
};

/// A table made through CreateTable, whose catalog row recovery reads.
async fn live_table(engine: &CassandraEngine, name: &str) -> TestTable {
    let table = TestTable::with_gsi(engine, name, "GsiIdx", "gpk").await;
    engine
        .process_control_plane_transitions()
        .await
        .expect("process table transitions");
    table
}

/// The worker reads the entry as PREPARING and holds before its claim. The
/// send then moves the entry to COMMITTING, commits, and holds before it
/// marks its token. The worker's claim does not apply; its second read
/// finds the entry COMMITTING, so the worker marks the token committed and
/// deletes the entry. A send with the same token then replays, and the
/// transaction is applied once.
#[tokio::test]
async fn a_claim_after_the_send_moved_to_committing_resolves_the_commit() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = live_table(&engine, "ClaimAfterCommitting").await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::add("ctr");

    let held = transact_token::pause_after_token_reserved(&account);
    let first = request.send(&engine, &table.key_info, &token);
    reached(&held).await;
    let claim = transact_token::pause_at(TokenPoint::BeforeLedgerClaim, &account);
    let pass = {
        let engine = Arc::clone(&engine);
        let key_info = table.key_info.clone();
        let token = token.clone();
        tokio::spawn(async move { recover(&engine, &key_info, &token).await })
    };
    reached(&claim).await;
    let resolved = transact_token::pause_before_token_resolved(&account);
    held.release();
    reached(&resolved).await;
    let states: Vec<String> = ledger_entries(&engine, &table.key_info, &token)
        .await
        .into_iter()
        .map(|entry| entry.state)
        .collect();
    assert_eq!(states, ["COMMITTING"], "the send's entry before the claim");

    claim.release();
    assert_eq!(pass.await.expect("join"), 1);
    let row = token_row(&engine, &account, &token).await;
    assert_eq!(
        row.as_ref().map(|(state, _)| state.as_str()),
        Some("COMMITTED"),
        "the worker marked the token: {row:?}"
    );
    assert!(
        ledger_entries(&engine, &table.key_info, &token)
            .await
            .is_empty(),
        "the worker deleted the entry"
    );

    resolved.release();
    let first = first.await.expect("join");
    assert!(first.is_ok(), "the send answers its commit: {first:?}");
    let replay = request.run(&engine, &table.key_info, &token).await;
    assert!(
        matches!(replay, Err(StorageError::IdempotentReplay)),
        "the same send replays: {replay:?}"
    );
    assert_eq!(
        counter(&engine, &table.key_info, "ctr").await.as_deref(),
        Some("1")
    );
}

/// The worker reads the entry as PREPARING and holds before its claim. The
/// send then commits, marks its token and deletes the entry. The claim does
/// not apply, the second read finds no entry, and the pass ends without an
/// error and without touching the token.
#[tokio::test]
async fn a_claim_after_the_send_deleted_its_entry_ends_the_pass() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = live_table(&engine, "ClaimAfterDelete").await;
    let account = table.key_info.account_id.clone();
    let keyspace = engine.account_keyspace(&account);
    let token = new_token();
    let request = Send::add("ctr");

    let held = transact_token::pause_after_token_reserved(&account);
    let first = request.send(&engine, &table.key_info, &token);
    reached(&held).await;
    let txn_id = ledger_entries(&engine, &table.key_info, &token).await[0].txn_id;
    let claim = transact_token::pause_at(TokenPoint::BeforeLedgerClaim, &account);
    let pass = {
        let engine = Arc::clone(&engine);
        let keyspace = keyspace.clone();
        tokio::spawn(async move { engine.recover_transaction(&keyspace, txn_id).await })
    };
    reached(&claim).await;
    held.release();
    let first = first.await.expect("join");
    assert!(first.is_ok(), "the send commits: {first:?}");
    assert!(
        engine
            .read_ledger_entry(&keyspace, txn_id)
            .await
            .unwrap()
            .is_none(),
        "the send deleted its entry"
    );

    claim.release();
    let pass = pass.await.expect("join");
    assert!(pass.is_ok(), "the pass ends without an error: {pass:?}");
    let row = token_row(&engine, &account, &token).await;
    assert_eq!(
        row.as_ref().map(|(state, _)| state.as_str()),
        Some("COMMITTED"),
        "{row:?}"
    );
    assert_eq!(
        counter(&engine, &table.key_info, "ctr").await.as_deref(),
        Some("1")
    );
}

/// The worker takes over the entry of a send with no token that waits
/// before its second PREPARE marker, rolls the first marker back, and holds
/// before it deletes the entry, which is then CANCELLING. The send resumes:
/// the entry exists but is not PREPARING, so the move to COMMITTING does not
/// apply, and the send answers Transient and clears its second marker. Once
/// the worker deletes the entry, a send on the second key commits.
#[tokio::test]
async fn a_send_with_no_token_does_not_commit_over_a_cancelling_entry() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = live_table(&engine, "TokenlessCancelling").await;
    let account = table.key_info.account_id.clone();
    let keyspace = engine.account_keyspace(&account);

    let on_first = pause_before_prepare_marker(&account);
    let first = Send::adds(&["ctr1", "ctr2"]).send_without_token(&engine, &table.key_info);
    reached(&on_first).await;
    let on_second = pause_before_prepare_marker(&account);
    on_first.release();
    reached(&on_second).await;
    let entries = engine
        .scan_old_transactions(&keyspace, i64::MAX)
        .await
        .expect("scan ledger");
    assert_eq!(entries.len(), 1, "the entries of the send");
    let txn_id = entries[0].txn_id;

    let stop = transact_token::pause_at(TokenPoint::BeforeRecoveryLedgerDelete, &account);
    let pass = {
        let engine = Arc::clone(&engine);
        let keyspace = keyspace.clone();
        tokio::spawn(async move { engine.recover_transaction(&keyspace, txn_id).await })
    };
    reached(&stop).await;
    let entry = engine
        .read_ledger_entry(&keyspace, txn_id)
        .await
        .expect("read the entry")
        .expect("the entry is still there");
    assert_eq!(entry.state, "CANCELLING");

    on_second.release();
    let first = first.await.expect("join");
    assert!(
        matches!(first, Err(StorageError::Transient(_))),
        "the send over a CANCELLING entry: {first:?}"
    );
    stop.release();
    pass.await.expect("join").expect("recover_transaction");
    let later = Send::add("ctr2")
        .send_without_token(&engine, &table.key_info)
        .await
        .expect("join");
    assert!(later.is_ok(), "a later send on the second key: {later:?}");
    assert_eq!(
        counter(&engine, &table.key_info, "ctr2").await.as_deref(),
        Some("1")
    );
    assert_eq!(counter(&engine, &table.key_info, "ctr1").await, None);
}
