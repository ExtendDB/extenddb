// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The recovery worker and the `ClientRequestToken` of `TransactWriteItems`
//! (#1718): the worker takes an entry over from a send that is still
//! running, with a token or without one, resolves the token before it
//! deletes the entry, resolves an entry whose table is gone; a commit whose
//! token mark fails still answers the commit; a token row in flight
//! expires; a token 1.1.0 stored still answers.
//!
//! Each counter test sends `ADD c :one` on a key, so a transaction that
//! is applied twice leaves `c` at 2.

use std::sync::Arc;

use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::test_hooks::{
    self as test_hooks,
    transact_token::{self, TokenPoint},
};

use crate::helpers::{TestTable, setup_engine};
use crate::transact_token_support::{
    FINGERPRINT, Send, counter, exists, ledger_entries, new_token, reached, recover, token_row,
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

/// The worker resolves the entry of a send that is still running (its
/// PREPARE outlived the worker's timeout). The worker takes the entry over
/// before it releases the token, so the send, once it resumes, cannot
/// commit: it answers Transient, and the retry that ran in the meantime is
/// the one commit. The send resumes while the worker's pass is held after
/// the release and before the entry is deleted, the window in which only
/// the takeover stops the send.
#[tokio::test]
async fn recovery_of_a_running_send_keeps_it_from_committing() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = live_table(&engine, "TokenRecoverLive").await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::add("ctr");

    let held = transact_token::pause_after_token_reserved(&account);
    let first = request.send(&engine, &table.key_info, &token);
    reached(&held).await;
    let stop = transact_token::pause_at(TokenPoint::BeforeRecoveryLedgerDelete, &account);
    let pass = {
        let engine = Arc::clone(&engine);
        let key_info = table.key_info.clone();
        let token = token.clone();
        tokio::spawn(async move { recover(&engine, &key_info, &token).await })
    };
    reached(&stop).await;
    assert_eq!(token_row(&engine, &account, &token).await, None);

    request
        .run(&engine, &table.key_info, &token)
        .await
        .expect("the retry commits");
    assert_eq!(
        counter(&engine, &table.key_info, "ctr").await.as_deref(),
        Some("1")
    );

    held.release();
    let first = first.await.expect("join");
    assert!(
        matches!(first, Err(StorageError::Transient(_))),
        "the send recovery took over: {first:?}"
    );
    stop.release();
    assert_eq!(pass.await.expect("join"), 1);
    assert_eq!(
        counter(&engine, &table.key_info, "ctr").await.as_deref(),
        Some("1")
    );
    let replay = request.run(&engine, &table.key_info, &token).await;
    assert!(
        matches!(replay, Err(StorageError::IdempotentReplay)),
        "after both: {replay:?}"
    );
}

/// The worker takes over the entry of a send with no token that is still
/// running, while the send waits before its second PREPARE marker, and
/// rolls the entry back. With no token row to stop it, only the move to
/// COMMITTING keeps the send from committing once it resumes: it answers
/// Transient and clears the marker it then wrote, so a later send on the
/// second key commits.
#[tokio::test]
async fn recovery_of_a_running_send_without_a_token_keeps_it_from_committing() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = live_table(&engine, "TokenlessRecoverLive").await;
    let account = table.key_info.account_id.clone();
    let keyspace = engine.account_keyspace(&account);

    let on_first = test_hooks::pause_before_prepare_marker(&account);
    let first = Send::adds(&["ctr1", "ctr2"]).send_without_token(&engine, &table.key_info);
    reached(&on_first).await;
    let on_second = test_hooks::pause_before_prepare_marker(&account);
    on_first.release();
    reached(&on_second).await;
    let entries = engine
        .scan_old_transactions(&keyspace, i64::MAX)
        .await
        .expect("scan ledger");
    assert_eq!(entries.len(), 1, "the entries of the send");
    assert_eq!(entries[0].client_token, None);
    engine
        .recover_transaction(&keyspace, entries[0].txn_id)
        .await
        .expect("recover_transaction");

    on_second.release();
    let first = first.await.expect("join");
    assert!(
        matches!(first, Err(StorageError::Transient(_))),
        "the send recovery took over: {first:?}"
    );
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

/// The worker marks the token of a COMMITTING entry before it deletes the
/// entry. A pass stopped between the two leaves the token marked, so the
/// retry replays and nothing is applied twice.
#[tokio::test]
async fn recovery_marks_the_token_before_it_deletes_the_entry() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = live_table(&engine, "TokenRecoverOrder").await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::add("ctr");

    let held = transact_token::pause_before_token_resolved(&account);
    let first = request.send(&engine, &table.key_info, &token);
    reached(&held).await;
    first.abort();
    assert!(first.await.is_err(), "the first send was not dropped");

    let stop = transact_token::pause_at(TokenPoint::BeforeRecoveryLedgerDelete, &account);
    let pass = {
        let engine = Arc::clone(&engine);
        let key_info = table.key_info.clone();
        let token = token.clone();
        tokio::spawn(async move { recover(&engine, &key_info, &token).await })
    };
    reached(&stop).await;
    pass.abort();
    assert!(pass.await.is_err(), "the recovery pass was not dropped");

    let retry = request.run(&engine, &table.key_info, &token).await;
    assert!(
        matches!(retry, Err(StorageError::IdempotentReplay)),
        "retry after the stopped pass: {retry:?}"
    );
    assert_eq!(recover(&engine, &table.key_info, &token).await, 1);
    assert_eq!(
        counter(&engine, &table.key_info, "ctr").await.as_deref(),
        Some("1")
    );
}

/// A commit whose token mark fails answers the commit, with the members'
/// images. The token stays in flight with its ledger entry until the worker
/// marks it; the retry then replays.
#[tokio::test]
async fn a_commit_whose_token_mark_fails_answers_the_commit() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = live_table(&engine, "TokenMarkFails").await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::add("ctr");

    transact_token::fail_token_marks(&account, 1);
    let images = request
        .run(&engine, &table.key_info, &token)
        .await
        .expect("the committed send answers the commit");
    // The answer carries the member's images, which the engine rates the
    // index writes from: no old item, and the new one with `c` at 1.
    assert_eq!(images.len(), 1, "{images:?}");
    assert_eq!(images[0].0, None, "{images:?}");
    assert_eq!(
        images[0].1.as_ref().and_then(|item| item.get("c")),
        Some(&extenddb_core::types::AttributeValue::N("1".to_owned())),
        "{images:?}"
    );
    assert_eq!(
        counter(&engine, &table.key_info, "ctr").await.as_deref(),
        Some("1")
    );
    assert_eq!(
        token_row(&engine, &account, &token)
            .await
            .map(|(state, _)| state),
        Some("IN_FLIGHT".to_owned())
    );
    let retry = request.run(&engine, &table.key_info, &token).await;
    assert!(
        matches!(retry, Err(StorageError::TransactionInProgress)),
        "retry before recovery: {retry:?}"
    );
    assert_eq!(recover(&engine, &table.key_info, &token).await, 1);
    let retry = request.run(&engine, &table.key_info, &token).await;
    assert!(
        matches!(retry, Err(StorageError::IdempotentReplay)),
        "retry after recovery: {retry:?}"
    );
    assert_eq!(
        counter(&engine, &table.key_info, "ctr").await.as_deref(),
        Some("1")
    );
}

/// A dropped commit whose table the recovery steps cannot read (deleted
/// before the worker reached the entry; here a table with no catalog key
/// schema) is resolved without its operations: the token is marked and the
/// entry deleted, so a retry replays instead of answering
/// TransactionInProgress with no end.
#[tokio::test]
async fn recovery_resolves_an_entry_whose_table_is_gone() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenTableGone", false).await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::puts(&["a"]);

    let held = transact_token::pause_before_token_resolved(&account);
    let first = request.send(&engine, &table.key_info, &token);
    reached(&held).await;
    first.abort();
    assert!(first.await.is_err(), "the first send was not dropped");

    assert_eq!(recover(&engine, &table.key_info, &token).await, 1);
    assert!(
        ledger_entries(&engine, &table.key_info, &token)
            .await
            .is_empty()
    );
    let retry = request.run(&engine, &table.key_info, &token).await;
    assert!(
        matches!(retry, Err(StorageError::IdempotentReplay)),
        "retry after recovery: {retry:?}"
    );
}

/// A row in flight expires with its TTL, so a token whose send and recovery
/// both stopped is free again; a committed row carries no TTL and outlives
/// it.
#[tokio::test]
async fn a_row_in_flight_expires_and_a_committed_row_stays() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenTtl", false).await;
    let account = table.key_info.account_id.clone();
    transact_token::set_in_flight_ttl(&account, 2);

    let held_token = new_token();
    let held = transact_token::pause_after_token_reserved(&account);
    let first = Send::puts(&["a"]).send(&engine, &table.key_info, &held_token);
    reached(&held).await;
    first.abort();
    assert!(first.await.is_err(), "the first send was not dropped");

    let committed_token = new_token();
    Send::puts(&["b"])
        .run(&engine, &table.key_info, &committed_token)
        .await
        .expect("commit");

    tokio::time::sleep(std::time::Duration::from_secs(4)).await;
    assert_eq!(token_row(&engine, &account, &held_token).await, None);
    assert_eq!(
        token_row(&engine, &account, &committed_token)
            .await
            .map(|(state, _)| state),
        Some("COMMITTED".to_owned())
    );
    Send::puts(&["a"])
        .run(&engine, &table.key_info, &held_token)
        .await
        .expect("the expired token runs");
    let replay = Send::puts(&["b"])
        .run(&engine, &table.key_info, &committed_token)
        .await;
    assert!(
        matches!(replay, Err(StorageError::IdempotentReplay)),
        "the committed token: {replay:?}"
    );
}

/// A token 1.1.0 stored in `idempotency_tokens_by_account` answers as a
/// committed token: the same request replays, another is a mismatch, and
/// neither writes.
#[tokio::test]
async fn a_token_stored_by_1_1_0_answers_as_committed() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = TestTable::new(&engine, "TokenLegacy", false).await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    extenddb_storage_cassandra::cassandra_util::execute::<StorageError>(
        &engine.session_arc(),
        &format!(
            "INSERT INTO {}.idempotency_tokens_by_account (account_id, \"token\", fingerprint, \
             created_at) VALUES (?, ?, ?, ?)",
            engine.catalog_keyspace()
        ),
        cdrs_tokio::query_values!(account.as_str(), token.as_str(), FINGERPRINT, 0_i64),
        "insert a 1.1.0 token",
    )
    .await
    .expect("insert a 1.1.0 token");

    let replay = Send::puts(&["a"])
        .run(&engine, &table.key_info, &token)
        .await;
    assert!(
        matches!(replay, Err(StorageError::IdempotentReplay)),
        "same request: {replay:?}"
    );
    let other = Send::puts(&["b"])
        .with_fingerprint("fedcba9876543210")
        .run(&engine, &table.key_info, &token)
        .await;
    assert!(
        matches!(other, Err(StorageError::IdempotentMismatch)),
        "other request: {other:?}"
    );
    assert!(!exists(&engine, &table.key_info, "a").await);
    assert!(!exists(&engine, &table.key_info, "b").await);
    assert_eq!(token_row(&engine, &account, &token).await, None);
}

/// A committed send whose token mark keeps failing leaves its row in flight
/// for the worker. The send pinned the row before its commit, so the row
/// outlives the in-flight TTL: a retry after the TTL answers
/// TransactionInProgress, not a new run, and replays once the worker marks
/// the token.
#[tokio::test]
async fn a_committed_send_keeps_its_token_past_the_in_flight_ttl() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = live_table(&engine, "TokenPinnedCommit").await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::add("ctr");
    transact_token::set_in_flight_ttl(&account, 2);
    transact_token::fail_token_marks(&account, 1000);

    request
        .run(&engine, &table.key_info, &token)
        .await
        .expect("the committed send answers the commit");
    let keyspace = engine.account_keyspace(&account);
    for entry in ledger_entries(&engine, &table.key_info, &token).await {
        assert!(
            engine
                .recover_transaction(&keyspace, entry.txn_id)
                .await
                .is_err(),
            "the mark fails in recovery too"
        );
    }
    tokio::time::sleep(std::time::Duration::from_secs(4)).await;
    assert_eq!(
        token_row(&engine, &account, &token)
            .await
            .map(|(state, _)| state),
        Some("IN_FLIGHT".to_owned()),
        "the row of a committed send expired"
    );
    let retry = request.run(&engine, &table.key_info, &token).await;
    assert!(
        matches!(retry, Err(StorageError::TransactionInProgress)),
        "retry after the TTL: {retry:?}"
    );
    assert_eq!(
        counter(&engine, &table.key_info, "ctr").await.as_deref(),
        Some("1")
    );

    transact_token::fail_token_marks(&account, 0);
    assert_eq!(recover(&engine, &table.key_info, &token).await, 1);
    let retry = request.run(&engine, &table.key_info, &token).await;
    assert!(
        matches!(retry, Err(StorageError::IdempotentReplay)),
        "retry after recovery: {retry:?}"
    );
    assert_eq!(
        counter(&engine, &table.key_info, "ctr").await.as_deref(),
        Some("1")
    );
}

/// A send held in PREPARE past the in-flight TTL, with no recovery pass,
/// finds its row gone (here a retry has reserved the token and committed)
/// and does not commit: it answers Transient, and the counter stays at 1.
#[tokio::test]
async fn a_send_whose_row_expired_in_prepare_does_not_commit() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = Arc::new(setup_engine().await);
    let table = live_table(&engine, "TokenExpiredPrepare").await;
    let account = table.key_info.account_id.clone();
    let token = new_token();
    let request = Send::add("ctr");
    transact_token::set_in_flight_ttl(&account, 2);

    let held = transact_token::pause_after_token_reserved(&account);
    let first = request.send(&engine, &table.key_info, &token);
    reached(&held).await;
    tokio::time::sleep(std::time::Duration::from_secs(4)).await;
    assert_eq!(token_row(&engine, &account, &token).await, None);
    request
        .run(&engine, &table.key_info, &token)
        .await
        .expect("the retry commits");
    held.release();
    let first = first.await.expect("join");
    assert!(
        matches!(first, Err(StorageError::Transient(_))),
        "the send whose row expired: {first:?}"
    );
    assert_eq!(
        counter(&engine, &table.key_info, "ctr").await.as_deref(),
        Some("1")
    );
}

/// The worker rolls back a PREPARING entry with an operation on a data
/// table that was dropped (here a table id with no data table in the
/// keyspace), followed by one on a key that holds its marker. The dropped
/// table's operation is left out, the marker is cleared, and the entry is
/// deleted.
#[tokio::test]
async fn recovery_rolls_back_an_entry_whose_data_table_is_gone() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use cdrs_tokio::types::IntoRustByName as _;
    use extenddb_storage_cassandra::cassandra_util::{apply_lwt, query_rows};
    use extenddb_storage_cassandra::data::transaction_ledger::TransactionState;

    let engine = setup_engine().await;
    let table = TestTable::new(&engine, "RollbackTableGone", false).await;
    let keyspace = engine.account_keyspace(&table.key_info.account_id);
    let data_table = crate::helpers::data_table(&engine, &table);
    let txn_id = uuid::Uuid::new_v4();
    assert!(
        apply_lwt::<StorageError>(
            &engine.session_arc(),
            &format!(
                "UPDATE {data_table} SET prepared_txn_id = ?, prepared_txn_timestamp = ? \
                 WHERE pk = 'k' IF prepared_txn_id = null"
            ),
            cdrs_tokio::query_values!(txn_id, 1_i64),
            "prepare by hand",
        )
        .await
        .unwrap()
    );
    let op = |table_id: &str| {
        serde_json::json!({
            "op": "DELETE", "table_id": table_id, "pk": "k",
            "sk_col": null, "sk_val": null, "item_data": null,
        })
    };
    let gone = uuid::Uuid::new_v4().to_string();
    let ops = serde_json::json!([op(&gone), op(&table.key_info.table_id)]).to_string();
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

    engine
        .recover_transaction(&keyspace, txn_id)
        .await
        .expect("recovery of the entry whose data table is gone");
    assert!(
        engine
            .read_ledger_entry(&keyspace, txn_id)
            .await
            .unwrap()
            .is_none(),
        "the entry stayed"
    );
    let rows = query_rows::<StorageError>(
        &engine.session_arc(),
        &format!("SELECT prepared_txn_id FROM {data_table} WHERE pk = 'k'"),
        cdrs_tokio::query_values!(),
        "marker",
    )
    .await
    .unwrap();
    let marker: Option<uuid::Uuid> = rows
        .first()
        .and_then(|row| row.get_by_name("prepared_txn_id").ok().flatten());
    assert_eq!(marker, None, "the marker stayed");
}
