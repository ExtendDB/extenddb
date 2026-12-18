// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A claimed PutItem or UpdateItem on a TTL table whose claim is gone when
//! it reads the claim's write time (`data::claim_time`).
//!
//! The write stamps its batch with the claim's ballot, read back right after
//! the claim applies. A pause hook stops the write between the two. The test
//! takes the claim away in the gap, as its expiry would, and either lets
//! another PutItem in or takes the claim itself, as another writer would.
//! The write must answer the retryable conflict to itself, read the row
//! again and write after the other owner, and leave the key writable. A
//! read that fails must release the claim and answer its error.
//!
//! The cases of each test share one engine, one catalog keyspace and one
//! account per table shape, and drop them at the end, so the module leaves
//! few tables on the node.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::helpers::{IsolatedAccount, IsolatedEngine, isolated_account, isolated_engine};
use crate::ttl_write_order::{Write, enable_ttl, item_with, key_of, send, table_input};
use extenddb_core::types::Item;
use extenddb_storage::DataEngine as _;
use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::test_hooks;

/// How the test takes the claim away while the write is paused.
#[derive(Clone, Copy, Debug)]
enum Taken {
    /// The claim lapses, and another PutItem writes the key.
    Expired,
    /// The claim lapses, and another writer claims the row and holds it for
    /// 300 ms.
    Handed,
}

/// An engine with one TTL table of each shape, the one without a sort key
/// first.
async fn fixture(tag: &str) -> (IsolatedEngine, [IsolatedAccount; 2]) {
    let isolated = isolated_engine(tag).await;
    let plain = isolated_account(&isolated, table_input(false)).await;
    let sorted = isolated_account(&isolated, table_input(true)).await;
    enable_ttl(&isolated.engine, &plain.key_info).await;
    enable_ttl(&isolated.engine, &sorted.key_info).await;
    (isolated, [plain, sorted])
}

/// The Paxos write that removes the claim on `id`, as its expiry leaves the
/// row to the next claim.
fn expire_cql(account: &IsolatedAccount, id: &str, sort_key: bool) -> String {
    format!(
        "UPDATE {}.items_{} SET prepared_txn_id = null, prepared_txn_timestamp = null \
         WHERE pk = '{id}'{} IF EXISTS",
        account.keyspace,
        account.key_info.table_id.replace('-', "_"),
        if sort_key { " AND sk_s = 's'" } else { "" }
    )
}

/// The key can be claimed again at once; releases that claim.
async fn assert_claimable(
    isolated: &IsolatedEngine,
    account: &IsolatedAccount,
    key: &Item,
    label: &str,
) {
    let engine = &isolated.engine;
    let key_info = &account.key_info;
    let stored = engine.get_item(key_info, key).await.expect("get_item");
    let claim = engine
        .acquire_ttl_mutation_claim(key_info, key, stored.as_ref())
        .await
        .unwrap_or_else(|e| panic!("{label}: the key is still held: {e:?}"));
    engine
        .release_ttl_mutation_claim(key_info, key, claim)
        .await;
}

async fn the_write_retries_after_its_claim_is_gone(
    isolated: &IsolatedEngine,
    account: &IsolatedAccount,
    write: Write,
    sort_key: bool,
    taken: Taken,
) {
    let engine = &isolated.engine;
    let key_info = &account.key_info;
    let id = format!("{write:?}-{taken:?}");
    let key = key_of(&id, sort_key);
    let label = format!("{write:?}, sort key {sort_key}, {taken:?}");
    send(engine, key_info, &key, Write::Put, "seed")
        .await
        .unwrap_or_else(|e| panic!("{label}: seed: {e:?}"));
    let expire = expire_cql(account, &id, sort_key);

    let pause = test_hooks::claim_clock::pause_before_claim_read(&key_info.account_id);
    let done = Arc::new(AtomicBool::new(false));
    let paused = async {
        let answered = send(engine, key_info, &key, write, "late").await;
        done.store(true, Ordering::SeqCst);
        answered
    };
    let other = async {
        pause.reached().await;
        engine
            .session_arc()
            .query(expire.as_str())
            .await
            .expect("take the claim away");
        match taken {
            Taken::Expired => {
                send(engine, key_info, &key, Write::Put, "other")
                    .await
                    .unwrap_or_else(|e| panic!("{label}: the other PutItem: {e:?}"));
                pause.release();
                false
            }
            Taken::Handed => {
                let stored = engine.get_item(key_info, &key).await.expect("get_item");
                let claim = engine
                    .acquire_ttl_mutation_claim(key_info, &key, stored.as_ref())
                    .await
                    .unwrap_or_else(|e| panic!("{label}: the other claim: {e:?}"));
                pause.release();
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                let early = done.load(Ordering::SeqCst);
                engine
                    .release_ttl_mutation_claim(key_info, &key, claim)
                    .await;
                early
            }
        }
    };
    let (answered, answered_while_held) = tokio::join!(paused, other);
    answered.unwrap_or_else(|e| panic!("{label}: the paused write: {e:?}"));
    assert!(
        !answered_while_held,
        "{label}: the paused write answered while another writer held the claim"
    );
    let stored = engine.get_item(key_info, &key).await.expect("get_item");
    assert_eq!(
        stored,
        Some(item_with(&key, "late")),
        "{label}: the item after both writers"
    );
    assert_claimable(isolated, account, &key, &label).await;
}

/// PutItem and UpdateItem on both table shapes, the claim expired with
/// another PutItem written, or handed to another writer, between the claim
/// and the write-time read.
#[tokio::test]
async fn a_write_whose_claim_is_gone_writes_after_the_other_owner() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let _one_at_a_time = crate::ttl_write_order::one_at_a_time().await;
    let (isolated, accounts) = fixture("tcr1").await;
    for (account, sort_key) in accounts.iter().zip([false, true]) {
        for write in [Write::Put, Write::Update] {
            for taken in [Taken::Expired, Taken::Handed] {
                the_write_retries_after_its_claim_is_gone(
                    &isolated, account, write, sort_key, taken,
                )
                .await;
            }
        }
        test_hooks::clear_update_item_losses(&account.key_info.account_id);
    }
    isolated.drop_keyspaces_now().await;
}

/// PutItem and UpdateItem on both table shapes whose read of the claim's
/// write time fails answer the read's error, leave the item as it was, and
/// leave the key claimable at once, not after the claim's 120 s lapse.
#[tokio::test]
async fn a_write_whose_claim_read_fails_answers_the_error_and_releases_the_claim() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let _one_at_a_time = crate::ttl_write_order::one_at_a_time().await;
    let (isolated, accounts) = fixture("tcr2").await;
    let engine = &isolated.engine;
    for (account, sort_key) in accounts.iter().zip([false, true]) {
        let key_info = &account.key_info;
        for write in [Write::Put, Write::Update] {
            let key = key_of(&format!("{write:?}-read"), sort_key);
            let label = format!("{write:?}, sort key {sort_key}, read fails");
            send(engine, key_info, &key, Write::Put, "seed")
                .await
                .unwrap_or_else(|e| panic!("{label}: seed: {e:?}"));
            test_hooks::claim_clock::fail_next_claim_read(&key_info.account_id);
            let answered = send(engine, key_info, &key, write, "late").await;
            assert!(
                matches!(&answered, Err(StorageError::Internal(message)) if message.contains("test hook")),
                "{label}: answered {answered:?}"
            );
            let stored = engine.get_item(key_info, &key).await.expect("get_item");
            assert_eq!(stored, Some(item_with(&key, "seed")), "{label}: the item");
            assert_claimable(&isolated, account, &key, &label).await;
        }
        test_hooks::clear_update_item_losses(&key_info.account_id);
    }
    isolated.drop_keyspaces_now().await;
}
