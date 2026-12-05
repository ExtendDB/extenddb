// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The windows an UpdateItem call sleeps in while it loses every attempt (#878).
//!
//! A call that loses its version check, or its TTL claim, or finds the item
//! held by another owner, sleeps a random time below a window and tries
//! again, 20 times, and then answers `TransactionConflict`. The windows are
//! 4, 8, 16, 32, 64 and 128 ms, then 256 ms for the other 14 sleeps. Each
//! test makes one of the three losses certain, records the windows the sleeps
//! would have used (the hook skips the sleeps), and compares them. A call
//! that sleeps in another window, sleeps less often, or does not sleep at one
//! of the three sites fails the comparison.

use crate::helpers::{IsolatedAccount, IsolatedEngine, isolated_account, isolated_engine};
use extenddb_core::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, CreateTableInput, Item, KeySchemaElement, KeyType,
    ScalarAttributeType,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine as _, MetadataEngine as _, ReadOptions};
use extenddb_storage_cassandra::test_hooks;

/// The windows of the 20 sleeps of a call that loses all 21 attempts.
fn expected_windows() -> Vec<u64> {
    let mut windows = vec![4, 8, 16, 32, 64, 128];
    windows.extend(std::iter::repeat_n(256, 14));
    windows
}

fn table_input(name: &str) -> CreateTableInput {
    CreateTableInput {
        table_name: name.to_string(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "id".to_string(),
            key_type: KeyType::Hash,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "id".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        local_secondary_indexes: None,
        global_secondary_indexes: None,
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
    }
}

fn key() -> Item {
    let mut key = Item::new();
    key.insert("id".to_string(), AttributeValue::S("hot".to_string()));
    key
}

async fn put_item(isolated: &IsolatedEngine, account: &IsolatedAccount) {
    isolated
        .engine
        .put_item(
            &account.key_info,
            key(),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .expect("put_item");
}

/// An engine of its own with one table, the item `hot` written, and TTL
/// enabled on the table when `ttl` is set.
async fn fixture(tag: &str, ttl: bool) -> (IsolatedEngine, IsolatedAccount) {
    let isolated = isolated_engine(tag).await;
    let account = isolated_account(&isolated, table_input("UpdateRetry")).await;
    let engine = &isolated.engine;
    if ttl {
        let (account_id, table_name) = (&account.key_info.account_id, &account.key_info.table_name);
        // A new table is CREATING until the control plane moves it on.
        let mut enabled = false;
        for _ in 0..50 {
            engine.process_control_plane_transitions().await.unwrap();
            match engine
                .update_ttl(account_id, table_name, "expires_at", true)
                .await
            {
                Ok(_) => {
                    enabled = true;
                    break;
                }
                Err(StorageError::TableNotActive(_)) => {
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
                Err(e) => panic!("update_ttl: {e:?}"),
            }
        }
        assert!(enabled, "the table did not become ACTIVE");
        engine
            .create_ttl_index(account_id, table_name, "expires_at")
            .await
            .unwrap();
    }
    put_item(&isolated, &account).await;
    (isolated, account)
}

/// `ADD n :one` on the item `hot`.
async fn update_hot(
    isolated: &IsolatedEngine,
    account: &IsolatedAccount,
) -> Result<(Option<Item>, Option<Item>), StorageError> {
    let actions = vec![UpdateAction::Add {
        path: vec![PathElement::Attribute("n".to_string())],
        value: Expr::Placeholder(":one".to_string()),
    }];
    let mut values = std::collections::HashMap::new();
    values.insert(":one".to_string(), AttributeValue::N("1".to_string()));
    let maps = ExpressionMaps::new(std::collections::HashMap::new(), values);
    isolated
        .engine
        .update_item(
            &account.key_info,
            &key(),
            &actions,
            false,
            false,
            None,
            &maps,
            None,
        )
        .await
}

fn assert_gave_up_after_the_windows(
    result: Result<(Option<Item>, Option<Item>), StorageError>,
    windows: &[u64],
) {
    assert!(
        matches!(result, Err(StorageError::TransactionConflict(_))),
        "a call that loses every attempt must give up with TransactionConflict, got {result:?}"
    );
    assert_eq!(
        windows,
        expected_windows().as_slice(),
        "the sleeps of a call that loses every attempt"
    );
    assert_eq!(windows.iter().sum::<u64>(), 3_836);
}

/// Every write loses its version check: the sleep after the lost write.
#[tokio::test]
async fn lost_version_checks_sleep_in_the_shared_window() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (isolated, account) = fixture("uir1", false).await;
    let account_id = account.key_info.account_id.clone();
    test_hooks::record_update_item_sleeps(&account_id);
    test_hooks::lose_update_item_writes(&account_id, usize::MAX);

    let result = update_hot(&isolated, &account).await;

    test_hooks::clear_update_item_losses(&account_id);
    let windows = test_hooks::take_update_item_sleeps(&account_id);
    assert_gave_up_after_the_windows(result, &windows);
}

/// Every TTL claim is lost: the sleep after the lost claim.
#[tokio::test]
async fn lost_ttl_claims_sleep_in_the_shared_window() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (isolated, account) = fixture("uir2", true).await;
    let account_id = account.key_info.account_id.clone();
    test_hooks::record_update_item_sleeps(&account_id);
    test_hooks::lose_update_item_claims(&account_id, usize::MAX);

    let result = update_hot(&isolated, &account).await;

    test_hooks::clear_update_item_losses(&account_id);
    let windows = test_hooks::take_update_item_sleeps(&account_id);
    assert_gave_up_after_the_windows(result, &windows);
}

/// The item is held by another owner's TTL claim: the sleep after the read
/// that finds the claim. No hook forces this loss; the test holds the claim.
#[tokio::test]
async fn a_held_ttl_claim_sleeps_in_the_shared_window() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (isolated, account) = fixture("uir3", true).await;
    let account_id = account.key_info.account_id.clone();
    let held = isolated
        .engine
        .get_item(&account.key_info, &key(), ReadOptions::default())
        .await
        .expect("get_item")
        .expect("the item");
    isolated
        .engine
        .acquire_ttl_mutation_claim(&account.key_info, &key(), Some(&held))
        .await
        .expect("claim the item");
    test_hooks::record_update_item_sleeps(&account_id);

    let result = update_hot(&isolated, &account).await;

    let windows = test_hooks::take_update_item_sleeps(&account_id);
    assert_gave_up_after_the_windows(result, &windows);
}
