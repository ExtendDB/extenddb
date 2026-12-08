// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The windows an UpdateItem call sleeps in while it loses every attempt
//! (#878), and the claim an UpdateItem or a DeleteItem leaves visible on a
//! TTL table (#1541, #1585).
//!
//! A call that loses its version check, or its TTL claim, or finds the item
//! held by another owner, sleeps a random time below a window and tries
//! again, 40 times, and then answers `TransactionConflict`. The windows are
//! 4, 8, 16, 32, 64 and 128 ms, then 256 ms for the other 34 sleeps. Each
//! test makes one of the three losses certain, records the windows the sleeps
//! would have used (the hook skips the sleeps), and compares them. A call
//! that sleeps in another window, sleeps less often, or does not sleep at one
//! of the three sites fails the comparison.

use crate::helpers::{IsolatedAccount, IsolatedEngine, isolated_account, isolated_engine};
use extenddb_core::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, CreateTableInput, Item, KeySchemaElement, KeyType,
    ReturnValuesOnConditionCheckFailure, ScalarAttributeType,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine as _, MetadataEngine as _, TransactWriteOp};
use extenddb_storage_cassandra::test_hooks;

/// The windows of the 40 sleeps of a call that loses all 41 attempts.
fn expected_windows() -> Vec<u64> {
    let mut windows = vec![4, 8, 16, 32, 64, 128];
    windows.extend(std::iter::repeat_n(256, 34));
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
    let (isolated, account) = table_fixture(tag, table_input("UpdateRetry"), ttl).await;
    put_item(&isolated, &account).await;
    (isolated, account)
}

/// An engine of its own with the table `input` describes, and TTL enabled on
/// the table when `ttl` is set.
async fn table_fixture(
    tag: &str,
    input: CreateTableInput,
    ttl: bool,
) -> (IsolatedEngine, IsolatedAccount) {
    let isolated = isolated_engine(tag).await;
    let account = isolated_account(&isolated, input).await;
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
    (isolated, account)
}

/// `ADD n :one` on the item `hot`, returning the item it wrote.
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
            true,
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
    assert_eq!(windows.iter().sum::<u64>(), 8_956);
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
        .get_item(&account.key_info, &key())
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

/// After an `ADD` on a TTL table, the next writer's claim on the item is seen
/// by the writer after it, with the application clock 50 ms ahead of the
/// Cassandra coordinator's (#1541).
///
/// The claimed write path's batch used to clear its claim at the application
/// clock, in microseconds. Cassandra stamps a Paxos write at millisecond
/// precision, so that null could sit above the next writer's claim and hide
/// it: the claim applied, the row still read as unclaimed, and a third writer
/// claimed the same image, so two writers wrote the same sum. With one clock
/// the two stamps fell in the same millisecond in one round in 50 to 200 of
/// the measured runs; the hook stamps the batch 50 ms ahead, as a host whose
/// clock leads the coordinator's would, and every claim in that window was
/// hidden. The batch now leaves the claim to a Paxos release, whatever the
/// clocks do.
/// Each round is one update, then two claims on the image it wrote: the
/// first must apply and the second must find the row held.
#[tokio::test]
async fn a_claim_taken_after_an_update_on_a_ttl_table_is_seen_by_the_next_claim() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (isolated, account) = fixture("uir4", true).await;
    let engine = &isolated.engine;
    let key_info = &account.key_info;
    test_hooks::lead_update_item_timestamps(
        &key_info.account_id,
        std::time::Duration::from_millis(50),
    );

    for round in 0..50 {
        let (_, written) = update_hot(&isolated, &account).await.expect("update_item");
        let image = written.expect("the written item");
        let first = engine
            .acquire_ttl_mutation_claim(key_info, &key(), Some(&image))
            .await
            .expect("the first claim after the update applies");
        let second = engine
            .acquire_ttl_mutation_claim(key_info, &key(), Some(&image))
            .await;
        let held = matches!(second, Err(StorageError::TransactionConflict(_)));
        engine
            .release_ttl_mutation_claim(key_info, &key(), first)
            .await;
        if let Ok(claim) = second {
            engine
                .release_ttl_mutation_claim(key_info, &key(), claim)
                .await;
        }
        assert!(
            held,
            "round {round}: a second claim applied on the image an update had just written, \
             so the first claim was hidden"
        );
    }
    test_hooks::clear_update_item_losses(&key_info.account_id);
}

/// After a DeleteItem on a TTL table, with the application clock 50 ms ahead
/// of the Cassandra coordinator's, the next claim on the key is seen by the
/// claim after it and the key holds no row, and a TransactWriteItems Put of
/// the key is stored (#1585).
///
/// The claimed delete used to remove the row with a tombstone at the pinned
/// application clock. It covered the claim columns, so a claim whose Paxos
/// ballot fell at or below it applied but stayed hidden. Cell deletes at that
/// clock still hid the item a transaction committed right after the delete:
/// the transaction answered success and the item was not there. The delete
/// now removes each cell at its own write time, and the transaction cases
/// write the item with an UpdateItem that the hook also leads, so its cells
/// are ahead of the coordinator's clock until the delete waits that out.
/// Each table shape also runs with items that TransactWriteItems wrote, whose
/// row marker cell deletes leave. On a table with a sort key the hook leads
/// the delete's `partition_max_delete_timestamp` and not the transaction's
/// own timestamp, so the transaction is refused there on every build; a host
/// whose clock leads leads both.
#[tokio::test]
async fn a_delete_on_a_ttl_table_hides_no_later_claim_or_transaction() {
    #[derive(Clone, Copy, Debug)]
    enum Writer {
        PutItem,
        UpdateItem,
        TransactWriteItems,
    }
    fn put<'a>(
        key_info: &'a extenddb_core::types::TableKeyInfo,
        item: &'a Item,
        maps: &'a ExpressionMaps,
    ) -> [TransactWriteOp<'a>; 1] {
        [TransactWriteOp::Put {
            key_info,
            item,
            condition: None,
            maps,
            return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
            stream: None,
        }]
    }
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    // (the table has a sort key, what writes the item, a TransactWriteItems
    // Put follows the delete instead of two claims)
    let cases = [
        (false, Writer::PutItem, false),
        (false, Writer::TransactWriteItems, false),
        (true, Writer::PutItem, false),
        (true, Writer::TransactWriteItems, false),
        (false, Writer::PutItem, true),
        (false, Writer::UpdateItem, true),
    ];
    for (case, (sort_key, writer, then_transaction)) in cases.into_iter().enumerate() {
        let mut input = table_input("DeleteClaim");
        let mut key = key();
        if sort_key {
            input.key_schema.push(KeySchemaElement {
                attribute_name: "sk".to_string(),
                key_type: KeyType::Range,
            });
            input.attribute_definitions.push(AttributeDefinition {
                attribute_name: "sk".to_string(),
                attribute_type: ScalarAttributeType::S,
            });
            key.insert("sk".to_string(), AttributeValue::S("s".to_string()));
        }
        let (isolated, account) = table_fixture(&format!("uir5{case}"), input, true).await;
        let engine = &isolated.engine;
        let key_info = &account.key_info;
        let row_query = format!(
            "SELECT pk FROM {}.items_{} WHERE pk = 'hot'{}",
            account.keyspace,
            key_info.table_id.replace('-', "_"),
            if sort_key { " AND sk_s = 's'" } else { "" }
        );
        let maps = ExpressionMaps::default();
        test_hooks::lead_update_item_timestamps(
            &key_info.account_id,
            std::time::Duration::from_millis(50),
        );

        for round in 0..20 {
            let label = format!(
                "sort key {sort_key}, written by {writer:?}, then a transaction \
                 {then_transaction}, round {round}"
            );
            // A transaction's PREPARE refuses a timestamp at or below the
            // static partition_max_delete_timestamp, which the last round's
            // led delete wrote, so each round starts after the lead.
            tokio::time::sleep(std::time::Duration::from_millis(60)).await;
            match writer {
                Writer::PutItem => engine
                    .put_item(key_info, key.clone(), false, None, &maps, None)
                    .await
                    .map(drop),
                Writer::UpdateItem => update_hot(&isolated, &account).await.map(drop),
                Writer::TransactWriteItems => engine
                    .transact_write_items(&put(key_info, &key, &maps), None)
                    .await
                    .map(drop),
            }
            .unwrap_or_else(|e| panic!("{label}: the write: {e:?}"));
            let deleted = engine
                .delete_item(key_info, &key, true, None, &maps, None)
                .await
                .unwrap_or_else(|e| panic!("{label}: DeleteItem: {e:?}"));
            assert!(deleted.is_some(), "{label}: the delete removed no item");

            if then_transaction {
                let mut item = key.clone();
                item.insert("v".to_string(), AttributeValue::S(round.to_string()));
                engine
                    .transact_write_items(&put(key_info, &item, &maps), None)
                    .await
                    .unwrap_or_else(|e| panic!("{label}: TransactWriteItems Put: {e:?}"));
                let stored = engine
                    .get_item(key_info, &key)
                    .await
                    .unwrap_or_else(|e| panic!("{label}: GetItem: {e:?}"));
                assert_eq!(
                    stored,
                    Some(item),
                    "{label}: the item a transaction stored right after the delete"
                );
                continue;
            }
            let first = engine
                .acquire_ttl_mutation_claim(key_info, &key, None)
                .await
                .unwrap_or_else(|e| panic!("{label}: the first claim after the delete: {e:?}"));
            let second = engine
                .acquire_ttl_mutation_claim(key_info, &key, None)
                .await;
            let held = matches!(second, Err(StorageError::TransactionConflict(_)));
            engine
                .release_ttl_mutation_claim(key_info, &key, first)
                .await;
            if let Ok(claim) = second {
                engine
                    .release_ttl_mutation_claim(key_info, &key, claim)
                    .await;
            }
            assert!(
                held,
                "{label}: a second claim applied on the key a delete had just removed, \
                 so the first claim was hidden"
            );
            let rows = engine
                .session_arc()
                .query(row_query.as_str())
                .await
                .expect("read the base row")
                .response_body()
                .expect("the response body")
                .into_rows()
                .unwrap_or_default();
            assert!(rows.is_empty(), "{label}: the delete left a row on the key");
        }
        test_hooks::clear_update_item_losses(&key_info.account_id);
    }
}
