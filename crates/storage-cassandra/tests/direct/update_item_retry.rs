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

/// `ADD n :one` on the item `hot` at `key`, returning the item it wrote.
async fn update_hot(
    isolated: &IsolatedEngine,
    account: &IsolatedAccount,
    key: &Item,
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
            key,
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

    let result = update_hot(&isolated, &account, &key()).await;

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

    let result = update_hot(&isolated, &account, &key()).await;

    test_hooks::clear_update_item_losses(&account_id);
    let windows = test_hooks::take_update_item_sleeps(&account_id);
    assert_gave_up_after_the_windows(result, &windows);
}

/// The item is held by another owner's TTL claim: the sleeps after the reads
/// that find the claim. No hook forces this loss; the test holds the claim.
/// An UpdateItem sleeps 40 times. A PutItem and a DeleteItem sleep in the
/// first 20 of the same windows and then answer `TransactionConflict`: 21
/// attempts. With 9, a hot item of a TTL table answered far more conflicts
/// once a put or update held its claim through its Paxos release (#1541).
#[tokio::test]
async fn a_held_ttl_claim_sleeps_in_the_shared_window() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (isolated, account) = fixture("uir3", true).await;
    let engine = &isolated.engine;
    let key_info = &account.key_info;
    let maps = ExpressionMaps::default();
    let held = engine
        .get_item(key_info, &key())
        .await
        .expect("get_item")
        .expect("the item");
    engine
        .acquire_ttl_mutation_claim(key_info, &key(), Some(&held))
        .await
        .expect("claim the item");
    // The operation, and the sleeps of a call that loses every attempt.
    let rows = [("update", 40), ("put", 20), ("delete", 20)];
    let mut seen = Vec::new();
    for (op, _) in rows {
        test_hooks::record_update_item_sleeps(&key_info.account_id);
        let result = match op {
            "update" => update_hot(&isolated, &account, &key()).await.map(|_| ()),
            "put" => engine
                .put_item(key_info, key(), false, None, &maps, None)
                .await
                .map(|_| ()),
            _ => engine
                .delete_item(key_info, &key(), false, None, &maps, None)
                .await
                .map(|_| ()),
        };
        let windows = test_hooks::take_update_item_sleeps(&key_info.account_id);
        assert!(
            matches!(result, Err(StorageError::TransactionConflict(_))),
            "{op}: {result:?}"
        );
        seen.push((op, windows));
    }
    let expected: Vec<_> = rows
        .iter()
        .map(|&(op, sleeps)| (op, expected_windows()[..sleeps].to_vec()))
        .collect();
    assert_eq!(
        seen, expected,
        "the sleeps of a call that loses every attempt"
    );
}

/// The input of a table with a sort key when `sort_key` is set, and the key
/// of its item `hot`.
fn claim_table(sort_key: bool) -> (CreateTableInput, Item) {
    let mut input = table_input("ClaimTable");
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
    (input, key)
}

/// `key` with `n` set to `round`.
fn item_at(key: &Item, round: usize) -> Item {
    let mut item = key.clone();
    item.insert("n".to_string(), AttributeValue::N(round.to_string()));
    item
}

/// A put or update on a TTL table whose caller gives up between its batch and
/// its release, as a client that closes the connection does, leaves the key
/// writable: the dropped request releases its claim in a task of its own
/// instead of holding the key until the claim expires.
#[tokio::test]
async fn a_write_dropped_before_its_release_leaves_the_key_writable() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    for (tag, sort_key) in [("uir7", false), ("uir8", true)] {
        let (input, key) = claim_table(sort_key);
        let (isolated, account) = table_fixture(tag, input, true).await;
        let engine = &isolated.engine;
        let key_info = &account.key_info;
        let maps = ExpressionMaps::default();
        // The update helper writes the key without a sort key.
        let updates: &[bool] = if sort_key { &[false] } else { &[false, true] };
        for (round, &update) in updates.iter().enumerate() {
            let label = format!("sort key {sort_key}, update {update}");
            let pause = test_hooks::pause_before_ttl_release(&key_info.account_id);
            let dropped = if update {
                tokio::select! {
                    _ = update_hot(&isolated, &account, &key) => false,
                    () = pause.reached() => true,
                }
            } else {
                let write =
                    engine.put_item(key_info, item_at(&key, round), false, None, &maps, None);
                tokio::select! {
                    _ = write => false,
                    () = pause.reached() => true,
                }
            };
            pause.release();
            assert!(
                dropped,
                "{label}: the write answered before its caller gave up"
            );
            let mut writable = None;
            for _ in 0..20 {
                let stored = engine.get_item(key_info, &key).await.expect("get_item");
                match engine
                    .acquire_ttl_mutation_claim(key_info, &key, stored.as_ref())
                    .await
                {
                    Ok(claim) => {
                        writable = Some(claim);
                        break;
                    }
                    Err(StorageError::TransactionConflict(_)) => {
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                    Err(error) => panic!("{label}: claim: {error:?}"),
                }
            }
            let claim = writable
                .unwrap_or_else(|| panic!("{label}: the key is held 2 s after the caller gave up"));
            engine
                .release_ttl_mutation_claim(key_info, &key, claim)
                .await;
        }
    }
}

/// After a PutItem on a TTL table, the next writer's claim on the item is
/// seen by the writer after it, with the application clock 50 ms ahead of the
/// coordinator's, on a table with a sort key and on one without (#1541). Both
/// branches of `put_item_impl` pin their batch's timestamp, and the batch
/// used to clear the claim at it, as the UpdateItem test below describes.
#[tokio::test]
async fn a_claim_taken_after_a_put_on_a_ttl_table_is_seen_by_the_next_claim() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    for (tag, sort_key) in [("uir5", false), ("uir6", true)] {
        let (input, key) = claim_table(sort_key);
        let (isolated, account) = table_fixture(tag, input, true).await;
        let engine = &isolated.engine;
        let key_info = &account.key_info;
        test_hooks::lead_update_item_timestamps(&key_info.account_id, 50_000);
        for round in 0..20 {
            let item = item_at(&key, round);
            engine
                .put_item(
                    key_info,
                    item.clone(),
                    false,
                    None,
                    &ExpressionMaps::default(),
                    None,
                )
                .await
                .expect("put_item");
            let first = engine
                .acquire_ttl_mutation_claim(key_info, &key, Some(&item))
                .await
                .expect("the first claim after the put applies");
            let second = engine
                .acquire_ttl_mutation_claim(key_info, &key, Some(&item))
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
                "sort key {sort_key}, round {round}: a second claim applied on the image a put \
                 had just written, so the first claim was hidden"
            );
        }
        test_hooks::clear_update_item_losses(&key_info.account_id);
    }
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
    test_hooks::lead_update_item_timestamps(&key_info.account_id, 50_000);

    for round in 0..50 {
        let (_, written) = update_hot(&isolated, &account, &key())
            .await
            .expect("update_item");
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

/// What writes the item before the delete.
#[derive(Clone, Copy, Debug)]
enum Writer {
    PutItem,
    UpdateItem,
    TransactWriteItems,
}

/// A TransactWriteItems Put of `item`.
fn transaction_put<'a>(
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

/// The `DeleteClaim` table, with the sort key `sk` when `sort_key` is set,
/// and the key of the item `hot` (sort key `s`) on it.
fn delete_table(sort_key: bool) -> (CreateTableInput, Item) {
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
    (input, key)
}

/// One `#[tokio::test]` per row of a data table, named by the row, so a
/// failing row hides no other.
macro_rules! cases {
    ($run:path { $($name:ident($($arg:expr),+);)* }) => {$(
        #[tokio::test]
        async fn $name() {
            $run($($arg),+).await;
        }
    )*};
}

/// After a DeleteItem on a TTL table, with the application clock 50 ms ahead
/// of the Cassandra coordinator's or 50 ms behind it, the next claim on the
/// key is seen by the claim after it and the key holds no row, and a
/// TransactWriteItems Put of the key is stored (#1585).
///
/// The claimed delete used to remove the row with a tombstone at the pinned
/// application clock. It covered the claim columns, so a claim whose Paxos
/// ballot fell at or below it applied but stayed hidden. The delete now
/// leaves the claim columns to the release and removes the item's cells at
/// the later of their write time and the pinned time. With a leading clock
/// that time is ahead of the coordinator's, and a transaction committed
/// right after the release stayed hidden until the delete waited that out.
/// With a trailing clock the pinned time is below the item's cells, which a
/// delete at the pinned time alone left in place. Each table shape also runs
/// with items that TransactWriteItems wrote, whose row marker cell deletes
/// leave. The hook leads or lags the delete, the UpdateItem and the
/// transaction's start time, as a host whose clock is off would, and not
/// PutItem.
async fn delete_then_claims_or_transaction(
    tag: &str,
    sort_key: bool,
    writer: Writer,
    then_transaction: bool,
    lead_micros: i64,
) {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (input, key) = delete_table(sort_key);
    let (isolated, account) = table_fixture(tag, input, true).await;
    let engine = &isolated.engine;
    let key_info = &account.key_info;
    let row_query = format!(
        "SELECT pk FROM {}.items_{} WHERE pk = 'hot'{}",
        account.keyspace,
        key_info.table_id.replace('-', "_"),
        if sort_key { " AND sk_s = 's'" } else { "" }
    );
    let maps = ExpressionMaps::default();
    test_hooks::lead_update_item_timestamps(&key_info.account_id, lead_micros);

    for round in 0..20 {
        let label = format!(
            "sort key {sort_key}, written by {writer:?}, then a transaction \
             {then_transaction}, lead {lead_micros} us, round {round}"
        );
        // A PutItem, which the hook does not lead, written within the lead
        // of the last round's delete would land below its tombstones, so
        // each round starts after the lead.
        tokio::time::sleep(std::time::Duration::from_millis(60)).await;
        match writer {
            Writer::PutItem => engine
                .put_item(key_info, key.clone(), false, None, &maps, None)
                .await
                .map(drop),
            Writer::UpdateItem => update_hot(&isolated, &account, &key).await.map(drop),
            Writer::TransactWriteItems => engine
                .transact_write_items(&transaction_put(key_info, &key, &maps), None)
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
                .transact_write_items(&transaction_put(key_info, &item, &maps), None)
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

mod a_delete_on_a_ttl_table_hides_no_later_claim_or_transaction {
    use super::Writer::{PutItem, TransactWriteItems, UpdateItem};

    // (tag, the table has a sort key, what writes the item, a
    // TransactWriteItems Put follows the delete instead of two claims, the
    // hook's lead in microseconds)
    cases!(super::delete_then_claims_or_transaction {
        no_sort_key_put_then_claims("uir50", false, PutItem, false, 50_000);
        no_sort_key_transaction_then_claims("uir51", false, TransactWriteItems, false, 50_000);
        sort_key_put_then_claims("uir52", true, PutItem, false, 50_000);
        sort_key_transaction_then_claims("uir53", true, TransactWriteItems, false, 50_000);
        no_sort_key_put_then_transaction("uir54", false, PutItem, true, 50_000);
        no_sort_key_update_then_transaction("uir55", false, UpdateItem, true, 50_000);
        sort_key_put_then_transaction("uir56", true, PutItem, true, 50_000);
        no_sort_key_clock_behind_put_then_claims("uir57", false, PutItem, false, -50_000);
        sort_key_clock_behind_put_then_claims("uir58", true, PutItem, false, -50_000);
    });
}

/// A claimed write on a TTL table that stalls past its claim, against a
/// DeleteItem of the same key (#1585). The test takes the stalled request's
/// claim away, as its expiry would, and runs the other request in the gap.
/// A put that resumes after the delete writes at the time it pinned before
/// the delete claimed, so the delete's tombstones must cover it. A delete
/// that resumes after a put finds its claim gone and starts over from a
/// fresh read, so it answers the put's item. The key holds no item after
/// both.
async fn a_write_that_stalls_past_its_claim_meets_a_delete(
    tag: &str,
    sort_key: bool,
    delete_stalls: bool,
) {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (input, key) = delete_table(sort_key);
    let (isolated, account) = table_fixture(tag, input, true).await;
    let engine = &isolated.engine;
    let key_info = &account.key_info;
    let maps = ExpressionMaps::default();
    let label = format!("sort key {sort_key}, the delete stalls {delete_stalls}");
    let version = |v: &str| {
        let mut item = key.clone();
        item.insert("v".to_string(), AttributeValue::S(v.to_string()));
        item
    };
    let (old, new) = (version("0"), version("1"));
    engine
        .put_item(key_info, old.clone(), false, None, &maps, None)
        .await
        .unwrap_or_else(|e| panic!("{label}: the first PutItem: {e:?}"));
    // A Paxos write, as the expiry of the claim leaves the row to the next
    // claim.
    let expire = format!(
        "UPDATE {}.items_{} SET prepared_txn_id = null, prepared_txn_timestamp = null \
         WHERE pk = 'hot'{} IF EXISTS",
        account.keyspace,
        key_info.table_id.replace('-', "_"),
        if sort_key { " AND sk_s = 's'" } else { "" }
    );

    let pause = test_hooks::pause_after_ttl_claim(&key_info.account_id);
    let put = engine.put_item(key_info, new.clone(), false, None, &maps, None);
    let delete = engine.delete_item(key_info, &key, true, None, &maps, None);
    let (stalled, other) = if delete_stalls {
        (delete, put)
    } else {
        (put, delete)
    };
    let (stalled, other) = tokio::join!(stalled, async {
        pause.reached().await;
        engine
            .session_arc()
            .query(expire.as_str())
            .await
            .expect("take the claim away");
        let other = other.await;
        pause.release();
        other
    });
    let (put, deleted) = if delete_stalls {
        (other, stalled)
    } else {
        (stalled, other)
    };

    put.unwrap_or_else(|e| panic!("{label}: PutItem: {e:?}"));
    let deleted = deleted.unwrap_or_else(|e| panic!("{label}: DeleteItem: {e:?}"));
    assert_eq!(
        deleted,
        Some(if delete_stalls { new } else { old }),
        "{label}: the item the delete answered"
    );
    let stored = engine
        .get_item(key_info, &key)
        .await
        .unwrap_or_else(|e| panic!("{label}: GetItem: {e:?}"));
    assert_eq!(stored, None, "{label}: the item after both requests");
}

mod a_write_that_stalls_past_its_claim_meets_a_delete {
    // (tag, the table has a sort key, the delete stalls instead of the put)
    cases!(super::a_write_that_stalls_past_its_claim_meets_a_delete {
        no_sort_key_put_stalls("uir60", false, false);
        sort_key_put_stalls("uir61", true, false);
        no_sort_key_delete_stalls("uir62", false, true);
        sort_key_delete_stalls("uir63", true, true);
    });
}

/// A DeleteItem on a TTL table whose caller gives up still releases its
/// claim (#1632). The caller gives up while the delete waits out its
/// tombstones, or at the pause right after the delete's claim, before its
/// batch. The hook leads the UpdateItem that writes the item and the delete
/// 200 ms, so the delete waits about 200 ms after its batch, and the caller
/// in the wait gives up after 100 ms. 300 ms later the key holds the item
/// only when the caller gave up before the batch, and a claim on the key
/// must apply.
async fn a_delete_whose_caller_gives_up_releases_its_claim(
    tag: &str,
    sort_key: bool,
    after_claim: bool,
) {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let (input, key) = delete_table(sort_key);
    let (isolated, account) = table_fixture(tag, input, true).await;
    let engine = &isolated.engine;
    let key_info = &account.key_info;
    let maps = ExpressionMaps::default();
    test_hooks::lead_update_item_timestamps(&key_info.account_id, 200_000);

    for round in 0..5 {
        let label = format!("sort key {sort_key}, after the claim {after_claim}, round {round}");
        update_hot(&isolated, &account, &key)
            .await
            .unwrap_or_else(|e| panic!("{label}: UpdateItem: {e:?}"));
        let delete = engine.delete_item(key_info, &key, false, None, &maps, None);
        let gave_up = if after_claim {
            let pause = test_hooks::pause_after_ttl_claim(&key_info.account_id);
            let gave_up = tokio::select! {
                _ = delete => false,
                () = pause.reached() => true,
            };
            pause.release();
            gave_up
        } else {
            tokio::time::timeout(std::time::Duration::from_millis(100), delete)
                .await
                .is_err()
        };
        assert!(
            gave_up,
            "{label}: the delete answered before its caller gave up"
        );
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let stored = engine
            .get_item(key_info, &key)
            .await
            .unwrap_or_else(|e| panic!("{label}: GetItem: {e:?}"));
        assert_eq!(stored.is_some(), after_claim, "{label}: the item is stored");
        let claim = engine
            .acquire_ttl_mutation_claim(key_info, &key, stored.as_ref())
            .await
            .unwrap_or_else(|e| panic!("{label}: the key is held after the caller gave up: {e:?}"));
        engine
            .release_ttl_mutation_claim(key_info, &key, claim)
            .await;
    }
    test_hooks::clear_update_item_losses(&key_info.account_id);
}

mod a_delete_whose_caller_gives_up_releases_its_claim {
    // (tag, the table has a sort key, the caller gives up at the pause after
    // the claim instead of in the wait)
    cases!(super::a_delete_whose_caller_gives_up_releases_its_claim {
        no_sort_key_in_the_wait("uir70", false, false);
        sort_key_in_the_wait("uir71", true, false);
        no_sort_key_after_the_claim("uir72", false, true);
        sort_key_after_the_claim("uir73", true, true);
    });
}
