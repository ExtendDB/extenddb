// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A claimed write on a TTL table stores the item's cells at the mutation
//! timestamp it pins from its host clock, not through Paxos. These tests
//! check a large delete of an item written from a host whose clock leads the
//! nodes', and a claimed write whose request is dropped while its batch is in
//! flight.

use std::time::Duration;

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{AttributeValue, Item, ProjectionType, TableKeyInfo};
use extenddb_storage::DataEngine;
use extenddb_storage::ReadOptions;
use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::data::write_batches::fault::{
    land_next_batch_after, with_host_clock_behind,
};
use extenddb_storage_cassandra::test_hooks::{
    clear_update_item_losses, lead_update_item_timestamps,
};

use crate::helpers::setup_engine;
use crate::large_item_fence_race::{key_of, keyspace, within_deadline};
use crate::large_item_support::{
    Shape, assert_deleted, create, future_expiry, query_index, s, sized_item, stream_capture,
};

/// `lead` in microseconds, as the lead hook takes it.
fn micros(lead: Duration) -> i64 {
    i64::try_from(lead.as_micros()).unwrap()
}

/// A TTL table with a synchronous GSI on `g`, an LSI that projects every
/// attribute and a stream.
fn ttl_table() -> Shape {
    Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: true,
    }
}

async fn put(engine: &CassandraEngine, key_info: &TableKeyInfo, shape: Shape, item: &Item) {
    engine
        .put_item(
            key_info,
            item.clone(),
            false,
            None,
            &ExpressionMaps::default(),
            stream_capture(shape).as_ref(),
        )
        .await
        .unwrap();
}

/// Put a 100,000-byte item from a host whose clock leads the nodes' by
/// `lead`, then delete it at once, from that host when `same_host`, else from
/// a host that agrees with the nodes. The delete returns the item, and the
/// item is gone from the table and both indexes with one REMOVE record.
async fn a_delete_of_an_item_written_ahead(name: &str, lead: Duration, same_host: bool) {
    let shape = ttl_table();
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let expiry = future_expiry();
    let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), Some(&expiry));
    lead_update_item_timestamps(&key_info.account_id, micros(lead));
    put(&engine, &key_info, shape, &item).await;
    clear_update_item_losses(&key_info.account_id);
    let behind = if same_host {
        -i64::try_from(lead.as_micros()).unwrap()
    } else {
        0
    };
    let deleted = with_host_clock_behind(
        behind,
        engine.delete_item(
            &key_info,
            &key_of(&item),
            true,
            None,
            &ExpressionMaps::default(),
            stream_capture(shape).as_ref(),
        ),
    )
    .await
    .unwrap();
    assert!(
        deleted.as_ref() == Some(&item),
        "the delete returns the item"
    );
    let insert = ("Insert", Some(&item), None);
    let remove = ("Remove", None, Some(&item));
    assert_deleted(&engine, &key_info, shape, &item, &[insert, remove]).await;
}

#[tokio::test]
async fn test_a_large_delete_of_an_item_written_50_ms_ahead_deletes_it() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_of_an_item_written_50_ms_ahead_deletes_it",
        a_delete_of_an_item_written_ahead("LargeAhead50", Duration::from_millis(50), false),
    )
    .await;
}

#[tokio::test]
async fn test_a_large_delete_of_an_item_written_5_s_ahead_deletes_it() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_of_an_item_written_5_s_ahead_deletes_it",
        a_delete_of_an_item_written_ahead("LargeAhead5s", Duration::from_secs(5), false),
    )
    .await;
}

#[tokio::test]
async fn test_a_large_delete_from_the_host_ahead_deletes_its_item() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_from_the_host_ahead_deletes_its_item",
        a_delete_of_an_item_written_ahead("LargeAheadSame", Duration::from_secs(5), true),
    )
    .await;
}

fn small(g: &str, n: &str, hash_only: bool) -> Item {
    let mut item = sized_item("p1", 1_000, Some(g), Some("l1"), None);
    item.insert("n".to_owned(), s(n));
    if hash_only {
        item.remove("sk");
    }
    item
}

/// The first write of a claimed write's key, dropped while its batch is in
/// flight (the batch lands 1.5 s later): a PutItem of `g = b`, or an
/// UpdateItem `SET g = :b` when `update`.
async fn dropped_write(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    update: bool,
    hash_only: bool,
) {
    let maps = {
        let mut maps = ExpressionMaps::default();
        maps.values.insert(":b".to_owned(), s("b"));
        maps
    };
    let first = small("b", "1", hash_only);
    let set_g = [extenddb_core::expression::UpdateAction::Set {
        path: vec![extenddb_core::expression::PathElement::Attribute(
            "g".to_owned(),
        )],
        value: extenddb_core::expression::Expr::Placeholder(":b".to_owned()),
    }];
    let write = async {
        if update {
            engine
                .update_item(
                    key_info,
                    &key_of_any(&first),
                    &set_g,
                    false,
                    false,
                    None,
                    &maps,
                    None,
                )
                .await
                .map(drop)
        } else {
            engine
                .put_item(key_info, first.clone(), false, None, &maps, None)
                .await
                .map(drop)
        }
    };
    let dropped = tokio::time::timeout(Duration::from_millis(300), write).await;
    assert!(dropped.is_err(), "the first write is dropped in flight");
}

/// The key attributes of `item`, with or without a sort key.
fn key_of_any(item: &Item) -> Item {
    ["pk", "sk"]
        .iter()
        .filter_map(|name| {
            item.get(*name)
                .map(|value| ((*name).to_owned(), value.clone()))
        })
        .collect()
}

/// A claimed write whose request is dropped while its batch is in flight
/// (the batch lands 1.5 s later), then at once a PutItem of the key. The key
/// stays claimed until the late batch lands, so the second put does not land
/// first: whatever the key ends up holding, its GSI rows match it. Run for a
/// PutItem on a table with a sort key and on one keyed by `pk` alone, and for
/// an UpdateItem.
async fn a_write_dropped_in_flight(name: &str, update: bool, hash_only: bool) {
    let shape = Shape {
        lsi: None,
        stream: false,
        ..ttl_table()
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = if hash_only {
        crate::large_item_support::create_hash_only(&engine, name, shape).await
    } else {
        create(&engine, name, shape).await
    };
    put(&engine, &key_info, shape, &small("a", "0", hash_only)).await;
    land_next_batch_after(&keyspace(&key_info), 1_500);
    dropped_write(&engine, &key_info, update, hash_only).await;
    let second = engine
        .put_item(
            &key_info,
            small("a", "2", hash_only),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await;
    assert!(
        matches!(second, Ok(_) | Err(StorageError::TransactionConflict(_))),
        "the second put: {second:?}"
    );
    tokio::time::sleep(Duration::from_secs(3)).await;
    let stored = engine
        .get_item(
            &key_info,
            &key_of_any(&small("a", "0", hash_only)),
            ReadOptions::default(),
        )
        .await
        .unwrap();
    let g = stored.as_ref().and_then(|item| match item.get("g") {
        Some(AttributeValue::S(g)) => Some(g.clone()),
        _ => None,
    });
    for value in ["a", "b"] {
        let rows = query_index(&engine, &key_info, "gsi1", "g", value).await;
        let want = usize::from(g.as_deref() == Some(value));
        assert_eq!(
            rows.len(),
            want,
            "gsi1 rows for g = {value} when the item holds g = {g:?}"
        );
    }
}

#[tokio::test]
async fn test_a_claimed_write_dropped_with_its_batch_in_flight_keeps_the_index_consistent() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_claimed_write_dropped_with_its_batch_in_flight_keeps_the_index_consistent",
        a_write_dropped_in_flight("ClaimedInFlight", false, false),
    )
    .await;
}

#[tokio::test]
async fn test_a_claimed_put_on_a_hash_key_table_dropped_in_flight_keeps_the_index_consistent() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_claimed_put_on_a_hash_key_table_dropped_in_flight_keeps_the_index_consistent",
        a_write_dropped_in_flight("ClaimedInFlightHash", false, true),
    )
    .await;
}

#[tokio::test]
async fn test_a_claimed_update_dropped_with_its_batch_in_flight_keeps_the_index_consistent() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_claimed_update_dropped_with_its_batch_in_flight_keeps_the_index_consistent",
        a_write_dropped_in_flight("ClaimedInFlightUpdate", true, false),
    )
    .await;
}

/// A 100,000-byte item written from a host 5 s ahead of the nodes, then
/// deleted. The delete's first batch carries the item's cells' write time and
/// its row's delete the claim's write time, so the next claim on the key is
/// seen: a second claim taken right after the first answers
/// TransactionConflict. A row's delete at the cells' write time would hide the
/// first claim, and both would apply.
async fn the_next_claims_after_a_delete_of_an_item_written_ahead(name: &str) {
    let shape = ttl_table();
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let expiry = future_expiry();
    let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), Some(&expiry));
    lead_update_item_timestamps(&key_info.account_id, micros(Duration::from_secs(5)));
    put(&engine, &key_info, shape, &item).await;
    clear_update_item_losses(&key_info.account_id);
    engine
        .delete_item(
            &key_info,
            &key_of(&item),
            false,
            None,
            &ExpressionMaps::default(),
            stream_capture(shape).as_ref(),
        )
        .await
        .unwrap();
    let key = key_of(&item);
    let first = engine
        .acquire_ttl_mutation_claim(&key_info, &key, None)
        .await
        .expect("the first claim after the delete applies");
    let second = engine
        .acquire_ttl_mutation_claim(&key_info, &key, None)
        .await;
    let held = matches!(second, Err(StorageError::TransactionConflict(_)));
    engine
        .release_ttl_mutation_claim(&key_info, &key, first)
        .await;
    if let Ok(claim) = second {
        engine
            .release_ttl_mutation_claim(&key_info, &key, claim)
            .await;
    }
    assert!(
        held,
        "a second claim applied right after the first, so the delete hid the first claim"
    );
}

#[tokio::test]
async fn test_the_next_claim_after_a_large_delete_of_an_item_written_ahead_is_seen() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_the_next_claim_after_a_large_delete_of_an_item_written_ahead_is_seen",
        the_next_claims_after_a_delete_of_an_item_written_ahead("LargeAheadClaims"),
    )
    .await;
}
