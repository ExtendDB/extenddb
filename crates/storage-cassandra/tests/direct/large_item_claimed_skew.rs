// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A claimed DeleteItem on a TTL table deletes its base row's cells no lower
//! than their write times and the time it pins from its host clock, and
//! releases its claim once the nodes' clock has passed them, whatever the
//! item's size. These tests send a 1,000-byte item, which one batch deletes,
//! and a 100,000-byte item, past the batch budget, through the same requests
//! from hosts whose clocks lead or trail the nodes' (the lead hook), and
//! expect the same answer.

use std::time::Duration;

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{Item, ReturnValuesOnConditionCheckFailure, TableKeyInfo};
use extenddb_storage::{DataEngine, TransactWriteOp};
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::test_hooks::{
    clear_update_item_losses, lead_update_item_timestamps,
};

use crate::helpers::setup_engine;
use crate::large_item_fence_race::{keyspace, within_deadline};
use crate::large_item_support::{
    NO_INDEX, Shape, create, create_hash_only, future_expiry, s, sized_item, stream_capture,
};

/// One batch deletes the first; the second passes the batch budget.
const SIZES: [usize; 2] = [1_000, 100_000];

/// Rounds per case.
const ROUNDS: usize = 3;

/// A TTL table with a stream.
fn ttl_stream() -> Shape {
    Shape {
        stream: true,
        ttl: true,
        ..NO_INDEX
    }
}

/// What follows the delete.
#[derive(Clone, Copy, Debug)]
enum Then {
    PutItem,
    TransactWriteItems,
}

/// The host clock leads, in microseconds, of the write that stores the
/// item, the delete, and the request that follows it.
#[derive(Clone, Copy, Debug)]
struct Leads {
    write: i64,
    delete: i64,
    then: i64,
}

fn key(item: &Item, hash_only: bool) -> Item {
    let names: &[&str] = if hash_only { &["pk"] } else { &["pk", "sk"] };
    names
        .iter()
        .map(|name| ((*name).to_owned(), item[*name].clone()))
        .collect()
}

async fn table(
    engine: &CassandraEngine,
    name: &str,
    shape: Shape,
    hash_only: bool,
) -> (TableKeyInfo, crate::helpers::DropKeyspacesOnDrop) {
    if hash_only {
        create_hash_only(engine, name, shape).await
    } else {
        create(engine, name, shape).await
    }
}

/// Put an item of `size` bytes, delete it, then write the key again with
/// `then`, each from a host whose clock leads the nodes' by its lead.
/// Answers each round in which the delete did not return the item, or the
/// last write did not answer 200, or GetItem did not return it.
async fn after_a_delete(size: usize, hash_only: bool, leads: Leads, then: Then) -> Vec<String> {
    let shape = ttl_stream();
    let engine = setup_engine().await;
    let name = format!("ClaimedSkew{size}{}", if hash_only { "H" } else { "S" });
    let (key_info, _guard) = table(&engine, &name, shape, hash_only).await;
    let maps = ExpressionMaps::default();
    let capture = stream_capture(shape);
    let expiry = future_expiry();
    let account = key_info.account_id.clone();
    let mut failures = Vec::new();
    for round in 0..ROUNDS {
        let mut item = sized_item("p1", size, None, None, Some(&expiry));
        if hash_only {
            item.remove("sk");
        }
        let key = key(&item, hash_only);
        let mut next = item.clone();
        next.insert("n".to_owned(), s(&round.to_string()));
        // Each round starts once the last round's leads have passed.
        lead_update_item_timestamps(&account, 0);
        tokio::time::sleep(Duration::from_millis(60)).await;

        lead_update_item_timestamps(&account, leads.write);
        engine
            .put_item(
                &key_info,
                item.clone(),
                false,
                None,
                &maps,
                capture.as_ref(),
            )
            .await
            .unwrap();
        lead_update_item_timestamps(&account, leads.delete);
        let deleted = engine
            .delete_item(&key_info, &key, true, None, &maps, capture.as_ref())
            .await;
        if !matches!(&deleted, Ok(Some(_))) {
            failures.push(format!("round {round}: the delete answered {deleted:?}"));
            continue;
        }
        lead_update_item_timestamps(&account, leads.then);
        let written = match then {
            Then::PutItem => engine
                .put_item(
                    &key_info,
                    next.clone(),
                    false,
                    None,
                    &maps,
                    capture.as_ref(),
                )
                .await
                .map(drop),
            Then::TransactWriteItems => {
                let ops = [TransactWriteOp::Put {
                    key_info: &key_info,
                    item: &next,
                    condition: None,
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: capture.clone(),
                }];
                engine.transact_write_items(&ops, None).await.map(drop)
            }
        };
        let stored = engine.get_item(&key_info, &key).await.unwrap();
        if written.is_err() || stored.as_ref() != Some(&next) {
            failures.push(format!(
                "round {round}: {then:?} answered {written:?}, GetItem found {:?}",
                stored.map(|item| item.get("n").cloned())
            ));
        }
        let _ = engine
            .delete_item(&key_info, &key, false, None, &maps, capture.as_ref())
            .await;
    }
    clear_update_item_losses(&account);
    failures
}

/// Run `leads` and `then` at every size, with and without a sort key, and
/// fail with every round that lost the last write.
async fn the_last_write_is_kept(leads: Leads, then: Then) {
    let mut failures = Vec::new();
    for hash_only in [false, true] {
        for size in SIZES {
            for failure in after_a_delete(size, hash_only, leads, then).await {
                failures.push(format!(
                    "{size} bytes, hash key only {hash_only}: {failure}"
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{leads:?} then {then:?}: {failures:#?}"
    );
}

#[tokio::test]
async fn test_a_put_after_a_claimed_delete_from_a_host_20_ms_behind_is_kept() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let leads = Leads {
        write: -20_000,
        delete: -20_000,
        then: -20_000,
    };
    within_deadline(
        "test_a_put_after_a_claimed_delete_from_a_host_20_ms_behind_is_kept",
        the_last_write_is_kept(leads, Then::PutItem),
    )
    .await;
}

#[tokio::test]
async fn test_a_put_after_a_claimed_delete_from_a_host_50_ms_behind_is_kept() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let leads = Leads {
        write: -50_000,
        delete: -50_000,
        then: -50_000,
    };
    within_deadline(
        "test_a_put_after_a_claimed_delete_from_a_host_50_ms_behind_is_kept",
        the_last_write_is_kept(leads, Then::PutItem),
    )
    .await;
}

#[tokio::test]
async fn test_a_transaction_after_a_claimed_delete_from_a_host_50_ms_ahead_is_kept() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let leads = Leads {
        write: 50_000,
        delete: 50_000,
        then: 50_000,
    };
    within_deadline(
        "test_a_transaction_after_a_claimed_delete_from_a_host_50_ms_ahead_is_kept",
        the_last_write_is_kept(leads, Then::TransactWriteItems),
    )
    .await;
}

/// The delete alone runs on a host 50 ms ahead; the transaction runs right
/// after it on a host that agrees with the nodes.
#[tokio::test]
async fn test_a_transaction_right_after_a_claimed_delete_stamped_50_ms_ahead_applies() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let leads = Leads {
        write: 0,
        delete: 50_000,
        then: 0,
    };
    within_deadline(
        "test_a_transaction_right_after_a_claimed_delete_stamped_50_ms_ahead_applies",
        the_last_write_is_kept(leads, Then::TransactWriteItems),
    )
    .await;
}

/// The rows a CQL read of the base table finds for `p1`.
async fn rows_on_the_key(engine: &CassandraEngine, key_info: &TableKeyInfo) -> usize {
    let table = format!(
        "{}.items_{}",
        keyspace(key_info),
        key_info.table_id.replace('-', "_")
    );
    engine
        .session_arc()
        .query(format!("SELECT pk FROM {table} WHERE pk = 'p1'"))
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap_or_default()
        .len()
}

/// On a table keyed by `pk` alone, a claimed delete leaves no row on the key:
/// it deletes the `partition_max_delete_timestamp` column its own delete
/// wrote, at that column's write time, whatever the item's size or the
/// delete's host clock.
#[tokio::test]
async fn test_a_claimed_delete_on_a_hash_key_table_leaves_no_row() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_claimed_delete_on_a_hash_key_table_leaves_no_row",
        async {
            let shape = Shape {
                gsi: true,
                ..ttl_stream()
            };
            let mut left = Vec::new();
            for size in SIZES {
                for lead in [0, 50_000, -50_000] {
                    let engine = setup_engine().await;
                    let name = format!("ClaimedHashRow{size}x{}", lead / 1_000 + 100);
                    let (key_info, _guard) = create_hash_only(&engine, &name, shape).await;
                    let maps = ExpressionMaps::default();
                    let capture = stream_capture(shape);
                    let expiry = future_expiry();
                    let mut item = sized_item("p1", size, Some("g1"), None, Some(&expiry));
                    item.remove("sk");
                    engine
                        .put_item(
                            &key_info,
                            item.clone(),
                            false,
                            None,
                            &maps,
                            capture.as_ref(),
                        )
                        .await
                        .unwrap();
                    lead_update_item_timestamps(&key_info.account_id, lead);
                    let deleted = engine
                        .delete_item(
                            &key_info,
                            &key(&item, true),
                            true,
                            None,
                            &maps,
                            capture.as_ref(),
                        )
                        .await
                        .unwrap();
                    clear_update_item_losses(&key_info.account_id);
                    assert!(
                        deleted.is_some(),
                        "{size} bytes, lead {lead} us: the delete"
                    );
                    let rows = rows_on_the_key(&engine, &key_info).await;
                    if rows != 0 {
                        left.push(format!("{size} bytes, lead {lead} us: {rows} rows"));
                    }
                }
            }
            assert!(
                left.is_empty(),
                "the delete left a row on the key: {left:?}"
            );
        },
    )
    .await;
}
