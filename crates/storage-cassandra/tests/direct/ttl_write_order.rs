// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The order of a single-item write and a TransactWriteItems write of one key
//! on a TTL table, with the application host's clock ahead of or behind the
//! Cassandra coordinator's (#1832, #1633, #1585).
//!
//! A put, update or delete on a TTL table writes the item's cells in a logged
//! batch after it takes the row's claim. A transaction writes them through
//! Paxos, which stamps them with the coordinator's ballot. When the batch
//! carried a timestamp from the application host's clock, a write that came
//! second could carry the lower timestamp and lose: the later write answered
//! 200 and a read returned the earlier one. The hook shifts every clock
//! reading of the host, the transactions' included, by 50 ms each way: one
//! host whose clock leads or trails the coordinator's. Each round sends one
//! write, then the other as soon as the first answers, then reads the item,
//! and the read must return what the second write left. The GSI tests are in
//! `ttl_write_order_gsi`.

use crate::helpers::{isolated_account, isolated_engine};
use extenddb_core::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, CreateTableInput, Item, KeySchemaElement, KeyType,
    ReturnValuesOnConditionCheckFailure, ScalarAttributeType, TableKeyInfo,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine as _, MetadataEngine as _, TransactWriteOp};
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::test_hooks;

/// The rounds of each case. With the clocks shifted by the test hooks, a
/// case that loses its write loses it in every round, so one round is enough.
pub(crate) const ROUNDS: usize = 1;

/// The tests of `ttl_write_order`, `ttl_write_order_gsi`, `ttl_claim_read`
/// and `ttl_delete_queue` hold this lock, so the node serves one of them at
/// a time beside the rest of the suite.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Wait until no other test of the TTL write order modules runs.
pub(crate) async fn one_at_a_time() -> tokio::sync::MutexGuard<'static, ()> {
    ONE_AT_A_TIME.lock().await
}

/// The shift of the host's clock reading, in microseconds, each way.
pub(crate) const SHIFT_MICROS: i64 = 50_000;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Write {
    Put,
    Update,
    Delete,
    TransactPut,
    TransactUpdate,
    TransactDelete,
}

impl Write {
    fn deletes(self) -> bool {
        matches!(self, Write::Delete | Write::TransactDelete)
    }
}

pub(crate) fn table_input(sort_key: bool) -> CreateTableInput {
    let mut key_schema = vec![KeySchemaElement {
        attribute_name: "id".to_string(),
        key_type: KeyType::Hash,
    }];
    let mut attribute_definitions = vec![AttributeDefinition {
        attribute_name: "id".to_string(),
        attribute_type: ScalarAttributeType::S,
    }];
    if sort_key {
        key_schema.push(KeySchemaElement {
            attribute_name: "sk".to_string(),
            key_type: KeyType::Range,
        });
        attribute_definitions.push(AttributeDefinition {
            attribute_name: "sk".to_string(),
            attribute_type: ScalarAttributeType::S,
        });
    }
    CreateTableInput {
        table_name: "WriteOrder".to_string(),
        key_schema,
        attribute_definitions,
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

pub(crate) fn key_of(id: &str, sort_key: bool) -> Item {
    let mut key = Item::new();
    key.insert("id".to_string(), AttributeValue::S(id.to_string()));
    if sort_key {
        key.insert("sk".to_string(), AttributeValue::S("s".to_string()));
    }
    key
}

pub(crate) fn item_with(key: &Item, v: &str) -> Item {
    let mut item = key.clone();
    item.insert("v".to_string(), AttributeValue::S(v.to_string()));
    item
}

pub(crate) async fn enable_ttl(engine: &CassandraEngine, key_info: &TableKeyInfo) {
    let (account_id, table_name) = (&key_info.account_id, &key_info.table_name);
    for _ in 0..50 {
        engine.process_control_plane_transitions().await.unwrap();
        match engine
            .update_ttl(account_id, table_name, "expires_at", true)
            .await
        {
            Ok(_) => {
                engine
                    .create_ttl_index(account_id, table_name, "expires_at")
                    .await
                    .unwrap();
                return;
            }
            Err(StorageError::TableNotActive(_)) => {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            Err(e) => panic!("update_ttl: {e:?}"),
        }
    }
    panic!("the table did not become ACTIVE");
}

/// Send `write` of `key`, setting `v` to `v` where it writes.
pub(crate) async fn send(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    key: &Item,
    write: Write,
    v: &str,
) -> Result<(), StorageError> {
    let maps = ExpressionMaps::default();
    let actions = vec![UpdateAction::Set {
        path: vec![PathElement::Attribute("v".to_string())],
        value: Expr::Placeholder(":v".to_string()),
    }];
    let mut values = std::collections::HashMap::new();
    values.insert(":v".to_string(), AttributeValue::S(v.to_string()));
    let update_maps = ExpressionMaps::new(std::collections::HashMap::new(), values);
    let item = item_with(key, v);
    let none = ReturnValuesOnConditionCheckFailure::None;
    let op = match write {
        Write::Put => {
            return engine
                .put_item(key_info, item, false, None, &maps, None)
                .await
                .map(drop);
        }
        Write::Update => {
            return engine
                .update_item(
                    key_info,
                    key,
                    &actions,
                    false,
                    false,
                    None,
                    &update_maps,
                    None,
                )
                .await
                .map(drop);
        }
        Write::Delete => {
            return engine
                .delete_item(key_info, key, false, None, &maps, None)
                .await
                .map(drop);
        }
        Write::TransactPut => TransactWriteOp::Put {
            key_info,
            item: &item,
            condition: None,
            maps: &maps,
            return_values_on_ccf: none,
            stream: None,
        },
        Write::TransactUpdate => TransactWriteOp::Update {
            key_info,
            key,
            actions: &actions,
            condition: None,
            maps: &update_maps,
            return_values_on_ccf: none,
            stream: None,
        },
        Write::TransactDelete => TransactWriteOp::Delete {
            key_info,
            key,
            condition: None,
            maps: &maps,
            return_values_on_ccf: none,
            stream: None,
        },
    };
    engine.transact_write_items(&[op], None).await.map(drop)
}

/// Run every case of `pairs` at each of `shifts`, `rounds` times, on a table
/// with and without a sort key, TTL on or off, and return the cases whose
/// read did not show the second write, with the first round that failed.
async fn failed_cases(
    tag: &str,
    ttl: bool,
    pairs: &[(Write, Write)],
    shifts: &[i64],
    rounds: usize,
) -> Vec<String> {
    let mut failed = Vec::new();
    // One engine, so one catalog keyspace, for both table shapes.
    let isolated = isolated_engine(tag).await;
    for sort_key in [false, true] {
        let account = isolated_account(&isolated, table_input(sort_key)).await;
        let engine = &isolated.engine;
        let key_info = &account.key_info;
        if ttl {
            enable_ttl(engine, key_info).await;
        }
        for &shift in shifts {
            test_hooks::lead_update_item_timestamps(&key_info.account_id, shift);
            for &(first, second) in pairs {
                let label = format!(
                    "ttl {ttl}, sort key {sort_key}, shift {shift}, {first:?} then {second:?}"
                );
                for round in 0..rounds {
                    let key = key_of(&format!("{first:?}-{second:?}-{shift}-{round}"), sort_key);
                    send(engine, key_info, &key, Write::Put, "seed")
                        .await
                        .unwrap_or_else(|e| panic!("{label}, round {round}: seed: {e:?}"));
                    let sent = match send(engine, key_info, &key, first, "first").await {
                        Ok(()) => send(engine, key_info, &key, second, "second").await,
                        Err(e) => Err(e),
                    };
                    if let Err(e) = sent {
                        failed.push(format!("{label}: round {round} answered {e:?}"));
                        break;
                    }
                    let stored = engine.get_item(key_info, &key).await.expect("get_item");
                    let expected = (!second.deletes()).then(|| item_with(&key, "second"));
                    if stored != expected {
                        failed.push(format!(
                            "{label}: round {round} read {stored:?}, expected {expected:?}"
                        ));
                        break;
                    }
                }
            }
        }
        test_hooks::clear_update_item_losses(&key_info.account_id);
    }
    isolated.drop_keyspaces_now().await;
    failed
}

const SINGLE: [Write; 3] = [Write::Put, Write::Update, Write::Delete];
const BOTH_SHIFTS: [i64; 2] = [SHIFT_MICROS, -SHIFT_MICROS];
const TRANSACT: [Write; 3] = [
    Write::TransactPut,
    Write::TransactUpdate,
    Write::TransactDelete,
];

/// A TransactWriteItems Put, Update or Delete of a key sent right after a
/// PutItem, UpdateItem or DeleteItem of it is the write a read returns.
#[tokio::test]
async fn a_transaction_after_a_single_item_write_is_the_write_a_read_returns() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let _one_at_a_time = crate::ttl_write_order::one_at_a_time().await;
    let pairs: Vec<_> = SINGLE
        .iter()
        .flat_map(|&a| TRANSACT.iter().map(move |&b| (a, b)))
        .collect();
    let failed = failed_cases("two1", true, &pairs, &BOTH_SHIFTS, ROUNDS).await;
    assert!(
        failed.is_empty(),
        "{} cases failed:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A PutItem, UpdateItem or DeleteItem of a key sent right after a
/// TransactWriteItems Put, Update or Delete of it is the write a read
/// returns.
#[tokio::test]
async fn a_single_item_write_after_a_transaction_is_the_write_a_read_returns() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let _one_at_a_time = crate::ttl_write_order::one_at_a_time().await;
    let pairs: Vec<_> = TRANSACT
        .iter()
        .flat_map(|&a| SINGLE.iter().map(move |&b| (a, b)))
        .collect();
    let failed = failed_cases("two2", true, &pairs, &BOTH_SHIFTS, ROUNDS).await;
    assert!(
        failed.is_empty(),
        "{} cases failed:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// Two single-item writes of a key keep their order whatever the host's
/// clock does, on a TTL table and on a table without TTL, and a transaction
/// and a single-item write keep theirs on a table without TTL.
#[tokio::test]
async fn single_item_writes_keep_their_order_under_a_shifted_clock() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let _one_at_a_time = crate::ttl_write_order::one_at_a_time().await;
    let single: Vec<_> = SINGLE
        .iter()
        .flat_map(|&a| SINGLE.iter().map(move |&b| (a, b)))
        .collect();
    let mut failed = failed_cases("two3", true, &single, &BOTH_SHIFTS, ROUNDS).await;
    let mixed: Vec<_> = SINGLE
        .iter()
        .flat_map(|&a| TRANSACT.iter().flat_map(move |&b| [(a, b), (b, a)]))
        .chain(single.iter().copied())
        .collect();
    failed.extend(failed_cases("two4", false, &mixed, &BOTH_SHIFTS, ROUNDS).await);
    assert!(
        failed.is_empty(),
        "{} cases failed:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// A PutItem, UpdateItem or TransactWriteItems Put or Update sent right after
/// a DeleteItem of the key is the write a read returns, with the host's clock
/// 1.5 s ahead of the coordinator's. A claimed delete that stamped its
/// tombstones with the host's clock waited at most 1 s for the coordinator's
/// clock to pass them; past that, the next write's claim ballot fell below
/// them, and the write answered 200 and was lost.
#[tokio::test]
async fn a_write_after_a_delete_is_the_write_a_read_returns_past_a_1_s_lead() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let _one_at_a_time = crate::ttl_write_order::one_at_a_time().await;
    let pairs = [
        (Write::Delete, Write::Put),
        (Write::Delete, Write::Update),
        (Write::Delete, Write::TransactPut),
        (Write::Delete, Write::TransactUpdate),
    ];
    let failed = failed_cases("two9", true, &pairs, &[1_500_000], ROUNDS).await;
    assert!(
        failed.is_empty(),
        "{} cases failed:\n{}",
        failed.len(),
        failed.join("\n")
    );
}
