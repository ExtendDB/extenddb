// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The index rows of a synchronous GSI on a TTL table when single-item
//! writes and TransactWriteItems writes of one key alternate under a shifted
//! clock (#1832).
//!
//! A transaction's commit stamps its index rows with a version it derives
//! from the row's stored version and its host's clock. A claimed PutItem or
//! UpdateItem stamps its index rows with its version too, and a claimed
//! DeleteItem its index tombstones with the host clock reading it pins after
//! its claim, as on main.

use crate::helpers::{IsolatedAccount, IsolatedEngine, isolated_engine, isolated_gsi_account};
use crate::ttl_write_order::{ROUNDS, SHIFT_MICROS, Write, enable_ttl, key_of};
use extenddb_core::expression::{Expr, ExpressionMaps, KeyCondition, PathElement, UpdateAction};
use extenddb_core::types::{
    AttributeValue, Item, ReturnValuesOnConditionCheckFailure, TableKeyInfo,
};
use extenddb_storage::{DataEngine as _, TransactWriteOp};
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::test_hooks;

/// The ids of the items a query of the GSI `gsi` for `g = value` returns.
async fn gsi_ids(engine: &CassandraEngine, key_info: &TableKeyInfo, value: &str) -> Vec<String> {
    let key_condition = KeyCondition {
        pk_path: vec![PathElement::Attribute("g".to_string())],
        pk_value: Expr::Placeholder(":g".to_string()),
        sk_condition: None,
        extra_pk_conditions: vec![],
        extra_sk_conditions: vec![],
    };
    let mut maps = ExpressionMaps::default();
    maps.values
        .insert(":g".to_string(), AttributeValue::S(value.to_string()));
    let (items, _) = engine
        .query(
            key_info,
            &key_condition,
            &maps,
            true,
            None,
            None,
            Some("gsi"),
        )
        .await
        .expect("query the GSI");
    items
        .iter()
        .filter_map(|item| match item.get("id") {
            Some(AttributeValue::S(id)) => Some(id.clone()),
            _ => None,
        })
        .collect()
}

/// Send `write` of `key`, setting `g` to `g` where it writes.
async fn send_g(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    key: &Item,
    write: Write,
    g: &str,
) {
    let mut item = key.clone();
    item.insert("g".to_string(), AttributeValue::S(g.to_string()));
    let maps = ExpressionMaps::default();
    let actions = vec![UpdateAction::Set {
        path: vec![PathElement::Attribute("g".to_string())],
        value: Expr::Placeholder(":g".to_string()),
    }];
    let mut values = std::collections::HashMap::new();
    values.insert(":g".to_string(), AttributeValue::S(g.to_string()));
    let update_maps = ExpressionMaps::new(std::collections::HashMap::new(), values);
    let none = ReturnValuesOnConditionCheckFailure::None;
    let op = match write {
        Write::Put => {
            engine
                .put_item(key_info, item, false, None, &maps, None)
                .await
                .expect("put_item");
            return;
        }
        Write::Update => {
            engine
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
                .expect("update_item");
            return;
        }
        Write::Delete => {
            engine
                .delete_item(key_info, key, false, None, &maps, None)
                .await
                .expect("delete_item");
            return;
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
        other => panic!("send_g does not send {other:?}"),
    };
    engine
        .transact_write_items(&[op], None)
        .await
        .expect("transact_write_items");
}

/// An engine with a table whose GSI `gsi` on `g` is synchronous, TTL on.
async fn gsi_fixture(tag: &str) -> (IsolatedEngine, IsolatedAccount) {
    let isolated = isolated_engine(tag).await;
    let account = isolated_gsi_account(&isolated, "WriteOrderGsi", "gsi", "g").await;
    let engine = &isolated.engine;
    let sync = format!(
        "UPDATE {}.indexes SET propagation_delay_ms = 0 WHERE table_id = ? AND index_name = ?",
        engine.catalog_keyspace()
    );
    engine
        .session()
        .query_with_values(
            &sync,
            cdrs_tokio::query_values!(account.key_info.table_id.as_str(), "gsi"),
        )
        .await
        .expect("make the GSI synchronous");
    enable_ttl(engine, &account.key_info).await;
    (isolated, account)
}

/// Run `writes` on one key per round, the single-item writes' clock shifted
/// by `lead` and the transactions' by `lead + transaction_lead`. A write
/// right after a DeleteItem reuses the value the delete removed, so its
/// index row and the delete's tombstone share one index key. With `each`,
/// check after every write that the GSI holds the item under its last value
/// only; without, check only after the last write. Return the rounds that
/// failed, with the step.
#[allow(clippy::too_many_arguments)]
async fn failed_rounds(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    prefix: &str,
    rounds: usize,
    lead: i64,
    transaction_lead: i64,
    writes: &[Write],
    each: bool,
) -> Vec<String> {
    test_hooks::lead_update_item_timestamps(&key_info.account_id, lead);
    test_hooks::claim_clock::lead_transaction_timestamps(&key_info.account_id, transaction_lead);
    let mut failed = Vec::new();
    for round in 0..rounds {
        let id = format!("{prefix}-{round}");
        let key = key_of(&id, false);
        let mut previous: Option<String> = None;
        let mut deleted: Option<String> = None;
        for (step, &write) in writes.iter().enumerate() {
            let g = match (write, deleted.take()) {
                (Write::Delete, _) | (_, None) => format!("{id}-g{step}"),
                (_, Some(value)) => value,
            };
            if write == Write::Delete {
                deleted.clone_from(&previous);
            }
            send_g(engine, key_info, &key, write, &g).await;
            if !each && step + 1 < writes.len() {
                previous = Some(g);
                continue;
            }
            let now = gsi_ids(engine, key_info, &g).await;
            let before = match &previous {
                Some(p) if each => gsi_ids(engine, key_info, p).await,
                _ => Vec::new(),
            };
            let expected: Vec<String> = if write == Write::Delete {
                Vec::new()
            } else {
                vec![id.clone()]
            };
            if now != expected || !before.is_empty() {
                failed.push(format!(
                    "lead {lead}, transaction lead {transaction_lead}, {prefix} round {round}, \
                     step {step} ({write:?}): the GSI holds {now:?} for the new value and \
                     {before:?} for the one before"
                ));
                break;
            }
            previous = Some(g);
        }
    }
    test_hooks::clear_update_item_losses(&key_info.account_id);
    failed
}

fn assert_none_failed(failed: &[String], what: &str) {
    assert!(
        failed.is_empty(),
        "{} {what} failed:\n{}",
        failed.len(),
        failed.join("\n")
    );
}

/// The index rows of a synchronous GSI follow the later write of a key when
/// single-item writes and transactions alternate on a TTL table, with one
/// host's clock, the transactions' included, 50 ms ahead of the coordinator's
/// and then 50 ms behind. A DeleteItem then removes the last row, and a
/// PutItem after it creates the item's row again under the deleted value.
///
/// With the batch stamped from the host's clock, the transaction's item
/// landed below the PutItem's, so the next PutItem read the earlier image
/// and left the transaction's index row in place. A claimed write's index
/// rows carry its version, which keeps the host clock: with the version
/// taken from the claim's ballot instead, the PutItem after the DeleteItem
/// stamps its index row below the delete's tombstone for the same value when
/// the host's clock leads.
#[tokio::test]
async fn index_rows_follow_the_later_write_under_a_shifted_clock() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let _one_at_a_time = crate::ttl_write_order::one_at_a_time().await;
    let (isolated, account) = gsi_fixture("two5").await;
    let writes = [
        Write::Put,
        Write::TransactPut,
        Write::Put,
        Write::TransactPut,
        Write::Put,
        Write::TransactPut,
        Write::Delete,
        Write::Put,
    ];
    let mut failed = Vec::new();
    for (prefix, lead) in [("ahead", SHIFT_MICROS), ("behind", -SHIFT_MICROS)] {
        failed.extend(
            failed_rounds(
                &isolated.engine,
                &account.key_info,
                prefix,
                ROUNDS,
                lead,
                0,
                &writes,
                true,
            )
            .await,
        );
    }
    isolated.drop_keyspaces_now().await;
    assert_none_failed(&failed, "rounds");
}

/// A TransactWriteItems Put or Update from a host whose clock leads by 50 ms,
/// then a DeleteItem and a PutItem or UpdateItem of the same GSI value from a
/// host in step, leaves the item with its GSI row. The transaction stamps its
/// index row with a version from its own clock. A claimed delete whose index
/// tombstone carried that version plus one sat above the next write's index
/// row, which takes the in-step host's clock as its first version, and the
/// GSI lost the row while GetItem returned the item.
#[tokio::test]
async fn a_write_after_a_delete_keeps_its_index_row_when_the_transaction_host_leads() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let _one_at_a_time = crate::ttl_write_order::one_at_a_time().await;
    let (isolated, account) = gsi_fixture("two7").await;
    let mut failed = Vec::new();
    for (prefix, writes) in [
        ("put", [Write::TransactPut, Write::Delete, Write::Put]),
        (
            "update",
            [Write::TransactUpdate, Write::Delete, Write::Update],
        ),
    ] {
        failed.extend(
            failed_rounds(
                &isolated.engine,
                &account.key_info,
                prefix,
                ROUNDS,
                0,
                SHIFT_MICROS,
                &writes,
                false,
            )
            .await,
        );
    }
    isolated.drop_keyspaces_now().await;
    assert_none_failed(&failed, "rounds");
}

/// A PutItem of the identical item, or an UpdateItem that sets `g` to the
/// value it holds, between a DeleteItem's read and its claim, leaves no GSI
/// row once the delete answers. The claim compares `item_data` only, so it
/// applies over the rewrite, which stored a new version and an index row
/// stamped with it. The delete's index tombstone has to sit above that row:
/// the host clock reading pinned after the claim does; the version the
/// delete read before its claim, plus one, did not.
#[tokio::test]
async fn a_delete_removes_the_index_row_of_an_identical_write_before_its_claim() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let _one_at_a_time = crate::ttl_write_order::one_at_a_time().await;
    let (isolated, account) = gsi_fixture("two8").await;
    let engine = &isolated.engine;
    let key_info = &account.key_info;
    let maps = ExpressionMaps::default();
    let mut failed = Vec::new();
    for rewrite in [Write::Put, Write::Update] {
        for round in 0..ROUNDS {
            let id = format!("{rewrite:?}-{round}");
            let key = key_of(&id, false);
            let g = format!("{id}-g");
            send_g(engine, key_info, &key, Write::Put, &g).await;
            let pause = test_hooks::claim_clock::pause_before_delete_claim(&key_info.account_id);
            let delete = engine.delete_item(key_info, &key, false, None, &maps, None);
            let write = async {
                pause.reached().await;
                send_g(engine, key_info, &key, rewrite, &g).await;
                pause.release();
            };
            let (deleted, ()) = tokio::join!(delete, write);
            deleted.unwrap_or_else(|e| panic!("{id}: delete_item: {e:?}"));
            let stored = engine.get_item(key_info, &key).await.expect("get_item");
            let rows = gsi_ids(engine, key_info, &g).await;
            if stored.is_some() || !rows.is_empty() {
                failed.push(format!(
                    "{rewrite:?} round {round}: after the delete GetItem read {stored:?} and the \
                     GSI holds {rows:?}"
                ));
            }
        }
    }
    test_hooks::clear_update_item_losses(&key_info.account_id);
    isolated.drop_keyspaces_now().await;
    assert_none_failed(&failed, "rounds");
}
