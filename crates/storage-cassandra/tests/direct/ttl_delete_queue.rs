// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A claimed DeleteItem removes the TTL queue entry of the item it deletes,
//! with the host's clock 50 ms ahead of the coordinator's and 50 ms behind.
//!
//! A claimed PutItem writes its `ttl_expirations` entry in a batch stamped
//! with its claim's Paxos ballot. The delete's queue tombstone is in its own
//! batch; stamped with the host's clock, it landed below that entry when the
//! clock trailed, and a PENDING entry stayed for an item that no longer
//! existed, until its expiry.

use cdrs_tokio::types::IntoRustByName as _;

use crate::helpers::{isolated_account, isolated_engine};
use crate::ttl_write_order::{ROUNDS, SHIFT_MICROS, enable_ttl, key_of, table_input};
use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::AttributeValue;
use extenddb_storage::DataEngine as _;
use extenddb_storage_cassandra::test_hooks;

#[tokio::test]
async fn a_delete_removes_the_queue_entry_of_the_put_before_it() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let _one_at_a_time = crate::ttl_write_order::one_at_a_time().await;
    let mut failed = Vec::new();
    let isolated = isolated_engine("tdq").await;
    for sort_key in [false, true] {
        let account = isolated_account(&isolated, table_input(sort_key)).await;
        let engine = &isolated.engine;
        let key_info = &account.key_info;
        enable_ttl(engine, key_info).await;
        let maps = ExpressionMaps::default();
        let entries = format!(
            "SELECT key_data FROM {}.ttl_expirations WHERE table_id = ? ALLOW FILTERING",
            account.keyspace
        );
        for shift in [SHIFT_MICROS, -SHIFT_MICROS] {
            test_hooks::lead_update_item_timestamps(&key_info.account_id, shift);
            for round in 0..ROUNDS {
                let id = format!("q{shift}-{round}");
                let key = key_of(&id, sort_key);
                let mut item = key.clone();
                let expires = chrono::Utc::now().timestamp() + 3_600;
                item.insert(
                    "expires_at".to_string(),
                    AttributeValue::N(expires.to_string()),
                );
                engine
                    .put_item(key_info, item, false, None, &maps, None)
                    .await
                    .expect("put_item");
                engine
                    .delete_item(key_info, &key, false, None, &maps, None)
                    .await
                    .expect("delete_item");
                let rows = engine
                    .session()
                    .query_with_values(
                        &entries,
                        cdrs_tokio::query_values!(key_info.table_id.as_str()),
                    )
                    .await
                    .expect("read ttl_expirations")
                    .response_body()
                    .expect("ttl_expirations body")
                    .into_rows()
                    .unwrap_or_default();
                let left = rows.iter().any(|row| {
                    let key_data: Option<String> = row.get_by_name("key_data").ok().flatten();
                    key_data.is_some_and(|data| data.contains(&id))
                });
                if left {
                    failed.push(format!(
                        "sort key {sort_key}, shift {shift}, round {round}: the deleted item's \
                         queue entry is still there"
                    ));
                    break;
                }
            }
        }
        test_hooks::clear_update_item_losses(&key_info.account_id);
    }
    isolated.drop_keyspaces_now().await;
    assert!(
        failed.is_empty(),
        "{} cases failed:\n{}",
        failed.len(),
        failed.join("\n")
    );
}
