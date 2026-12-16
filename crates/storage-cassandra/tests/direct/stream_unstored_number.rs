// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A reader of a stream shard does not move past a sequence number whose
//! record a write has not stored yet.

use std::collections::BTreeMap;

use extenddb_core::types::{AttributeValue, StreamViewType};
use extenddb_storage::DataEngine;
use extenddb_storage_cassandra::CassandraEngine;

use crate::helpers::setup_engine;
use crate::streams::{
    capture, fetch_stream_records, setup_stream_table_with, shard_for, stream_shard_for,
};

/// The writes that take a stream record's sequence number before the batch
/// that stores the record, and hold the number until that batch returns.
/// `TtlRetry` is a TTL sweep whose first attempt stopped after the queue row
/// saved the number. `TtlClaim` is a TTL sweep that holds before its claim
/// LWT instead of before its batch.
#[cfg(feature = "test-hooks")]
#[derive(Clone, Copy)]
enum HeldWrite {
    Put,
    PutIfNotExists,
    Delete,
    TransactPut,
    TransactUpdate,
    TransactDelete,
    TtlSweep,
    TtlRetry,
    TtlClaim,
}

/// Set the transaction that holds the row of `pk` from `from` to `to`, as a
/// prepared transaction does.
#[cfg(feature = "test-hooks")]
async fn set_row_owner(
    engine: &CassandraEngine,
    key_info: &extenddb_core::types::TableKeyInfo,
    pk: &str,
    from: Option<uuid::Uuid>,
    to: Option<uuid::Uuid>,
) {
    let owner = |id: Option<uuid::Uuid>| {
        id.map_or(cdrs_tokio::types::value::Value::Null, |id| {
            cdrs_tokio::types::value::Bytes::new(id.as_bytes().to_vec()).into()
        })
    };
    let condition = if from.is_some() { "= ?" } else { "= null" };
    let mut values = vec![owner(to), pk.into()];
    if from.is_some() {
        values.push(owner(from));
    }
    let cql = format!(
        "UPDATE {}.items_{} SET prepared_txn_id = ? WHERE pk = ? IF prepared_txn_id {condition}",
        engine.account_keyspace(&key_info.account_id),
        key_info.table_id.replace('-', "_")
    );
    engine
        .session_arc()
        .query_with_values(cql, cdrs_tokio::query::QueryValues::SimpleValues(values))
        .await
        .unwrap();
}

/// A reader that follows the iterator gets every record of a shard, in
/// sequence order (#660), on every write path that holds a number. The held
/// write takes its sequence number and holds before the batch that stores its
/// record. A row can drop the request there, as when its client disconnects,
/// and the batch still runs. A `PutItem` on another item of the same shard
/// takes a higher number and stores its record, then one `GetRecords` call
/// reads from the shard's start. Both run during the hold, or, on the retry
/// row, after the first attempt stopped and before the retry. The next call,
/// from the position the first call returned, runs after the held record is
/// stored. The records the shard stores are read with CQL.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn a_reader_does_not_pass_a_number_whose_record_is_not_stored() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use HeldWrite::*;
    use extenddb_core::types::ReturnValuesOnConditionCheckFailure;
    use extenddb_storage::{MetadataEngine, StreamEngine, TransactWriteOp};

    // Where the number is held, the write that holds it, whether the table
    // has a sort key, TTL and a GSI, whether the held item is large, and
    // whether the request is dropped at the pause, as when its client
    // disconnects. A DeleteItem on a TTL table takes the claimed path. A
    // large item's write runs past the batch budget, in several batches, and
    // holds before the batch that stores its record.
    let rows = [
        ("occ_write", Put, false, false, false, false, true),
        (
            "put_item_if_not_exists",
            PutIfNotExists,
            false,
            false,
            false,
            false,
            true,
        ),
        (
            "delete_item_secondary_effects",
            Delete,
            false,
            false,
            false,
            false,
            true,
        ),
        (
            "claimed delete, sort key",
            Delete,
            true,
            true,
            false,
            false,
            true,
        ),
        (
            "claimed delete, hash key",
            Delete,
            false,
            true,
            false,
            false,
            true,
        ),
        (
            "transaction Put",
            TransactPut,
            false,
            false,
            false,
            false,
            true,
        ),
        (
            "transaction Update",
            TransactUpdate,
            false,
            false,
            false,
            false,
            true,
        ),
        (
            "transaction Delete",
            TransactDelete,
            false,
            false,
            false,
            false,
            true,
        ),
        (
            "process_ttl_work_row",
            TtlSweep,
            false,
            true,
            false,
            false,
            false,
        ),
        (
            "process_ttl_work_row, retry",
            TtlRetry,
            false,
            true,
            false,
            false,
            false,
        ),
        ("claim_ttl_work", TtlClaim, false, true, false, false, false),
        ("split occ_write", Put, false, false, true, true, true),
        ("split claimed write", Put, false, true, false, true, true),
        (
            "split put_item_if_not_exists",
            PutIfNotExists,
            false,
            false,
            true,
            true,
            true,
        ),
        ("held delete", Delete, false, false, false, true, true),
        (
            "held delete, sort key",
            Delete,
            true,
            false,
            false,
            true,
            true,
        ),
        (
            "held claimed delete",
            Delete,
            false,
            true,
            false,
            true,
            true,
        ),
        (
            "split process_ttl_work_row",
            TtlSweep,
            false,
            true,
            false,
            true,
            false,
        ),
    ];
    let engine = setup_engine().await;
    let (account_id, _dropped) = crate::helpers::unique_dropped_test_account();
    crate::helpers::ensure_test_account(&engine, &account_id)
        .await
        .unwrap();
    let view = capture(StreamViewType::NewAndOldImages);
    let maps = extenddb_core::expression::ExpressionMaps::default();
    let not_exists = crate::transact_write_stream_records::attribute_not_exists_id();
    let (actions, update_maps) = crate::transact_write_stream_records::set_val_action("after");
    let read_keys = |records: &[extenddb_core::types::StreamRecord]| -> Vec<(String, String)> {
        records
            .iter()
            .map(|r| match &r.dynamodb.keys["id"] {
                AttributeValue::S(pk) => (pk.clone(), r.dynamodb.sequence_number.clone()),
                other => panic!("unexpected key {other:?}"),
            })
            .collect()
    };

    let mut failures = Vec::new();
    for (index, (hold, write, sort_key, ttl, gsi, large, dropped)) in rows.into_iter().enumerate() {
        let table_name = format!("StreamUnstoredNumber{index}");
        let (key_info, stream_label) =
            setup_stream_table_with(&engine, &account_id, &table_name, sort_key, gsi).await;
        if ttl {
            // UpdateTimeToLive refuses a table that is not ACTIVE.
            crate::stream_disable::activate(&engine).await;
            engine
                .update_ttl(&account_id, &table_name, "expires_at", true)
                .await
                .unwrap();
            engine
                .create_ttl_index(&account_id, &table_name, "expires_at")
                .await
                .unwrap();
        }
        let arn = extenddb_storage::util::stream_arn(
            "us-east-1",
            &account_id,
            &key_info.table_name,
            &stream_label,
        );
        let held_pk = "held-0".to_string();
        let other_pk = (1..)
            .map(|i| format!("held-{i}"))
            .find(|pk| shard_for(pk, &key_info.table_id) == shard_for(&held_pk, &key_info.table_id))
            .unwrap();
        let shard_id = stream_shard_for(
            &held_pk,
            &key_info.table_id,
            &stream_label,
            StreamViewType::NewAndOldImages,
        );
        let item = |pk: &str| {
            let mut item = BTreeMap::from([("id".to_string(), AttributeValue::S(pk.to_string()))]);
            if sort_key {
                item.insert("sort".to_string(), AttributeValue::S("s".to_string()));
            }
            item
        };
        let mut held = item(&held_pk);
        if large {
            held.insert("data".to_string(), AttributeValue::S("x".repeat(30_000)));
            if gsi {
                held.insert("g".to_string(), AttributeValue::S("a".to_string()));
            }
        }

        // A write that changes an item acts on one stored without a record, so
        // the shard holds only the held write's record and the other one. The
        // sweep deletes an item that expired 10 seconds ago.
        if !matches!(write, Put | PutIfNotExists | TransactPut) {
            let mut existing = held.clone();
            if matches!(write, TtlSweep | TtlRetry | TtlClaim) {
                let expired = chrono::Utc::now().timestamp() - 10;
                existing.insert(
                    "expires_at".to_string(),
                    AttributeValue::N(expired.to_string()),
                );
            }
            engine
                .put_item(&key_info, existing, false, None, &maps, None)
                .await
                .unwrap();
        }
        let metrics = extenddb_core::metrics::MetricsCollector::new();
        let other_write_and_read = async || {
            engine
                .put_item(&key_info, item(&other_pk), false, None, &maps, Some(&view))
                .await
                .unwrap();
            engine
                .get_stream_records(&account_id, &arn, &shard_id, None, 100)
                .await
                .unwrap()
        };
        let read_before_retry = if matches!(write, TtlRetry) {
            // The first sweep saves the REMOVE number in its queue row and
            // stops at the row another transaction holds. The other write and
            // the first read run before the sweep below retries it.
            let other_owner = Some(uuid::Uuid::new_v4());
            set_row_owner(&engine, &key_info, &held_pk, None, other_owner).await;
            extenddb_storage_cassandra::ttl_worker::sweep_once(&engine, &metrics).await;
            let page = other_write_and_read().await;
            set_row_owner(&engine, &key_info, &held_pk, other_owner, None).await;
            Some(page)
        } else {
            None
        };

        let pause = if matches!(write, TtlClaim) {
            extenddb_storage_cassandra::test_hooks::pause_before_ttl_claim(&account_id)
        } else {
            extenddb_storage_cassandra::test_hooks::pause_before_stream_record_batch(&account_id)
        };
        let (drop_write, write_dropped) = (tokio::sync::Notify::new(), tokio::sync::Notify::new());
        let held_write = async {
            let op = match write {
                Put | PutIfNotExists => {
                    let condition = matches!(write, PutIfNotExists).then_some(&not_exists);
                    engine
                        .put_item(
                            &key_info,
                            held.clone(),
                            false,
                            condition,
                            &maps,
                            Some(&view),
                        )
                        .await
                        .unwrap();
                    return;
                }
                Delete => {
                    engine
                        .delete_item(&key_info, &held, false, None, &maps, Some(&view))
                        .await
                        .unwrap();
                    return;
                }
                TtlSweep | TtlRetry | TtlClaim => {
                    extenddb_storage_cassandra::ttl_worker::sweep_once(&engine, &metrics).await;
                    return;
                }
                TransactPut => TransactWriteOp::Put {
                    key_info: &key_info,
                    item: &held,
                    condition: None,
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: Some(view.clone()),
                },
                TransactUpdate => TransactWriteOp::Update {
                    key_info: &key_info,
                    key: &held,
                    actions: &actions,
                    condition: None,
                    maps: &update_maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: Some(view.clone()),
                },
                TransactDelete => TransactWriteOp::Delete {
                    key_info: &key_info,
                    key: &held,
                    condition: None,
                    maps: &maps,
                    return_values_on_ccf: ReturnValuesOnConditionCheckFailure::None,
                    stream: Some(view.clone()),
                },
            };
            engine.transact_write_items(&[op], None).await.unwrap();
        };
        let held_write = async {
            tokio::select! {
                () = held_write => {}
                () = drop_write.notified(), if dropped => write_dropped.notify_one(),
            }
        };
        let during_hold = async {
            if tokio::time::timeout(std::time::Duration::from_secs(60), pause.reached())
                .await
                .is_err()
            {
                // A later write of the account passes the pause.
                pause.release();
                return None;
            }
            if dropped {
                drop_write.notify_one();
                write_dropped.notified().await;
            }
            let page = match read_before_retry {
                Some(page) => page,
                None => other_write_and_read().await,
            };
            pause.release();
            Some(page)
        };
        // A row that does not finish in time is a failure, so a regression
        // that leaves a write waiting fails the test at a deadline.
        let joined = tokio::time::timeout(std::time::Duration::from_secs(120), async {
            tokio::join!(held_write, during_hold)
        })
        .await;
        let Ok(((), page)) = joined else {
            pause.release();
            failures.push(format!("{hold}: the row did not finish within 120 s"));
            continue;
        };
        let Some((first_page, position)) = page else {
            failures.push(format!("{hold}: the write did not reach the pause"));
            continue;
        };
        // A dropped write's batch stores the record after the release, in the
        // task that holds its number.
        let wait_until = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let second_page = loop {
            let (page, _) = engine
                .get_stream_records(&account_id, &arn, &shard_id, position.as_deref(), 100)
                .await
                .unwrap();
            if !page.is_empty() || std::time::Instant::now() > wait_until {
                break page;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };

        let mut stored: Vec<extenddb_core::types::StreamRecord> = fetch_stream_records(
            &engine,
            &account_id,
            &shard_for(&held_pk, &key_info.table_id),
        )
        .await
        .into_iter()
        .map(|(_, data)| serde_json::from_str(&data).unwrap())
        .collect();
        stored.sort_by(|a, b| a.dynamodb.sequence_number.cmp(&b.dynamodb.sequence_number));
        let stored = read_keys(&stored);
        let stored_pks: Vec<&str> = stored.iter().map(|(pk, _)| pk.as_str()).collect();
        let mut read = read_keys(&first_page);
        read.extend(read_keys(&second_page));
        if stored_pks != [held_pk.as_str(), other_pk.as_str()] {
            failures.push(format!(
                "{hold}: stream_records does not hold the held record below the other: {stored:?}"
            ));
        } else if read != stored {
            failures.push(format!(
                "{hold}: the reader skipped a record: first page {:?}, second page {:?}",
                read_keys(&first_page),
                read_keys(&second_page)
            ));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
