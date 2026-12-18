// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A reader of a stream shard does not move past the sequence number of a
//! split write whose record batch has not run.

use std::collections::BTreeMap;

use extenddb_core::types::{AttributeValue, StreamViewType};
use extenddb_storage::DataEngine;

use crate::helpers::setup_engine;
use crate::streams::{
    capture, fetch_stream_records, setup_stream_table_with, shard_for, stream_shard_for,
};

/// The split writes and deletes, each paused by the split write hook before
/// batch 1, the batch that stores its record: a write past the budget with a
/// GSI runs its index row, then its record; a claimed put its base row, then
/// its record; a held delete its effects, its record, then its row delete.
/// The pause does not depend on where the code computes the record to be.
/// During it the held record is not stored yet, a `PutItem` on another item
/// of the same shard stores its record, and one `GetRecords` call reads from
/// the shard's start. After the release, the stream record hook must pause
/// the write before that same batch. The batch then lands 1 s after the
/// hook, and a call 300 ms after the hook, from the position the first
/// returned, must not pass the held number. The last call, from the position
/// that call returned, reads the held record.
#[cfg(feature = "test-hooks")]
#[tokio::test]
async fn a_reader_does_not_pass_a_number_held_before_its_split_record_batch() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use extenddb_storage::{MetadataEngine, StreamEngine};
    use extenddb_storage_cassandra::data::write_batches::fault;

    // The write, whether it is conditional, a delete, and whether the table
    // has TTL and a GSI.
    let rows = [
        ("split occ_write", false, false, false, true),
        ("split put_item_if_not_exists", true, false, false, true),
        ("split claimed write", false, false, true, false),
        ("held delete", false, true, false, false),
        ("held claimed delete", false, true, true, false),
    ];
    let engine = setup_engine().await;
    let (account_id, _dropped) = crate::helpers::unique_dropped_test_account();
    crate::helpers::ensure_test_account(&engine, &account_id)
        .await
        .unwrap();
    let keyspace = engine.account_keyspace(&account_id);
    let view = capture(StreamViewType::NewAndOldImages);
    let maps = extenddb_core::expression::ExpressionMaps::default();
    let not_exists = crate::transact_write_stream_records::attribute_not_exists_id();
    let read_keys = |records: &[extenddb_core::types::StreamRecord]| -> Vec<(String, String)> {
        records
            .iter()
            .map(|r| match &r.dynamodb.keys["id"] {
                AttributeValue::S(pk) => (pk.clone(), r.dynamodb.sequence_number.clone()),
                other => panic!("unexpected key {other:?}"),
            })
            .collect()
    };
    let wait = std::time::Duration::from_secs(30);

    let mut failures = Vec::new();
    for (index, (name, conditional, delete, ttl, gsi)) in rows.into_iter().enumerate() {
        let table_name = format!("StreamSplitRecordBatch{index}");
        let (key_info, stream_label) =
            setup_stream_table_with(&engine, &account_id, &table_name, false, gsi).await;
        if ttl {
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
        let item =
            |pk: &str| BTreeMap::from([("id".to_string(), AttributeValue::S(pk.to_string()))]);
        let mut large = item(&held_pk);
        large.insert("data".to_string(), AttributeValue::S("x".repeat(30_000)));
        if gsi {
            large.insert("g".to_string(), AttributeValue::S("a".to_string()));
        }
        if delete {
            engine
                .put_item(&key_info, large.clone(), false, None, &maps, None)
                .await
                .unwrap();
        }
        let stored = async || {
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
            read_keys(&stored)
        };

        let split_pause = fault::pause_split_write_before(&keyspace, 1);
        let held_write = async {
            if delete {
                engine
                    .delete_item(&key_info, &item(&held_pk), false, None, &maps, Some(&view))
                    .await
                    .unwrap();
            } else {
                let condition = conditional.then_some(&not_exists);
                engine
                    .put_item(
                        &key_info,
                        large.clone(),
                        false,
                        condition,
                        &maps,
                        Some(&view),
                    )
                    .await
                    .unwrap();
            }
        };
        let during = async {
            if tokio::time::timeout(wait, split_pause.reached())
                .await
                .is_err()
            {
                fault::disarm(&keyspace);
                return Err(format!("{name}: the write did not reach the split pause"));
            }
            let early = stored().await;
            engine
                .put_item(&key_info, item(&other_pk), false, None, &maps, Some(&view))
                .await
                .unwrap();
            let page = engine
                .get_stream_records(&account_id, &arn, &shard_id, None, 100)
                .await
                .unwrap();
            // Armed after the other write, which would take it first.
            let record_pause =
                extenddb_storage_cassandra::test_hooks::pause_before_stream_record_batch(
                    &account_id,
                );
            split_pause.release();
            let hooked = tokio::time::timeout(wait, record_pause.reached())
                .await
                .is_ok();
            if hooked {
                // The record batch is the next batch the write runs.
                fault::land_next_batch_after(&keyspace, 1_000);
            }
            record_pause.release();
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            let in_flight = engine
                .get_stream_records(&account_id, &arn, &shard_id, page.1.as_deref(), 100)
                .await
                .unwrap();
            if early.iter().any(|(pk, _)| *pk == held_pk) {
                return Err(format!(
                    "{name}: the record was stored before batch 1: {early:?}"
                ));
            }
            if !hooked {
                return Err(format!(
                    "{name}: the stream record hook did not pause before batch 1"
                ));
            }
            Ok((page.0, in_flight))
        };
        let ((), outcome) = tokio::join!(held_write, during);
        let (first_page, (in_flight_page, position)) = match outcome {
            Ok(pages) => pages,
            Err(failure) => {
                failures.push(failure);
                continue;
            }
        };
        let (second_page, _) = engine
            .get_stream_records(&account_id, &arn, &shard_id, position.as_deref(), 100)
            .await
            .unwrap();
        let stored = stored().await;
        let stored_pks: Vec<&str> = stored.iter().map(|(pk, _)| pk.as_str()).collect();
        let mut read = read_keys(&first_page);
        read.extend(read_keys(&in_flight_page));
        read.extend(read_keys(&second_page));
        if stored_pks != [held_pk.as_str(), other_pk.as_str()] {
            failures.push(format!(
                "{name}: stream_records does not hold the held record below the other: {stored:?}"
            ));
        } else if read != stored {
            failures.push(format!(
                "{name}: the reader skipped a record: first page {:?}, page during the \
                 record batch {:?}, last page {:?}",
                read_keys(&first_page),
                read_keys(&in_flight_page),
                read_keys(&second_page)
            ));
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}
