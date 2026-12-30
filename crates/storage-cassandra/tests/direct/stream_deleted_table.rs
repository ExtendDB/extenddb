// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A deleted table's stream stays describable, listed and readable, as on the
//! service (measured 2026-12-04): `DISABLED`, every shard closed, the records
//! written before the delete still read. `deleted_table_streams` holds the
//! stream's columns, with the stream records' TTL.

use std::collections::BTreeMap;

use cdrs_tokio::types::IntoRustByName;
use extenddb_core::types::{AttributeValue, DeleteTableInput, StreamStatus, StreamViewType};
use extenddb_storage::{DataEngine, StreamEngine, TableEngine};

use crate::helpers::setup_engine;
use crate::stream_disable::describe_stream;
use crate::streams::{capture, setup_stream_table, stream_shard_for};

#[tokio::test]
async fn test_deleted_table_stream_stays_readable() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (key_info, label, _dropped) = setup_stream_table(&engine, "DeletedTableStream").await;
    let account = key_info.account_id.clone();
    let arn =
        extenddb_storage::util::stream_arn("us-east-1", &account, &key_info.table_name, &label);
    let mut item = BTreeMap::new();
    item.insert("id".to_owned(), AttributeValue::S("pk-del".to_owned()));
    engine
        .put_item(
            &key_info,
            item,
            false,
            None,
            &Default::default(),
            Some(&capture(StreamViewType::NewAndOldImages)),
        )
        .await
        .unwrap();

    engine
        .delete_table(
            &account,
            DeleteTableInput {
                table_name: key_info.table_name.clone(),
            },
        )
        .await
        .unwrap();

    let desc = describe_stream(&engine, &account, &arn).await;
    assert_eq!(desc.stream_status, StreamStatus::Disabled);
    assert_eq!(desc.table_name, key_info.table_name);
    assert_eq!(desc.stream_view_type, StreamViewType::NewAndOldImages);
    assert_eq!(desc.shards.len(), 4);
    for shard in &desc.shards {
        assert!(
            shard.sequence_number_range.ending_sequence_number.is_some(),
            "{shard:?}"
        );
    }
    let (listed, _) = engine
        .list_streams(&account, Some(&key_info.table_name), 100, None)
        .await
        .unwrap();
    assert_eq!(
        listed
            .iter()
            .map(|s| s.stream_arn.as_str())
            .collect::<Vec<_>>(),
        [arn.as_str()]
    );

    let shard = stream_shard_for(
        "pk-del",
        &key_info.table_id,
        &label,
        StreamViewType::NewAndOldImages,
    );
    engine.validate_shard(&account, &arn, &shard).await.unwrap();
    let (records, _) = engine
        .get_stream_records(&account, &arn, &shard, None, 10)
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
    assert_eq!(
        engine.latest_sequence_number(&shard).await.unwrap(),
        Some(records[0].dynamodb.sequence_number.clone())
    );

    let ttl: i32 = engine
        .session_arc()
        .query_with_values(
            format!(
                "SELECT TTL(stream_label) AS ttl FROM {}.deleted_table_streams \
                 WHERE account_id = ? AND table_name = ?",
                engine.catalog_keyspace()
            ),
            cdrs_tokio::query_values!(account.as_str(), key_info.table_name.as_str()),
        )
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap()
        .into_iter()
        .next()
        .expect("a deleted_table_streams row")
        .get_r_by_name("ttl")
        .unwrap();
    assert!(ttl > 0 && ttl <= 108_000, "{ttl}");
}

/// Deleting the account removes its deleted tables' streams, so an account
/// created again under the id finds none of them.
#[tokio::test]
async fn test_deleting_the_account_removes_its_deleted_tables_streams() {
    use extenddb_core::types::DescribeStreamInput;
    use extenddb_storage::management_store::ManagementStore;
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (key_info, label, _dropped) = setup_stream_table(&engine, "DeletedAccountStream").await;
    let account = key_info.account_id.clone();
    let arn =
        extenddb_storage::util::stream_arn("us-east-1", &account, &key_info.table_name, &label);
    engine
        .delete_table(
            &account,
            DeleteTableInput {
                table_name: key_info.table_name.clone(),
            },
        )
        .await
        .unwrap();
    let store = crate::helpers::create_catalog_store(&engine, &crate::helpers::test_config());
    store.delete_account(&account).await.unwrap();
    store.create_account(&account, "acct-again").await.unwrap();

    let (listed, _) = engine
        .list_streams(&account, None, 100, None)
        .await
        .unwrap();
    assert!(listed.is_empty(), "{listed:?}");
    let err = engine
        .describe_stream(
            &account,
            &DescribeStreamInput {
                stream_arn: arn,
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .expect_err("the stream is gone");
    assert!(
        matches!(err, extenddb_storage::error::StorageError::TableNotFound(_)),
        "{err:?}"
    );
    let rows = engine
        .session_arc()
        .query_with_values(
            format!(
                "SELECT table_id FROM {}.deleted_table_streams WHERE account_id = ?",
                engine.catalog_keyspace()
            ),
            cdrs_tokio::query_values!(account.as_str()),
        )
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap();
    assert!(rows.is_empty());
    store.delete_account(&account).await.unwrap();
}

/// A deleted row left beside its live table (a DeleteTable whose LWT
/// failed) does not double the stream's shards or its ListStreams entry.
#[tokio::test]
async fn test_deleted_row_beside_its_live_table_is_ignored() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let (key_info, label, _dropped) = setup_stream_table(&engine, "ShadowedDeletedRow").await;
    let account = key_info.account_id.clone();
    let arn =
        extenddb_storage::util::stream_arn("us-east-1", &account, &key_info.table_name, &label);
    let before = describe_stream(&engine, &account, &arn).await.shards.len();
    let ks = engine.catalog_keyspace();
    let row = engine
        .session_arc()
        .query_with_values(
            format!(
                "SELECT key_schema, stream_specification FROM {ks}.tables \
                 WHERE account_id = ? AND table_name = ?"
            ),
            cdrs_tokio::query_values!(account.as_str(), key_info.table_name.as_str()),
        )
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap()
        .into_iter()
        .next()
        .expect("tables row");
    let key_schema: String = row.get_r_by_name("key_schema").unwrap();
    let spec: Option<String> = row.get_by_name("stream_specification").unwrap();
    engine
        .session_arc()
        .query_with_values(
            format!(
                "INSERT INTO {ks}.deleted_table_streams (account_id, table_name, table_id, \
                 stream_label, stream_specification, key_schema, deleted_at) \
                 VALUES (?, ?, ?, ?, ?, ?, ?)"
            ),
            cdrs_tokio::query_values!(
                account.as_str(),
                key_info.table_name.as_str(),
                key_info.table_id.as_str(),
                label.as_str(),
                spec,
                key_schema,
                chrono::Utc::now().timestamp_millis()
            ),
        )
        .await
        .unwrap();
    let desc = describe_stream(&engine, &account, &arn).await;
    let (listed, _) = engine
        .list_streams(&account, None, 100, None)
        .await
        .unwrap();
    let mine = listed.iter().filter(|s| s.stream_arn == arn).count();
    assert_eq!(desc.shards.len(), before);
    assert_eq!(mine, 1);
}
