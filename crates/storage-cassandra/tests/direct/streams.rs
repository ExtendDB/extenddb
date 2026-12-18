// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct integration tests for stream record injection into write batches.

use std::collections::BTreeMap;
use std::sync::Arc;

use cdrs_tokio::types::IntoRustByName;
use extenddb_core::types::{AttributeValue, StreamViewType};
use extenddb_storage::{DataEngine, StreamCapture};
use extenddb_storage_cassandra::CassandraEngine;

use crate::helpers::{TestTable, setup_engine};

pub(crate) fn capture(view_type: StreamViewType) -> StreamCapture {
    StreamCapture {
        view_type,
        user_identity: None,
        region: Arc::from("us-east-1"),
    }
}

/// Create a table with streams enabled in a new account and return its
/// key_info + stream_label, and the guard that drops the account's keyspace.
pub(crate) async fn setup_stream_table(
    engine: &CassandraEngine,
    table_name: &str,
) -> (
    extenddb_core::types::TableKeyInfo,
    String,
    crate::helpers::DropKeyspacesOnDrop,
) {
    let (account_id, dropped) = crate::helpers::unique_dropped_test_account();
    crate::helpers::ensure_test_account(engine, &account_id)
        .await
        .unwrap();
    let (key_info, stream_label) =
        setup_stream_table_in(engine, &account_id, table_name, false).await;
    (key_info, stream_label, dropped)
}

/// Create a table with streams enabled in `account_id`, keyed on `id` and, when
/// `sort_key` is set, on `sort` (both strings), and return its key_info +
/// stream_label.
pub(crate) async fn setup_stream_table_in(
    engine: &CassandraEngine,
    account_id: &str,
    table_name: &str,
    sort_key: bool,
) -> (extenddb_core::types::TableKeyInfo, String) {
    use extenddb_core::types::{
        AttributeDefinition, CreateTableInput, KeySchemaElement, KeyType, ScalarAttributeType,
        StreamSpecification, TableKeyInfo,
    };
    use extenddb_storage::TableEngine;

    let mut key_schema = vec![KeySchemaElement {
        attribute_name: "id".to_string(),
        key_type: KeyType::Hash,
    }];
    if sort_key {
        key_schema.push(KeySchemaElement {
            attribute_name: "sort".to_string(),
            key_type: KeyType::Range,
        });
    }
    let attribute_definitions: Vec<AttributeDefinition> = key_schema
        .iter()
        .map(|key| AttributeDefinition {
            attribute_name: key.attribute_name.clone(),
            attribute_type: ScalarAttributeType::S,
        })
        .collect();

    let input = CreateTableInput {
        vector_indexes: None,
        table_throughput_mode: None,
        table_name: table_name.to_string(),
        key_schema: key_schema.clone(),
        attribute_definitions: attribute_definitions.clone(),
        stream_specification: Some(StreamSpecification {
            stream_enabled: true,
            stream_view_type: Some(StreamViewType::NewAndOldImages),
        }),
        local_secondary_indexes: None,
        global_secondary_indexes: None,
        billing_mode: None,
        provisioned_throughput: None,
        on_demand_throughput: None,
        sse_specification: None,
        tags: None,
        table_class: None,
        deletion_protection_enabled: None,
        warm_throughput: None,
    };

    let desc = engine.create_table(account_id, input).await.unwrap();

    // Fetch stream_label from catalog
    let catalog_keyspace = engine.catalog_keyspace();
    let query = format!(
        "SELECT stream_label FROM {catalog_keyspace}.tables WHERE account_id = ? AND table_name = ?"
    );
    use cdrs_tokio::types::IntoRustByName;
    let result = engine
        .session_arc()
        .query_with_values(&query, cdrs_tokio::query_values!(account_id, table_name))
        .await
        .unwrap();
    let stream_label: String = result
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap()
        .into_iter()
        .next()
        .unwrap()
        .get_r_by_name("stream_label")
        .unwrap();

    let key_info = TableKeyInfo {
        vector_indexes: Vec::new(),
        table_name: table_name.to_string(),
        account_id: account_id.to_string(),
        table_id: desc.table_id,
        key_schema: key_schema.clone(),
        base_key_schema: key_schema,
        attribute_definitions,
        has_lsi: false,
        global_secondary_indexes: Vec::new(),
        local_secondary_indexes: Vec::new(),
        stream_specification: desc.stream_specification,
        creation_date_time: 0.0,
    };

    (key_info, stream_label)
}

/// Query stream_records for a given shard and return (event_name, record_data) rows.
async fn fetch_stream_records(
    engine: &CassandraEngine,
    account_id: &str,
    shard_id: &str,
) -> Vec<(String, String)> {
    let keyspace = format!("extenddb_ttl_test_account_{}", account_id);
    let query = format!(
        "SELECT event_name, record_data FROM {}.stream_records WHERE shard_id = ?",
        keyspace
    );
    let result = engine
        .session_arc()
        .query_with_values(&query, cdrs_tokio::query_values!(shard_id))
        .await
        .unwrap();
    let body = result.response_body().unwrap();
    body.into_rows()
        .unwrap_or_default()
        .into_iter()
        .map(|row| {
            let event: String = row.get_r_by_name("event_name").unwrap();
            let data: String = row.get_r_by_name("record_data").unwrap();
            (event, data)
        })
        .collect()
}

pub(crate) fn shard_for(pk: &str, table_id: &str) -> String {
    extenddb_storage_cassandra::stream_util::assign_shard_id(pk, table_id)
}

/// The shard of the stream `label` (view type `view_type`) of `table_id` that
/// records written under `pk` land in: the stream's shard for the partition
/// `shard_for` names, which is the id `get_stream_records` reads it by.
pub(crate) fn stream_shard_for(
    pk: &str,
    table_id: &str,
    label: &str,
    view_type: StreamViewType,
) -> String {
    let (_, index) =
        extenddb_storage::stream_lineage::parse_shard_id(table_id, &shard_for(pk, table_id))
            .expect("the partition id is the table's");
    extenddb_storage::stream_lineage::shard_id(table_id, label, view_type, index)
        .expect("label shape")
}

#[tokio::test]
async fn test_put_item_insert_writes_stream_record() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let table = TestTable::new(&engine, "StreamPutInsert", false).await;

    let mut item = BTreeMap::new();
    item.insert("id".to_string(), AttributeValue::S("pk-1".to_string()));
    item.insert("val".to_string(), AttributeValue::S("hello".to_string()));

    engine
        .put_item(
            &table.key_info,
            item,
            false,
            None,
            &Default::default(),
            Some(&capture(StreamViewType::NewAndOldImages)),
        )
        .await
        .unwrap();

    let shard_id = shard_for("pk-1", &table.key_info.table_id);
    let records = fetch_stream_records(&engine, &table.key_info.account_id, &shard_id).await;

    assert_eq!(records.len(), 1);
    assert_eq!(records[0].0, "Insert");
    let data: serde_json::Value = serde_json::from_str(&records[0].1).unwrap();
    assert_eq!(data["eventName"], "INSERT");
    assert!(data["dynamodb"]["NewImage"].is_object());
    assert!(data["dynamodb"].get("OldImage").is_none());
}

#[tokio::test]
async fn test_put_item_overwrite_writes_modify_stream_record() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let table = TestTable::new(&engine, "StreamPutModify", false).await;

    let mut item = BTreeMap::new();
    item.insert("id".to_string(), AttributeValue::S("pk-2".to_string()));
    item.insert("val".to_string(), AttributeValue::S("v1".to_string()));

    // First write — no stream capture
    engine
        .put_item(
            &table.key_info,
            item.clone(),
            false,
            None,
            &Default::default(),
            None,
        )
        .await
        .unwrap();

    // Second write — with stream capture
    item.insert("val".to_string(), AttributeValue::S("v2".to_string()));
    engine
        .put_item(
            &table.key_info,
            item,
            false,
            None,
            &Default::default(),
            Some(&capture(StreamViewType::NewAndOldImages)),
        )
        .await
        .unwrap();

    let shard_id = shard_for("pk-2", &table.key_info.table_id);
    let records = fetch_stream_records(&engine, &table.key_info.account_id, &shard_id).await;

    assert_eq!(records.len(), 1);
    assert_eq!(records[0].0, "Modify");
    let data: serde_json::Value = serde_json::from_str(&records[0].1).unwrap();
    assert_eq!(data["eventName"], "MODIFY");
    assert!(data["dynamodb"]["OldImage"].is_object());
    assert!(data["dynamodb"]["NewImage"].is_object());
}

#[tokio::test]
async fn test_delete_item_writes_remove_stream_record() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let table = TestTable::new(&engine, "StreamDelete", false).await;

    let mut item = BTreeMap::new();
    item.insert("id".to_string(), AttributeValue::S("pk-3".to_string()));
    item.insert(
        "val".to_string(),
        AttributeValue::S("to-delete".to_string()),
    );

    engine
        .put_item(
            &table.key_info,
            item,
            false,
            None,
            &Default::default(),
            None,
        )
        .await
        .unwrap();

    let mut key = BTreeMap::new();
    key.insert("id".to_string(), AttributeValue::S("pk-3".to_string()));

    engine
        .delete_item(
            &table.key_info,
            &key,
            false,
            None,
            &Default::default(),
            Some(&capture(StreamViewType::OldImage)),
        )
        .await
        .unwrap();

    let shard_id = shard_for("pk-3", &table.key_info.table_id);
    let records = fetch_stream_records(&engine, &table.key_info.account_id, &shard_id).await;

    assert_eq!(records.len(), 1);
    assert_eq!(records[0].0, "Remove");
    let data: serde_json::Value = serde_json::from_str(&records[0].1).unwrap();
    assert_eq!(data["eventName"], "REMOVE");
    assert!(data["dynamodb"]["OldImage"].is_object());
}

#[tokio::test]
async fn test_delete_nonexistent_item_writes_no_stream_record() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let table = TestTable::new(&engine, "StreamDeleteMissing", false).await;

    let mut key = BTreeMap::new();
    key.insert("id".to_string(), AttributeValue::S("pk-ghost".to_string()));

    engine
        .delete_item(
            &table.key_info,
            &key,
            false,
            None,
            &Default::default(),
            Some(&capture(StreamViewType::OldImage)),
        )
        .await
        .unwrap();

    let shard_id = shard_for("pk-ghost", &table.key_info.table_id);
    let records = fetch_stream_records(&engine, &table.key_info.account_id, &shard_id).await;
    assert!(records.is_empty());
}

#[tokio::test]
async fn test_keys_only_view_type_omits_images() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let table = TestTable::new(&engine, "StreamKeysOnly", false).await;

    let mut item = BTreeMap::new();
    item.insert("id".to_string(), AttributeValue::S("pk-keys".to_string()));
    item.insert("val".to_string(), AttributeValue::S("secret".to_string()));

    engine
        .put_item(
            &table.key_info,
            item,
            false,
            None,
            &Default::default(),
            Some(&capture(StreamViewType::KeysOnly)),
        )
        .await
        .unwrap();

    let shard_id = shard_for("pk-keys", &table.key_info.table_id);
    let records = fetch_stream_records(&engine, &table.key_info.account_id, &shard_id).await;

    assert_eq!(records.len(), 1);
    let data: serde_json::Value = serde_json::from_str(&records[0].1).unwrap();
    assert!(data["dynamodb"].get("NewImage").is_none());
    assert!(data["dynamodb"].get("OldImage").is_none());
    assert!(data["dynamodb"]["Keys"].is_object());
}

#[tokio::test]
async fn test_same_pk_records_land_in_same_shard_with_ordered_sequences() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let table = TestTable::new(&engine, "StreamShardConsistency", false).await;

    for i in 0..3u32 {
        let mut item = BTreeMap::new();
        item.insert("id".to_string(), AttributeValue::S("same-pk".to_string()));
        item.insert("val".to_string(), AttributeValue::N(i.to_string()));
        engine
            .put_item(
                &table.key_info,
                item,
                false,
                None,
                &Default::default(),
                Some(&capture(StreamViewType::NewImage)),
            )
            .await
            .unwrap();
    }

    let shard_id = shard_for("same-pk", &table.key_info.table_id);
    let records = fetch_stream_records(&engine, &table.key_info.account_id, &shard_id).await;
    assert_eq!(records.len(), 3);

    let seqs: Vec<String> = records
        .iter()
        .map(|(_, data)| {
            let v: serde_json::Value = serde_json::from_str(data).unwrap();
            v["dynamodb"]["SequenceNumber"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    let sorted = {
        let mut s = seqs.clone();
        s.sort();
        s
    };
    assert_eq!(seqs, sorted, "sequence numbers must be in ascending order");
}

// --- Read-side tests ---

#[tokio::test]
async fn test_validate_shard_ok() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use extenddb_storage::StreamEngine;

    let engine = setup_engine().await;
    let (key_info, stream_label, _dropped) = setup_stream_table(&engine, "ValidateShardOk").await;
    let arn = extenddb_storage::util::stream_arn(
        "us-east-1",
        &key_info.account_id,
        &key_info.table_name,
        &stream_label,
    );
    // The stream's own shard id for the partition the record lands in.
    let index = crc32fast::hash(b"any-pk") % 4;
    let shard_id = extenddb_storage::stream_lineage::shard_id(
        &key_info.table_id,
        &stream_label,
        StreamViewType::NewAndOldImages,
        index,
    )
    .unwrap();

    let ending = engine
        .validate_shard(&key_info.account_id, &arn, &shard_id)
        .await
        .unwrap();
    assert_eq!(ending, None, "an open shard has no ending");
}

#[tokio::test]
async fn test_validate_shard_wrong_arn_fails() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use extenddb_storage::StreamEngine;
    use extenddb_storage::error::StorageError;

    let engine = setup_engine().await;
    let (key_info, _, _dropped) = setup_stream_table(&engine, "ValidateShardBadArn").await;
    let bad_arn = extenddb_storage::util::stream_arn(
        "us-east-1",
        &key_info.account_id,
        &key_info.table_name,
        "1970-01-01T00:00:00",
    );
    let shard_id = shard_for("any-pk", &key_info.table_id);

    let err = engine
        .validate_shard(&key_info.account_id, &bad_arn, &shard_id)
        .await
        .unwrap_err();
    assert!(matches!(err, StorageError::TableNotFound(_)));
}

#[tokio::test]
async fn test_latest_sequence_number_empty_shard() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use extenddb_storage::StreamEngine;

    let engine = setup_engine().await;
    let (key_info, _, _dropped) = setup_stream_table(&engine, "LatestSeqEmpty").await;
    let shard_id = shard_for("any-pk", &key_info.table_id);

    let seq = engine.latest_sequence_number(&shard_id).await.unwrap();
    assert!(seq.is_none());
}

#[tokio::test]
async fn test_latest_sequence_number_after_write() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use extenddb_storage::StreamEngine;

    let engine = setup_engine().await;
    let (key_info, _, _dropped) = setup_stream_table(&engine, "LatestSeqAfterWrite").await;

    let mut item = BTreeMap::new();
    item.insert("id".to_string(), AttributeValue::S("pk-seq".to_string()));
    engine
        .put_item(
            &key_info,
            item,
            false,
            None,
            &Default::default(),
            Some(&capture(StreamViewType::NewImage)),
        )
        .await
        .unwrap();

    let shard_id = shard_for("pk-seq", &key_info.table_id);
    let seq = engine.latest_sequence_number(&shard_id).await.unwrap();
    assert!(seq.is_some());
    assert_eq!(seq.unwrap().len(), 23);
}

#[tokio::test]
async fn test_get_stream_records_returns_written_records() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use extenddb_storage::StreamEngine;

    let engine = setup_engine().await;
    let (key_info, stream_label, _dropped) = setup_stream_table(&engine, "GetStreamRecords").await;
    let arn = extenddb_storage::util::stream_arn(
        "us-east-1",
        &key_info.account_id,
        &key_info.table_name,
        &stream_label,
    );

    for i in 0..3u32 {
        let mut item = BTreeMap::new();
        item.insert("id".to_string(), AttributeValue::S("pk-read".to_string()));
        item.insert("val".to_string(), AttributeValue::N(i.to_string()));
        engine
            .put_item(
                &key_info,
                item,
                false,
                None,
                &Default::default(),
                Some(&capture(StreamViewType::NewImage)),
            )
            .await
            .unwrap();
    }

    let shard_id = stream_shard_for(
        "pk-read",
        &key_info.table_id,
        &stream_label,
        StreamViewType::NewAndOldImages,
    );
    let (records, last_seq) = engine
        .get_stream_records(&key_info.account_id, &arn, &shard_id, None, 10)
        .await
        .unwrap();

    assert_eq!(records.len(), 3);
    assert!(last_seq.is_some());
    // All records are for the same PK
    for r in &records {
        assert!(r.dynamodb.keys.contains_key("id"));
    }
}

#[tokio::test]
async fn test_get_stream_records_after_sequence_paginates() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use extenddb_storage::StreamEngine;

    let engine = setup_engine().await;
    let (key_info, stream_label, _dropped) =
        setup_stream_table(&engine, "GetStreamRecordsPaginate").await;
    let arn = extenddb_storage::util::stream_arn(
        "us-east-1",
        &key_info.account_id,
        &key_info.table_name,
        &stream_label,
    );

    for i in 0..4u32 {
        let mut item = BTreeMap::new();
        item.insert("id".to_string(), AttributeValue::S("pk-page".to_string()));
        item.insert("val".to_string(), AttributeValue::N(i.to_string()));
        engine
            .put_item(
                &key_info,
                item,
                false,
                None,
                &Default::default(),
                Some(&capture(StreamViewType::NewImage)),
            )
            .await
            .unwrap();
    }

    let shard_id = stream_shard_for(
        "pk-page",
        &key_info.table_id,
        &stream_label,
        StreamViewType::NewAndOldImages,
    );
    let (first_page, last_seq) = engine
        .get_stream_records(&key_info.account_id, &arn, &shard_id, None, 2)
        .await
        .unwrap();
    assert_eq!(first_page.len(), 2);

    let (second_page, _) = engine
        .get_stream_records(
            &key_info.account_id,
            &arn,
            &shard_id,
            last_seq.as_deref(),
            10,
        )
        .await
        .unwrap();
    assert_eq!(second_page.len(), 2);

    // No overlap
    let first_seqs: Vec<_> = first_page
        .iter()
        .map(|r| &r.dynamodb.sequence_number)
        .collect();
    let second_seqs: Vec<_> = second_page
        .iter()
        .map(|r| &r.dynamodb.sequence_number)
        .collect();
    assert!(first_seqs.iter().all(|s| !second_seqs.contains(s)));
}

#[tokio::test]
async fn test_describe_stream_returns_shards() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use extenddb_core::types::DescribeStreamInput;
    use extenddb_storage::StreamEngine;

    let engine = setup_engine().await;
    let (key_info, stream_label, _dropped) = setup_stream_table(&engine, "DescribeStream").await;
    let arn = extenddb_storage::util::stream_arn(
        "us-east-1",
        &key_info.account_id,
        &key_info.table_name,
        &stream_label,
    );

    let desc = engine
        .describe_stream(
            &key_info.account_id,
            &DescribeStreamInput {
                stream_arn: arn.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .unwrap();

    assert_eq!(desc.stream_arn, arn);
    assert_eq!(desc.table_name, key_info.table_name);
    assert_eq!(desc.shards.len(), 4); // SHARDS_PER_STREAM
    assert!(desc.last_evaluated_shard_id.is_none());
}

#[tokio::test]
async fn test_list_streams_includes_stream_enabled_table() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    use extenddb_storage::StreamEngine;

    let engine = setup_engine().await;
    let (key_info, stream_label, _dropped) = setup_stream_table(&engine, "ListStreams").await;
    let expected_arn = extenddb_storage::util::stream_arn(
        "us-east-1",
        &key_info.account_id,
        &key_info.table_name,
        &stream_label,
    );

    let (streams, _) = engine
        .list_streams(&key_info.account_id, None, 100, None)
        .await
        .unwrap();

    assert!(streams.iter().any(|s| s.stream_arn == expected_arn));
}

/// `created_at` and `ApproximateCreationDateTime` derive from one clock
/// read, and the sequence prefix is that reading or a later clamped value.
/// For every stored record `created_at_ms <= hlc_ms`, and
/// `created_at_ms / 1000` equals the record's timestamp. Covers plain
/// writes and a service-identity deletion through `delete_item`.
#[tokio::test]
async fn test_stream_record_created_at_matches_the_record_and_sequence() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let table = TestTable::new(&engine, "StreamClock", false).await;
    let view = StreamViewType::NewAndOldImages;

    for v in ["one", "two"] {
        let mut item = BTreeMap::new();
        item.insert("id".to_string(), AttributeValue::S("pk-clock".to_string()));
        item.insert("val".to_string(), AttributeValue::S(v.to_string()));
        engine
            .put_item(
                &table.key_info,
                item,
                false,
                None,
                &Default::default(),
                Some(&capture(view)),
            )
            .await
            .unwrap();
    }
    let mut key = BTreeMap::new();
    key.insert("id".to_string(), AttributeValue::S("pk-clock".to_string()));
    engine
        .delete_item(
            &table.key_info,
            &key,
            false,
            None,
            &Default::default(),
            Some(&StreamCapture {
                view_type: view,
                user_identity: Some(extenddb_core::types::UserIdentity {
                    identity_type: "Service".to_string(),
                    principal_id: "dynamodb.amazonaws.com".to_string(),
                }),
                region: Arc::from("us-east-1"),
            }),
        )
        .await
        .unwrap();

    let shard_id = shard_for("pk-clock", &table.key_info.table_id);
    let keyspace = format!("extenddb_ttl_test_account_{}", table.key_info.account_id);
    let query = format!(
        "SELECT sequence_number, created_at, record_data FROM {keyspace}.stream_records \
         WHERE shard_id = ?"
    );
    let result = engine
        .session_arc()
        .query_with_values(&query, cdrs_tokio::query_values!(shard_id.as_str()))
        .await
        .unwrap();
    let rows = result
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap_or_default();
    assert_eq!(rows.len(), 3, "two puts and one delete");
    for row in rows {
        let seq: String = row.get_r_by_name("sequence_number").unwrap();
        let created_at_ms: i64 = row.get_r_by_name("created_at").unwrap();
        let data: String = row.get_r_by_name("record_data").unwrap();
        let record: serde_json::Value = serde_json::from_str(&data).unwrap();
        let hlc_ms: i64 = seq[..13].parse().unwrap();
        let approx = record["dynamodb"]["ApproximateCreationDateTime"]
            .as_i64()
            .unwrap();
        assert!(
            created_at_ms <= hlc_ms,
            "created_at {created_at_ms} exceeds the sequence prefix {hlc_ms} in {seq}"
        );
        assert_eq!(
            created_at_ms.div_euclid(1_000),
            approx,
            "created_at {created_at_ms} and ApproximateCreationDateTime {approx} disagree"
        );
    }
}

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
    // has a sort key and TTL, and whether the request is dropped at the pause,
    // as when its client disconnects. A DeleteItem on a TTL table takes the
    // claimed path.
    let rows = [
        ("occ_write", Put, false, false, true),
        ("put_item_if_not_exists", PutIfNotExists, false, false, true),
        ("delete_item_secondary_effects", Delete, false, false, true),
        ("claimed delete, sort key", Delete, true, true, true),
        ("claimed delete, hash key", Delete, false, true, true),
        ("transaction Put", TransactPut, false, false, true),
        ("transaction Update", TransactUpdate, false, false, true),
        ("transaction Delete", TransactDelete, false, false, true),
        ("process_ttl_work_row", TtlSweep, false, true, false),
        ("process_ttl_work_row, retry", TtlRetry, false, true, false),
        ("claim_ttl_work", TtlClaim, false, true, false),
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
    for (index, (hold, write, sort_key, ttl, dropped)) in rows.into_iter().enumerate() {
        let table_name = format!("StreamUnstoredNumber{index}");
        let (key_info, stream_label) =
            setup_stream_table_in(&engine, &account_id, &table_name, sort_key).await;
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
        let held = item(&held_pk);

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
            tokio::time::timeout(std::time::Duration::from_secs(60), pause.reached())
                .await
                .unwrap_or_else(|_| panic!("{hold}: the write did not reach the pause"));
            if dropped {
                drop_write.notify_one();
                write_dropped.notified().await;
            }
            let page = match read_before_retry {
                Some(page) => page,
                None => other_write_and_read().await,
            };
            pause.release();
            page
        };
        let ((), (first_page, position)) = tokio::join!(held_write, during_hold);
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
