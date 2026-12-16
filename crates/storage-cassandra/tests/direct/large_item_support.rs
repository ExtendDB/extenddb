// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tables, items and checks shared by the large-item write and restore tests.
//! The sizes are those the service accepts for each table shape (measured in
//! us-east-1 on 2026-12-08, twice for each shape): 20,000, 60,000 and 100,000
//! bytes, 409,600 on a table with no LSI, 409,000 with a `KEYS_ONLY` LSI, and
//! 204,800 with an `ALL` LSI, where the LSI entry counts toward the item size
//! limit.

use cdrs_tokio::types::IntoRustByName;
use extenddb_core::expression::{Expr, ExpressionMaps, KeyCondition, PathElement};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, BillingMode, CreateTableInput, GsiInput, Item,
    KeySchemaElement, KeyType, LsiInput, Projection, ProjectionType, ScalarAttributeType,
    StreamSpecification, StreamViewType, TableKeyInfo,
};
use extenddb_storage::ReadOptions;
use extenddb_storage::{DataEngine, MetadataEngine, TableEngine};
use extenddb_storage_cassandra::CassandraEngine;

use crate::backup_engine::{activate_tables, make_gsis_synchronous};
use crate::helpers::{DropKeyspacesOnDrop, ensure_test_account, unique_test_account};
use crate::transact_write_stream_records::{capture, records_for_keys};

/// A table's secondary indexes, stream and TTL.
#[derive(Clone, Copy)]
pub(crate) struct Shape {
    /// A GSI `gsi1` on `g`, projecting every attribute.
    pub(crate) gsi: bool,
    /// Whether `gsi1` follows the system propagation delay (10 ms by default),
    /// so its rows go through the GSI queue, instead of being synchronous.
    pub(crate) gsi_queued: bool,
    /// An LSI `lsi1` on `pk` and `lk`, with this projection.
    pub(crate) lsi: Option<ProjectionType>,
    /// A `NEW_AND_OLD_IMAGES` stream.
    pub(crate) stream: bool,
    /// TTL on the attribute `ttl`.
    pub(crate) ttl: bool,
}

pub(crate) const NO_INDEX: Shape = Shape {
    gsi: false,
    gsi_queued: false,
    lsi: None,
    stream: false,
    ttl: false,
};

/// The largest item of each test, as the service bounds it for the shape.
pub(crate) fn largest(shape: Shape) -> usize {
    match shape.lsi {
        Some(ProjectionType::All) => 204_800,
        Some(_) => 409_000,
        None => 409_600,
    }
}

/// The item sizes each test writes, in bytes as the service counts them.
/// 18,000 and 26,000 bytes put two or three copies of the item in one batch
/// past Cassandra's threshold unless the budget keeps them apart.
pub(crate) fn sizes(shape: Shape) -> [usize; 6] {
    [18_000, 20_000, 26_000, 60_000, 100_000, largest(shape)]
}

/// An expiry 30 days out, so no sweep removes the item during a test.
pub(crate) fn future_expiry() -> String {
    (chrono::Utc::now().timestamp() + 30 * 86_400).to_string()
}

pub(crate) fn s(value: &str) -> AttributeValue {
    AttributeValue::S(value.to_owned())
}

fn key_element(name: &str, key_type: KeyType) -> KeySchemaElement {
    KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type,
    }
}

fn attribute(name: &str, attribute_type: ScalarAttributeType) -> AttributeDefinition {
    AttributeDefinition {
        attribute_name: name.to_owned(),
        attribute_type,
    }
}

/// The size of a string or number attribute as the service counts it: the
/// name plus the value, a number as 1 byte plus 1 per two significant digits.
fn attribute_size(name: &str, value: &AttributeValue) -> usize {
    name.len()
        + match value {
            AttributeValue::S(text) => text.len(),
            AttributeValue::N(number) => 1 + number.trim_start_matches('0').len().div_ceil(2),
            other => panic!("no size rule for {other:?}"),
        }
}

/// The length of the item's `data` padding.
pub(crate) fn data_len(item: &Item) -> usize {
    match &item["data"] {
        AttributeValue::S(data) => data.len(),
        other => panic!("data is a string, not {other:?}"),
    }
}

/// An item of exactly `size` bytes keyed `pk`, sort key 1, with `g`, `lk` and
/// `ttl` set where given, padded with the attribute `data`.
pub(crate) fn sized_item(
    pk: &str,
    size: usize,
    g: Option<&str>,
    lk: Option<&str>,
    ttl: Option<&str>,
) -> Item {
    let mut item = Item::new();
    item.insert("pk".to_owned(), s(pk));
    item.insert("sk".to_owned(), AttributeValue::N("1".to_owned()));
    if let Some(g) = g {
        item.insert("g".to_owned(), s(g));
    }
    if let Some(lk) = lk {
        item.insert("lk".to_owned(), s(lk));
    }
    if let Some(ttl) = ttl {
        item.insert("ttl".to_owned(), AttributeValue::N(ttl.to_owned()));
    }
    let used: usize = item.iter().map(|(k, v)| attribute_size(k, v)).sum();
    item.insert(
        "data".to_owned(),
        s(&"x".repeat(size - used - "data".len())),
    );
    item
}

/// A table of `shape` keyed `pk` (S) and `sk` (N).
pub(crate) fn table_input(name: &str, shape: Shape) -> CreateTableInput {
    let mut attribute_definitions = vec![
        attribute("pk", ScalarAttributeType::S),
        attribute("sk", ScalarAttributeType::N),
    ];
    if shape.gsi {
        attribute_definitions.push(attribute("g", ScalarAttributeType::S));
    }
    if shape.lsi.is_some() {
        attribute_definitions.push(attribute("lk", ScalarAttributeType::S));
    }
    CreateTableInput {
        table_name: name.to_owned(),
        key_schema: vec![
            key_element("pk", KeyType::Hash),
            key_element("sk", KeyType::Range),
        ],
        attribute_definitions,
        billing_mode: Some(BillingMode::PayPerRequest),
        global_secondary_indexes: shape.gsi.then(|| {
            vec![GsiInput {
                index_name: "gsi1".to_owned(),
                key_schema: vec![key_element("g", KeyType::Hash)],
                projection: Projection {
                    projection_type: ProjectionType::All,
                    non_key_attributes: None,
                },
                provisioned_throughput: None,
                warm_throughput: None,
            }]
        }),
        local_secondary_indexes: shape.lsi.map(|projection_type| {
            vec![LsiInput {
                index_name: "lsi1".to_owned(),
                key_schema: vec![
                    key_element("pk", KeyType::Hash),
                    key_element("lk", KeyType::Range),
                ],
                projection: Projection {
                    projection_type,
                    non_key_attributes: None,
                },
            }]
        }),
        stream_specification: shape.stream.then_some(StreamSpecification {
            stream_enabled: true,
            stream_view_type: Some(StreamViewType::NewAndOldImages),
        }),
        ..Default::default()
    }
}

/// Create a table of `shape`, active, with TTL enabled when the shape has it.
/// The guard drops the account's keyspace.
pub(crate) async fn create(
    engine: &CassandraEngine,
    name: &str,
    shape: Shape,
) -> (TableKeyInfo, DropKeyspacesOnDrop) {
    create_keyed(engine, name, shape, false).await
}

/// [`create`] for a table keyed by `pk` alone; `shape` has no LSI.
#[cfg(feature = "test-hooks")]
pub(crate) async fn create_hash_only(
    engine: &CassandraEngine,
    name: &str,
    shape: Shape,
) -> (TableKeyInfo, DropKeyspacesOnDrop) {
    assert!(shape.lsi.is_none(), "an LSI needs a sort key");
    create_keyed(engine, name, shape, true).await
}

async fn create_keyed(
    engine: &CassandraEngine,
    name: &str,
    shape: Shape,
    hash_only: bool,
) -> (TableKeyInfo, DropKeyspacesOnDrop) {
    let account_id = unique_test_account();
    ensure_test_account(engine, &account_id).await.unwrap();
    let mut input = table_input(name, shape);
    if hash_only {
        input.key_schema.retain(|key| key.attribute_name == "pk");
        input
            .attribute_definitions
            .retain(|attribute| attribute.attribute_name != "sk");
    }
    engine.create_table(&account_id, input).await.unwrap();
    activate_tables(engine).await;
    let key_info = engine.table_key_info(&account_id, name).await.unwrap();
    if shape.gsi && !shape.gsi_queued {
        make_gsis_synchronous(engine, &key_info.table_id, &["gsi1"]).await;
    }
    if shape.ttl {
        engine
            .update_ttl(&account_id, name, "ttl", true)
            .await
            .unwrap();
        engine
            .create_ttl_index(&account_id, name, "ttl")
            .await
            .unwrap();
    }
    let keyspace = format!("extenddb_ttl_test_account_{account_id}");
    (key_info, DropKeyspacesOnDrop(vec![keyspace]))
}

pub(crate) fn stream_capture(shape: Shape) -> Option<extenddb_storage::StreamCapture> {
    shape
        .stream
        .then(|| capture(StreamViewType::NewAndOldImages))
}

/// The items an index query for `value` of `attr` returns, strongly
/// consistent for the LSI.
pub(crate) async fn query_index(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    index: &str,
    attr: &str,
    value: &str,
) -> Vec<Item> {
    let key_condition = KeyCondition {
        pk_path: vec![PathElement::Attribute(attr.to_owned())],
        pk_value: Expr::Placeholder(":v".to_owned()),
        sk_condition: None,
        extra_pk_conditions: vec![],
        extra_sk_conditions: vec![],
    };
    let mut maps = ExpressionMaps::default();
    maps.values.insert(":v".to_owned(), s(value));
    engine
        .query(
            key_info,
            &key_condition,
            &maps,
            true,
            None,
            None,
            Some(index),
            ReadOptions::default(),
        )
        .await
        .unwrap()
        .0
}

/// The attributes an LSI projecting `projection` holds for `item`.
fn lsi_image(item: &Item, projection: ProjectionType) -> Item {
    match projection {
        ProjectionType::All => item.clone(),
        _ => item
            .iter()
            .filter(|(name, _)| ["pk", "sk", "lk"].contains(&name.as_str()))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect(),
    }
}

/// One pass of every GSI worker. A pass reads every account keyspace, and
/// one another test is dropping can fail it, so a failed pass is retried by
/// the caller's next round rather than failing the test.
async fn pass_gsi_workers(engine: &CassandraEngine) {
    use extenddb_storage_cassandra::workers::run_gsi_pass;
    // One partition per GSI worker (`gsi_queue::NUM_WORKERS`).
    for worker_id in 0..4 {
        let _ = run_gsi_pass(engine, worker_id).await;
    }
}

/// The TTL queue rows of the table, as `(key_data, expires_at)`.
pub(crate) async fn ttl_queue(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
) -> Vec<(String, i64)> {
    let keyspace = format!("extenddb_ttl_test_account_{}", key_info.account_id);
    let rows = engine
        .session_arc()
        .query_with_values(
            format!(
                "SELECT key_data, expires_at FROM {keyspace}.ttl_expirations \
                 WHERE table_id = ? ALLOW FILTERING"
            ),
            cdrs_tokio::query_values!(key_info.table_id.as_str()),
        )
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap_or_default();
    rows.iter()
        .map(|row| {
            (
                row.get_r_by_name("key_data").unwrap(),
                row.get_r_by_name("expires_at").unwrap(),
            )
        })
        .collect()
}

/// The TTL repair markers left in the table's account keyspace.
pub(crate) async fn repair_markers(engine: &CassandraEngine, key_info: &TableKeyInfo) -> usize {
    let keyspace = format!("extenddb_ttl_test_account_{}", key_info.account_id);
    engine
        .session_arc()
        .query(format!(
            "SELECT repair_id FROM {keyspace}.ttl_repair_inflight"
        ))
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap_or_default()
        .len()
}

/// One stream record a test expects: the event name, the new image and the
/// old image.
pub(crate) type Record<'a> = (&'a str, Option<&'a Item>, Option<&'a Item>);

fn image(data: &serde_json::Value) -> Option<Item> {
    (!data.is_null()).then(|| serde_json::from_value(data.clone()).unwrap())
}

/// The stream holds exactly `history` for `pk`, in order.
pub(crate) async fn assert_records(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    pk: &str,
    history: &[Record<'_>],
) {
    let records: Vec<(String, Option<Item>, Option<Item>)> =
        records_for_keys(engine, &key_info.account_id, &key_info.table_id, &[pk])
            .await
            .into_iter()
            .filter(|(_, _, data)| data["dynamodb"]["Keys"]["pk"]["S"] == pk)
            .map(|(_, event, data)| {
                (
                    event,
                    image(&data["dynamodb"]["NewImage"]),
                    image(&data["dynamodb"]["OldImage"]),
                )
            })
            .collect();
    let want: Vec<(String, Option<Item>, Option<Item>)> = history
        .iter()
        .map(|(event, new, old)| ((*event).to_owned(), new.cloned(), old.cloned()))
        .collect();
    let events: Vec<&str> = records.iter().map(|(event, _, _)| event.as_str()).collect();
    assert!(
        records == want,
        "the records of {pk}: got events {events:?}, want {:?}",
        history
            .iter()
            .map(|(event, _, _)| *event)
            .collect::<Vec<_>>()
    );
}

fn key_of(item: &Item) -> Item {
    ["pk", "sk"]
        .iter()
        .map(|name| ((*name).to_owned(), item[*name].clone()))
        .collect()
}

fn text<'a>(item: &'a Item, name: &str) -> &'a str {
    match &item[name] {
        AttributeValue::S(text) => text,
        other => panic!("{name} is a string, not {other:?}"),
    }
}

/// The gsi1 rows for `g`, after the queue has applied what it holds when the
/// GSI is queued: polled until `done` holds or 50 rounds pass.
async fn settled_gsi(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    shape: Shape,
    g: &str,
    done: impl Fn(&[Item]) -> bool,
) -> Vec<Item> {
    let mut found = query_index(engine, key_info, "gsi1", "g", g).await;
    for _ in 0..50 {
        if !shape.gsi_queued || done(&found) {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        pass_gsi_workers(engine).await;
        found = query_index(engine, key_info, "gsi1", "g", g).await;
    }
    found
}

/// `item` is stored, in each index of `shape` under its keys, and the stream
/// holds exactly `history` for its key.
pub(crate) async fn assert_written(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    shape: Shape,
    item: &Item,
    history: &[Record<'_>],
) {
    let pk = text(item, "pk");
    let size = data_len(item);
    let stored = engine
        .get_item(key_info, &key_of(item), ReadOptions::default())
        .await
        .unwrap();
    assert!(
        stored.as_ref() == Some(item),
        "GetItem of {pk} ({size} bytes of data)"
    );
    if shape.gsi {
        let want = vec![item.clone()];
        let found = settled_gsi(engine, key_info, shape, text(item, "g"), |rows| {
            rows == want
        })
        .await;
        assert!(found == want, "gsi1 holds {pk}: {} rows", found.len());
    }
    if let Some(projection) = shape.lsi {
        let found = query_index(engine, key_info, "lsi1", "pk", pk).await;
        assert!(
            found == vec![lsi_image(item, projection)],
            "lsi1 holds {pk} once: {} rows",
            found.len()
        );
    }
    if shape.stream {
        assert_records(engine, key_info, pk, history).await;
    }
    if shape.ttl && item.contains_key("ttl") {
        let AttributeValue::N(ttl) = &item["ttl"] else {
            panic!("ttl is a number")
        };
        let queued = ttl_queue(engine, key_info).await;
        let expiry: i64 = ttl.parse().unwrap();
        assert!(
            queued
                .iter()
                .any(|(key_data, at)| *at == expiry && key_data.contains(pk)),
            "the TTL queue holds {pk} at {expiry}: {queued:?}"
        );
        assert_eq!(
            repair_markers(engine, key_info).await,
            0,
            "no repair marker left"
        );
    }
}

/// `item` is gone from the table and from each index of `shape`, the stream
/// holds exactly `history` for its key, and no TTL queue row is left for it.
pub(crate) async fn assert_deleted(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    shape: Shape,
    item: &Item,
    history: &[Record<'_>],
) {
    let pk = text(item, "pk");
    let stored = engine
        .get_item(key_info, &key_of(item), ReadOptions::default())
        .await
        .unwrap();
    assert!(stored.is_none(), "GetItem of deleted {pk}");
    if shape.gsi {
        let found = settled_gsi(engine, key_info, shape, text(item, "g"), |rows| {
            rows.is_empty()
        })
        .await;
        assert!(
            found.is_empty(),
            "gsi1 still holds deleted {pk}: {} rows",
            found.len()
        );
    }
    if shape.lsi.is_some() {
        let found = query_index(engine, key_info, "lsi1", "pk", pk).await;
        assert!(
            found.is_empty(),
            "lsi1 still holds deleted {pk}: {} rows",
            found.len()
        );
    }
    if shape.stream {
        assert_records(engine, key_info, pk, history).await;
    }
    if shape.ttl {
        let queued = ttl_queue(engine, key_info).await;
        assert!(
            !queued
                .iter()
                .any(|(key_data, _)| key_data.contains(&format!("\"{pk}\""))),
            "the TTL queue still holds deleted {pk}: {queued:?}"
        );
    }
}
