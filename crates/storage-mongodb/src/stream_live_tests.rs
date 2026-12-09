// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Live MongoDB tests for the stream lifecycle: a disable closes the stream,
//! an enable creates a new one, of two overlapping stream changes exactly
//! one is applied, a deleted table keeps its stream, and writes racing a
//! close stay inside the closed shards.
//!
//! They need a replica set and read its URI from `EXTENDDB_TEST_MONGODB_URI`
//! (for example `mongodb://127.0.0.1:27482/?directConnection=true`). They are
//! `#[ignore]`d so `cargo test --lib` passes without one; run them one at a
//! time with `cargo test -p extenddb-storage-mongodb --lib -- --ignored
//! --test-threads=1 stream_lifecycle::live_tests::`, as
//! `devtools/run-mongodb-tests` does.
//! Each test uses its own catalog and data databases and drops them.

use std::sync::Arc;

use futures::TryStreamExt;
use mongodb::bson::{Document, doc};

use extenddb_core::types::{
    AttributeDefinition, BillingMode, CreateTableInput, DescribeStreamInput, DescribeTableInput,
    KeySchemaElement, KeyType, ScalarAttributeType, StreamSpecification, StreamStatus,
    StreamViewType, TableDescription,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{StreamEngine, TableEngine};

use crate::MongoEngine;

const ACCOUNT: &str = "123456789012";

fn uri() -> String {
    std::env::var("EXTENDDB_TEST_MONGODB_URI").expect(
        "set EXTENDDB_TEST_MONGODB_URI to a MongoDB replica set, e.g. \
         mongodb://127.0.0.1:27482/?directConnection=true",
    )
}

async fn engine() -> MongoEngine {
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let client = mongodb::Client::with_uri_str(uri()).await.expect("client");
    let engine = MongoEngine {
        client: client.clone(),
        catalog_db: client.database(&format!("s{}_cat", &tag[..12])),
        data_db: client.database(&format!("s{}_data", &tag[..12])),
        region: "us-east-1".to_owned(),
        gsi_cache: Arc::default(),
        tx_read_concern: mongodb::options::ReadConcern::snapshot(),
        backup_liveness: crate::backup_engine::BackupLiveness::default(),
    };
    engine
        .catalog_db
        .collection::<Document>("settings")
        .insert_one(doc! { "_id": "control_plane_delay_seconds", "value": "0" })
        .await
        .expect("settings");
    engine
}

async fn finish(engine: MongoEngine) {
    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
}

async fn stream_table(engine: &MongoEngine, name: &str) -> TableDescription {
    engine
        .create_table_impl(
            ACCOUNT,
            CreateTableInput {
                table_name: name.to_owned(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".to_owned(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".to_owned(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                stream_specification: Some(StreamSpecification {
                    stream_enabled: true,
                    stream_view_type: Some(StreamViewType::KeysOnly),
                }),
                ..Default::default()
            },
            false,
        )
        .await
        .expect("create")
}

fn set_stream(name: &str, spec: serde_json::Value) -> extenddb_core::types::UpdateTableInput {
    serde_json::from_value(serde_json::json!({"TableName": name, "StreamSpecification": spec}))
        .expect("input")
}

/// PutItem of item `pk` into table `name` with its stream record.
async fn put(engine: &MongoEngine, name: &str, pk: &str) -> Result<(), StorageError> {
    use extenddb_core::types::AttributeValue;
    use extenddb_storage::DataEngine;
    let key_info = engine.table_key_info(ACCOUNT, name).await?;
    let item = [("pk".to_owned(), AttributeValue::S(pk.to_owned()))]
        .into_iter()
        .collect();
    let capture = extenddb_storage::StreamCapture {
        view_type: StreamViewType::KeysOnly,
        user_identity: None,
        region: Arc::from("us-east-1"),
    };
    engine
        .put_item(
            &key_info,
            item,
            false,
            None,
            &extenddb_core::expression::ExpressionMaps::default(),
            Some(&capture),
        )
        .await
        .map(|_| ())
}

async fn describe_stream(
    engine: &MongoEngine,
    arn: &str,
) -> extenddb_core::types::StreamDescription {
    engine
        .describe_stream(
            ACCOUNT,
            &DescribeStreamInput {
                stream_arn: arn.to_owned(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .expect("describe stream")
}

/// Of two stream changes fired at the same instant, one is applied and the
/// other refused; the table ends with one stream enabled and four open
/// shards, and every other shard closed.
async fn overlapping_pair(
    engine: &MongoEngine,
    name: &str,
    a: serde_json::Value,
    b: serde_json::Value,
) -> (usize, usize) {
    let (ra, rb) = tokio::join!(
        engine.update_table(ACCOUNT, set_stream(name, a)),
        engine.update_table(ACCOUNT, set_stream(name, b)),
    );
    let ok = [&ra, &rb].iter().filter(|r| r.is_ok()).count();
    let refused = [&ra, &rb]
        .iter()
        .filter(|r| {
            matches!(
                r,
                Err(StorageError::Validation(_)) | Err(StorageError::TableNotActive(_))
            )
        })
        .count();
    for r in [&ra, &rb] {
        if let Err(e) = r {
            assert!(
                matches!(
                    e,
                    StorageError::Validation(_) | StorageError::TableNotActive(_)
                ),
                "{e:?}"
            );
        }
    }
    (ok, refused)
}

async fn audit(engine: &MongoEngine, name: &str) {
    let table = engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: name.to_owned(),
            },
        )
        .await
        .expect("describe table");
    let (listed, _) = engine
        .list_streams(ACCOUNT, Some(name), 100, None)
        .await
        .expect("list");
    let mut enabled = 0;
    for s in &listed {
        let d = describe_stream(engine, &s.stream_arn).await;
        let open = d
            .shards
            .iter()
            .filter(|x| x.sequence_number_range.ending_sequence_number.is_none())
            .count();
        match d.stream_status {
            StreamStatus::Enabled => {
                enabled += 1;
                assert_eq!(d.shards.len(), 4, "{}", s.stream_arn);
                assert_eq!(open, 4, "an enabled stream has every shard open");
                assert_eq!(
                    table.latest_stream_arn.as_deref(),
                    Some(s.stream_arn.as_str())
                );
            }
            _ => assert_eq!(open, 0, "a disabled stream has every shard closed"),
        }
    }
    let spec_enabled = table
        .stream_specification
        .as_ref()
        .is_some_and(|s| s.stream_enabled);
    assert_eq!(enabled, usize::from(spec_enabled));
}

#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_stream_overlapping_changes_apply_exactly_one() {
    let engine = engine().await;
    let name = "overlap";
    stream_table(&engine, name).await;
    let disable = serde_json::json!({"StreamEnabled": false});
    let enable = serde_json::json!({"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"});
    let mut applied = 0;
    let mut refused = 0;
    for round in 0..10 {
        // Alternate the pairs so both orders and both mixes are exercised.
        let (a, b) = match round % 3 {
            0 => (disable.clone(), disable.clone()),
            1 => (enable.clone(), disable.clone()),
            _ => (disable.clone(), enable.clone()),
        };
        let (ok, no) = overlapping_pair(&engine, name, a, b).await;
        assert_eq!(
            (ok, no),
            (1, 1),
            "round {round}: exactly one change applies"
        );
        applied += ok;
        refused += no;
        audit(&engine, name).await;
        // Bring the table back to enabled for the next round.
        let _ = engine
            .update_table(ACCOUNT, set_stream(name, enable.clone()))
            .await;
        audit(&engine, name).await;
    }
    assert_eq!((applied, refused), (10, 10));
    finish(engine).await;
}

#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_stream_disable_closes_and_enable_replaces() {
    let engine = engine().await;
    let desc = stream_table(&engine, "lifecycle").await;
    let old = desc.latest_stream_arn.expect("arn");
    engine
        .update_table(
            ACCOUNT,
            set_stream("lifecycle", serde_json::json!({"StreamEnabled": false})),
        )
        .await
        .expect("disable");
    let closed = describe_stream(&engine, &old).await;
    assert!(matches!(closed.stream_status, StreamStatus::Disabled));
    assert_eq!(closed.stream_view_type, StreamViewType::KeysOnly);
    assert!(
        closed
            .shards
            .iter()
            .all(|x| x.sequence_number_range.ending_sequence_number.is_some())
    );
    let re = engine
        .update_table(
            ACCOUNT,
            set_stream(
                "lifecycle",
                serde_json::json!({"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}),
            ),
        )
        .await
        .expect("enable");
    let new = re.latest_stream_arn.expect("new arn");
    assert_ne!(new, old);
    let d = describe_stream(&engine, &new).await;
    assert!(matches!(d.stream_status, StreamStatus::Enabled));
    assert_eq!(d.stream_view_type, StreamViewType::NewImage);
    audit(&engine, "lifecycle").await;
    finish(engine).await;
}

/// DeleteTable keeps the table's stream: DescribeStream answers DISABLED
/// with the table's name and every shard closed, GetShardIterator accepts
/// its shards, and once the name is used again ListStreams lists the new
/// stream first. The retention sweep removes it, shards included, once the
/// window has passed.
#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_stream_of_a_deleted_table_stays_until_the_sweep() {
    use extenddb_core::types::DeleteTableInput;
    let engine = engine().await;
    let first = stream_table(&engine, "gone").await;
    let old = first.latest_stream_arn.expect("arn");
    put(&engine, "gone", "a").await.expect("put");
    let delete = DeleteTableInput {
        table_name: "gone".to_owned(),
    };
    engine
        .delete_table(ACCOUNT, delete.clone())
        .await
        .expect("delete");
    let d = describe_stream(&engine, &old).await;
    assert!(matches!(d.stream_status, StreamStatus::Disabled));
    assert_eq!(d.table_name, "gone");
    assert_eq!(d.shards.len(), 4);
    let mut read = 0;
    for s in &d.shards {
        assert!(s.sequence_number_range.ending_sequence_number.is_some());
        engine
            .validate_shard(ACCOUNT, &old, &s.shard_id)
            .await
            .expect("a shard of the deleted table's stream");
        read += engine
            .get_stream_records(ACCOUNT, &old, &s.shard_id, None, 100)
            .await
            .expect("records of the deleted table's stream")
            .0
            .len();
    }
    assert_eq!(read, 1, "the record written before the delete");

    let new = stream_table(&engine, "gone")
        .await
        .latest_stream_arn
        .expect("new arn");
    async fn listed(engine: &MongoEngine) -> Vec<String> {
        let (page, _) = engine
            .list_streams(ACCOUNT, Some("gone"), 100, None)
            .await
            .expect("list");
        page.into_iter().map(|s| s.stream_arn).collect()
    }
    assert_eq!(listed(&engine).await, [new.clone(), old.clone()]);
    assert!(matches!(
        describe_stream(&engine, &new).await.stream_status,
        StreamStatus::Enabled
    ));

    engine
        .catalog_db
        .collection::<Document>("deleted_table_streams")
        .update_many(
            doc! {},
            doc! { "$set": { "deleted_at": mongodb::bson::DateTime::from_millis(0) } },
        )
        .await
        .expect("age the kept stream");
    engine
        .cleanup_expired_stream_records(24)
        .await
        .expect("sweep");
    let swept = engine
        .describe_stream(
            ACCOUNT,
            &DescribeStreamInput {
                stream_arn: old.clone(),
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .expect_err("swept");
    assert!(matches!(swept, StorageError::TableNotFound(_)), "{swept:?}");
    assert_eq!(listed(&engine).await, [new]);
    let left = engine
        .data_db
        .collection::<Document>("stream_shards")
        .count_documents(doc! { "table_id": &first.table_id })
        .await
        .expect("count");
    assert_eq!(left, 0);
    engine
        .delete_table(ACCOUNT, delete)
        .await
        .expect("clean up");
    finish(engine).await;
}

/// Deleting the account removes its deleted tables' streams, shards and
/// records included, so an account created again under the id finds none.
#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_stream_deleting_the_account_removes_its_deleted_tables_streams() {
    use extenddb_core::types::DeleteTableInput;
    use extenddb_storage::management_store::ManagementStore;
    let engine = engine().await;
    let store =
        crate::MongoCatalogStore::on_database(engine.client.clone(), engine.catalog_db.clone())
            .with_data_database_for_tests(engine.data_db.clone());
    store
        .create_account(ACCOUNT, "acct")
        .await
        .expect("account");
    let table = stream_table(&engine, "gone").await;
    let arn = table.latest_stream_arn.expect("arn");
    engine
        .delete_table(
            ACCOUNT,
            DeleteTableInput {
                table_name: "gone".to_owned(),
            },
        )
        .await
        .expect("delete");
    store.delete_account(ACCOUNT).await.expect("delete account");
    store
        .create_account(ACCOUNT, "acct")
        .await
        .expect("account again");

    let (listed, _) = engine
        .list_streams(ACCOUNT, None, 100, None)
        .await
        .expect("list");
    assert!(listed.is_empty(), "{listed:?}");
    let err = engine
        .describe_stream(
            ACCOUNT,
            &DescribeStreamInput {
                stream_arn: arn,
                limit: None,
                exclusive_start_shard_id: None,
            },
        )
        .await
        .expect_err("gone");
    assert!(matches!(err, StorageError::TableNotFound(_)), "{err:?}");
    for (db, coll) in [
        (&engine.catalog_db, "deleted_table_streams"),
        (&engine.data_db, "stream_shards"),
    ] {
        let left = db
            .collection::<Document>(coll)
            .count_documents(doc! {})
            .await
            .expect("count");
        assert_eq!(left, 0, "{coll}");
    }
    finish(engine).await;
}

/// Eight writers put items into table `name` while `change` runs, and for
/// 500 ms after it; errors are expected once the change lands.
async fn race_writes(
    engine: &MongoEngine,
    name: &str,
    change: impl std::future::Future<Output = ()>,
) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let stop = AtomicBool::new(false);
    let writer = |w: usize| {
        let stop = &stop;
        async move {
            let mut i = 0;
            while !stop.load(Ordering::Relaxed) {
                let _ = put(engine, name, &format!("w{w}-{i}")).await;
                i += 1;
            }
        }
    };
    let changer = async {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        change.await;
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        stop.store(true, Ordering::Relaxed);
    };
    futures::future::join(changer, futures::future::join_all((0..8).map(writer))).await;
}

/// Every shard of table `table_id` with an ending holds no record above it.
async fn assert_no_record_above_an_ending(engine: &MongoEngine, table_id: &str) -> usize {
    let shards: Vec<Document> = engine
        .data_db
        .collection::<Document>("stream_shards")
        .find(doc! { "table_id": table_id })
        .await
        .expect("shards")
        .try_collect()
        .await
        .expect("shards");
    let mut closed = 0;
    for shard in &shards {
        let Ok(ending) = shard.get_str("ending_sequence_number") else {
            continue;
        };
        closed += 1;
        let id = shard.get_str("shard_id").expect("shard id");
        let above = engine
            .data_db
            .collection::<Document>("stream_records")
            .count_documents(doc! { "shard_id": id, "sequence_number": { "$gt": ending } })
            .await
            .expect("count");
        assert_eq!(above, 0, "records above {id}'s ending {ending}");
    }
    closed
}

/// PutItem calls racing DeleteTable leave no record above its shard's
/// `EndingSequenceNumber` and no data collection of the deleted table.
#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_stream_puts_racing_delete_table_stay_in_the_closed_shards() {
    use extenddb_core::types::DeleteTableInput;
    let engine = engine().await;
    for round in 0..3 {
        let name = format!("race{round}");
        let table = stream_table(&engine, &name).await;
        race_writes(&engine, &name, async {
            engine
                .delete_table(
                    ACCOUNT,
                    DeleteTableInput {
                        table_name: name.clone(),
                    },
                )
                .await
                .expect("delete");
        })
        .await;
        assert_eq!(
            assert_no_record_above_an_ending(&engine, &table.table_id).await,
            4
        );
        let collections = engine
            .data_db
            .list_collection_names()
            .await
            .expect("collections");
        let data = crate::data::data_collection_name(&table.table_id);
        assert!(
            !collections.contains(&data),
            "round {round}: {data} is left"
        );
    }
    finish(engine).await;
}

/// PutItem calls racing a stream disable leave no record above the closed
/// shards' `EndingSequenceNumber`: a write that read a shard open draws its
/// sequence number from the counter the close writes, so one of the two runs
/// again.
#[tokio::test]
#[ignore = "needs a MongoDB replica set in EXTENDDB_TEST_MONGODB_URI"]
async fn live_stream_puts_racing_a_disable_stay_in_the_closed_shards() {
    let engine = engine().await;
    let table = stream_table(&engine, "racedisable").await;
    for _ in 0..3 {
        race_writes(&engine, "racedisable", async {
            engine
                .update_table(
                    ACCOUNT,
                    set_stream("racedisable", serde_json::json!({"StreamEnabled": false})),
                )
                .await
                .expect("disable");
        })
        .await;
        assert_no_record_above_an_ending(&engine, &table.table_id).await;
        engine
            .update_table(
                ACCOUNT,
                set_stream(
                    "racedisable",
                    serde_json::json!({"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}),
                ),
            )
            .await
            .expect("enable");
    }
    finish(engine).await;
}
