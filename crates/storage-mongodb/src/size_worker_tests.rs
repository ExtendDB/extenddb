// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tests for the table size worker (issue #1820).
//!
//! The live tests read a replica set URI from `EXTENDDB_TEST_MONGODB_URI`, for
//! example `mongodb://127.0.0.1:27741/?directConnection=true`. Without the
//! variable they report a skip and pass, unless
//! `EXTENDDB_TEST_MONGODB_REQUIRED` is set, as in CI. Each one works in its own
//! catalog and data databases and drops them whether it passes or fails.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use bson::{Bson, Document, doc};
use extenddb_core::types::{
    AttributeDefinition, AttributeValue, BillingMode, CreateTableInput, DescribeTableInput, Item,
    KeySchemaElement, KeyType, ScalarAttributeType, TableDescription, TableStatus,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::hooks::{ServerRuntimeHooks, ServingRegistrar};
use extenddb_storage::migrations::MigrationId;
use extenddb_storage::{CancellationToken, MetadataEngine, TableEngine, WorkerContext};
use futures::FutureExt;

use super::{
    FAIL_COLLSTATS, SIZE_REFRESH_INTERVAL, TEST_INTERVAL_MS, collstats_size,
    refresh_table_sizes_every,
};
use crate::backup_engine::BackupLiveness;
use crate::data::{data_collection_name, item_to_document};
use crate::migrations::{MongoTarget, Timing, migrate_through_for_tests, register_and_check};
use crate::{MongoCatalogStore, MongoEngine, MongoRuntimeHooks};

const ACCOUNT: &str = "123456789012";
const TABLE: &str = "sized";
const ITEMS: usize = 25;

/// The interval the PostgreSQL and SQLite workers refresh at.
#[test]
fn the_refresh_interval_is_300_seconds() {
    assert_eq!(SIZE_REFRESH_INTERVAL, Duration::from_secs(300));
}

/// MongoDB 7.0.48 reports `size` as an Int32 for 25 documents (3050) and as
/// an Int64 above 2^31 bytes (2202055800 for 2100 documents of 1 MiB).
#[test]
fn collstats_size_reads_an_int32_an_int64_and_a_double() {
    assert_eq!(collstats_size(&doc! { "size": Bson::Int32(3050) }), 3050);
    assert_eq!(
        collstats_size(&doc! { "size": Bson::Int64(2_202_055_800) }),
        2_202_055_800
    );
    assert_eq!(
        collstats_size(&doc! { "size": Bson::Double(2_202_055_800.0) }),
        2_202_055_800
    );
    assert_eq!(collstats_size(&doc! { "count": 25 }), 0);
}

/// The replica set URI, or `None` to skip. With
/// `EXTENDDB_TEST_MONGODB_REQUIRED` set a missing URI is a failure, so CI
/// cannot pass by skipping.
fn uri() -> Option<String> {
    let uri = std::env::var("EXTENDDB_TEST_MONGODB_URI")
        .ok()
        .filter(|u| !u.trim().is_empty());
    assert!(
        uri.is_some() || std::env::var_os("EXTENDDB_TEST_MONGODB_REQUIRED").is_none(),
        "EXTENDDB_TEST_MONGODB_REQUIRED is set but EXTENDDB_TEST_MONGODB_URI is not; the \
         MongoDB table size worker tests must run, not skip"
    );
    if uri.is_none() {
        eprintln!(
            "SKIP: EXTENDDB_TEST_MONGODB_URI is not set, so there is no MongoDB replica set to \
             test against."
        );
    }
    uri
}

async fn scratch_engine(uri: &str) -> MongoEngine {
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let client = mongodb::Client::with_uri_str(uri).await.expect("client");
    MongoEngine {
        client: client.clone(),
        catalog_db: client.database(&format!("t{}_cat", &tag[..12])),
        data_db: client.database(&format!("t{}_data", &tag[..12])),
        region: "us-east-1".to_owned(),
        gsi_cache: Arc::default(),
        tx_read_concern: mongodb::options::ReadConcern::snapshot(),
        backup_liveness: BackupLiveness::default(),
    }
}

/// Create `TABLE` `ACTIVE` and store `ITEMS` items in its data collection.
async fn seed(engine: &MongoEngine) {
    // A zero control-plane delay creates the table ACTIVE.
    engine
        .catalog_db
        .collection::<Document>("settings")
        .update_one(
            doc! { "_id": "control_plane_delay_seconds" },
            doc! { "$set": { "value": "0" } },
        )
        .upsert(true)
        .await
        .expect("settings");
    let key_schema = vec![KeySchemaElement {
        attribute_name: "pk".to_owned(),
        key_type: KeyType::Hash,
    }];
    let attribute_definitions = vec![AttributeDefinition {
        attribute_name: "pk".to_owned(),
        attribute_type: ScalarAttributeType::S,
    }];
    let desc = engine
        .create_table_impl(
            ACCOUNT,
            CreateTableInput {
                table_name: TABLE.to_owned(),
                key_schema: key_schema.clone(),
                attribute_definitions: attribute_definitions.clone(),
                billing_mode: Some(BillingMode::PayPerRequest),
                ..Default::default()
            },
            false,
        )
        .await
        .expect("create the table");
    assert_eq!(desc.table_status, TableStatus::Active);
    let docs: Vec<Document> = (0..ITEMS)
        .map(|i| {
            let item: Item = [
                ("pk".to_owned(), AttributeValue::S(format!("p{i}"))),
                ("payload".to_owned(), AttributeValue::S("x".repeat(100))),
            ]
            .into_iter()
            .collect();
            item_to_document(&item, &key_schema, &attribute_definitions).expect("item doc")
        })
        .collect();
    engine
        .data_db
        .collection::<Document>(&data_collection_name(&desc.table_id))
        .insert_many(docs)
        .await
        .expect("seed items");
}

/// DescribeTable until both figures are nonzero, or for 20 s.
async fn describe_once_refreshed(engine: &MongoEngine) -> TableDescription {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let d = engine
            .describe_table(
                ACCOUNT,
                DescribeTableInput {
                    table_name: TABLE.to_owned(),
                },
            )
            .await
            .expect("describe");
        if (d.item_count != 0 && d.table_size_bytes != 0) || Instant::now() >= deadline {
            return d;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn assert_refreshed(described: &TableDescription) {
    assert_eq!(described.item_count, ITEMS as i64);
    assert!(
        described.table_size_bytes > 0,
        "TableSizeBytes {}",
        described.table_size_bytes
    );
}

/// Drop the test's databases, then let a panic of the body go on.
async fn drop_after(engine: &MongoEngine, outcome: std::thread::Result<()>) {
    engine.catalog_db.drop().await.expect("drop catalog");
    engine.data_db.drop().await.expect("drop data");
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}

/// The refresh loop rewrites an `ACTIVE` table's `ItemCount` and
/// `TableSizeBytes` from its data collection. A collection this small reports
/// its `collStats` size as an Int32, which the refresh used to read as 0.
#[tokio::test]
async fn live_size_worker_refreshes_item_count_and_table_size() {
    let Some(uri) = uri() else { return };
    let engine = Arc::new(scratch_engine(&uri).await);
    let outcome = AssertUnwindSafe(async {
        seed(&engine).await;
        let shutdown = CancellationToken::new();
        let worker = tokio::spawn({
            let engine = engine.clone();
            let shutdown = shutdown.clone();
            async move {
                refresh_table_sizes_every(&engine, &shutdown, Duration::from_millis(100)).await;
            }
        });
        let described = describe_once_refreshed(&engine).await;
        shutdown.cancel();
        worker.await.expect("worker stops");
        assert_refreshed(&described);
    })
    .catch_unwind()
    .await;
    drop_after(&engine, outcome).await;
}

/// The workers `serve` spawns through the backend's runtime hooks include the
/// size worker: before it, nothing called the refresh on a MongoDB server.
/// The worker runs at a 100 ms interval here; the interval test pins the
/// production one.
#[tokio::test]
async fn live_spawn_workers_starts_the_size_worker() {
    let Some(uri) = uri() else { return };
    let engine = Arc::new(scratch_engine(&uri).await);
    let outcome = AssertUnwindSafe(async {
        let target = MongoTarget::with_databases(
            uri.clone(),
            engine.catalog_db.name(),
            engine.data_db.name(),
        );
        migrate_through_for_tests(&target, MigrationId::LATEST)
            .await
            .expect("migrate the scratch catalog");
        let registration = Arc::new(
            register_and_check(&target, "test", Timing::PRODUCTION)
                .await
                .expect("register"),
        );
        seed(&engine).await;
        let hooks = MongoRuntimeHooks {
            engine: engine.clone(),
            registration: registration.clone(),
        };
        let (_layer, reload_handle) =
            tracing_subscriber::reload::Layer::new(tracing_subscriber::EnvFilter::new("info"));
        let shutdown = CancellationToken::new();
        let ctx = WorkerContext {
            metrics: Arc::new(extenddb_core::metrics::MetricsCollector::new()),
            catalog_store: Arc::new(MongoCatalogStore::new(engine.client.clone())),
            reload_handle,
            config_log_level: "info".to_owned(),
            shutdown: shutdown.clone(),
        };
        TEST_INTERVAL_MS.store(100, Ordering::SeqCst);
        let handles = hooks.spawn_workers(&ctx).await;
        let described = describe_once_refreshed(&engine).await;
        shutdown.cancel();
        for handle in handles {
            handle.await.expect("worker stops");
        }
        ServingRegistrar::release(&*registration).await;
        assert_refreshed(&described);
    })
    .catch_unwind()
    .await;
    drop_after(&engine, outcome).await;
}

async fn describe(engine: &MongoEngine) -> TableDescription {
    engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: TABLE.to_owned(),
            },
        )
        .await
        .expect("describe")
}

/// A refresh whose `collStats` call fails returns the error and writes
/// nothing, so the table keeps the figures of its last refresh until the next
/// one succeeds. It used to write `TableSizeBytes` 0 and return Ok.
#[tokio::test]
async fn live_failed_collstats_keeps_the_stored_figures() {
    let Some(uri) = uri() else { return };
    let engine = Arc::new(scratch_engine(&uri).await);
    let outcome = AssertUnwindSafe(async {
        seed(&engine).await;
        MetadataEngine::refresh_table_size(&*engine, ACCOUNT, TABLE)
            .await
            .expect("first refresh");
        let before = describe(&engine).await;
        assert_refreshed(&before);

        let data = engine
            .data_db
            .collection::<Document>(&data_collection_name(&before.table_id));
        for _ in 0..10 {
            data.delete_one(doc! {}).await.expect("delete an item");
        }
        FAIL_COLLSTATS
            .lock()
            .expect("FAIL_COLLSTATS")
            .push(data_collection_name(&before.table_id));
        let failed = MetadataEngine::refresh_table_size(&*engine, ACCOUNT, TABLE).await;
        let after = describe(&engine).await;
        assert_eq!(
            after.item_count, ITEMS as i64,
            "ItemCount after the failed refresh"
        );
        assert_eq!(
            after.table_size_bytes, before.table_size_bytes,
            "TableSizeBytes after the failed refresh"
        );
        match failed {
            Err(StorageError::Internal(message)) => assert!(
                message.contains("Error code 50 (MaxTimeMSExpired)"),
                "{message}"
            ),
            other => panic!("the failed refresh returned {other:?}"),
        }

        MetadataEngine::refresh_table_size(&*engine, ACCOUNT, TABLE)
            .await
            .expect("refresh after the failure");
        let recovered = describe(&engine).await;
        assert_eq!(recovered.item_count, ITEMS as i64 - 10);
        assert!(
            recovered.table_size_bytes > 0 && recovered.table_size_bytes < before.table_size_bytes,
            "TableSizeBytes {} after 10 deletes, {} before",
            recovered.table_size_bytes,
            before.table_size_bytes
        );
    })
    .catch_unwind()
    .await;
    drop_after(&engine, outcome).await;
}
