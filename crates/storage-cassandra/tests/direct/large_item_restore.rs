// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Direct integration tests for restores of large items into Cassandra.
//!
//! A restore writes each item's base row and its GSI and LSI rows at one write
//! timestamp. The base row and a GSI row that projects the item are on two
//! partition keys, so one batch of both is refused past Cassandra's
//! `batch_size_fail_threshold` (50 KiB by default), and the restore then fails
//! and removes its target. The sizes are those of `large_item_support`, which the
//! service accepts for each shape.

use std::time::Duration;

use extenddb_core::types::{AttributeValue, Item, ProjectionType, TableKeyInfo, TableStatus};
use extenddb_storage::ReadOptions;
use extenddb_storage::backup_catalog::{
    BackupRow, RestoreRegistrationRow, RestoreTargetKey, UNOWNED_GENERATION,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::{
    BackupCatalog, BulkLoadFile, DataEngine, JobPermit, LegacyBackupReader, RestoreEngine,
    RestoreTableOverrides, TableEngine,
};
use extenddb_storage_cassandra::CassandraEngine;
use futures::StreamExt;

use crate::backup_engine::{available_index_backup, restore, unique_store, wait_active};
use crate::helpers::{TestAccount, setup_engine};
use crate::large_item_support::{NO_INDEX, Shape, query_index, sized_item, sizes, table_input};

/// The registration a store-backed restore of `row` writes.
pub(crate) fn registration(row: &BackupRow) -> RestoreRegistrationRow {
    RestoreRegistrationRow {
        backup: row.key(),
        source_table_arn: format!(
            "arn:aws:dynamodb:us-east-1:{}:table/{}",
            row.account_id, row.table_name
        ),
        restore_date_time: row.created_at,
        store: row.store.clone(),
        spool_host: None,
        owner_generation: UNOWNED_GENERATION,
    }
}

/// One item of each size of `shape`, with the index keys it has.
fn items_of(shape: Shape) -> Vec<Item> {
    sizes(shape)
        .into_iter()
        .map(|size| {
            sized_item(
                &format!("p{size}"),
                size,
                shape.gsi.then_some(format!("g{size}").as_str()),
                shape.lsi.is_some().then_some(format!("l{size}").as_str()),
                None,
            )
        })
        .collect()
}

/// Every item of `items` is in the table and in each index of `shape`.
async fn assert_restored(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    shape: Shape,
    items: &[Item],
) {
    for item in items {
        let AttributeValue::S(pk) = &item["pk"] else {
            panic!("pk is a string")
        };
        let mut key = Item::new();
        key.insert("pk".to_owned(), item["pk"].clone());
        key.insert("sk".to_owned(), item["sk"].clone());
        let stored = engine
            .get_item(key_info, &key, ReadOptions::default())
            .await
            .unwrap();
        assert!(
            stored.as_ref() == Some(item),
            "the restored base row of {pk}"
        );
        if shape.gsi {
            let AttributeValue::S(g) = &item["g"] else {
                panic!("g is a string")
            };
            let found = query_index(engine, key_info, "gsi1", "g", g).await;
            assert!(
                found == vec![item.clone()],
                "the restored gsi1 row of {pk}: {}",
                found.len()
            );
        }
        if shape.lsi.is_some() {
            let found = query_index(engine, key_info, "lsi1", "pk", pk).await;
            assert!(
                found == vec![item.clone()],
                "the restored lsi1 row of {pk}: {}",
                found.len()
            );
        }
    }
}

/// A store-backed restore's load of one data file holding a large item of
/// each size writes every item with its index rows.
async fn bulk_load_large_items(target: &str, shape: Shape) {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let engine = setup_engine().await;
    let account = TestAccount::new(&engine, "extenddb_ttl_test").await;
    let account_id = account.account_id.clone();
    let store = unique_store();
    let row = available_index_backup(&engine, &account_id, "LargeSource", "nightly", &store).await;
    let (description, claim) = engine
        .claim_restore(&account_id, table_input(target, shape), &registration(&row))
        .await
        .expect("register the target");
    let key = RestoreTargetKey {
        account_id: account_id.clone(),
        table_name: description.table_name.clone(),
        table_id: description.table_id.clone(),
    };
    let items = items_of(shape);
    let applied = engine
        .bulk_load(
            &key,
            &*claim,
            BulkLoadFile {
                file_index: 0,
                start_at: 0,
                reapplying: false,
            },
            futures::stream::iter(items.clone().into_iter().map(Ok::<Item, StorageError>)).boxed(),
        )
        .await;
    assert!(
        applied
            .as_ref()
            .is_ok_and(|applied| *applied == items.len() as u64),
        "bulk_load of large items: {applied:?}"
    );
    // The target is still CREATING, which `table_key_info` does not serve.
    let input = table_input(target, shape);
    let key_info = TableKeyInfo {
        table_name: target.to_owned(),
        account_id: account_id.clone(),
        table_id: description.table_id.clone(),
        key_schema: input.key_schema.clone(),
        base_key_schema: input.key_schema,
        attribute_definitions: input.attribute_definitions,
        ..Default::default()
    };
    assert_restored(&engine, &key_info, shape, &items).await;
}

#[tokio::test]
async fn test_bulk_load_of_large_items_with_a_gsi_and_an_all_lsi() {
    let shape = Shape {
        gsi: true,
        lsi: Some(ProjectionType::All),
        ..NO_INDEX
    };
    bulk_load_large_items("LargeLoadGsiLsi", shape).await;
}

#[tokio::test]
async fn test_bulk_load_of_large_items_with_a_gsi() {
    let shape = Shape {
        gsi: true,
        ..NO_INDEX
    };
    bulk_load_large_items("LargeLoadGsi", shape).await;
}

/// A restore of an in-catalog backup copies each large item through the same
/// write, and the target goes ACTIVE with every item and index row.
#[tokio::test]
async fn test_in_catalog_restore_of_large_items_with_a_gsi_and_an_all_lsi() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let shape = Shape {
        gsi: true,
        lsi: Some(ProjectionType::All),
        ..NO_INDEX
    };
    let engine = setup_engine().await;
    let account = TestAccount::new(&engine, "extenddb_ttl_test").await;
    let account_id = account.account_id.clone();
    engine
        .create_table(&account_id, table_input("LargeCopySource", shape))
        .await
        .unwrap();
    crate::backup_engine::activate_tables(&engine).await;
    let source = engine
        .table_key_info(&account_id, "LargeCopySource")
        .await
        .unwrap();
    crate::backup_engine::make_gsis_synchronous(&engine, &source.table_id, &["gsi1"]).await;
    let items = items_of(shape);
    for item in &items {
        engine
            .put_item(
                &source,
                item.clone(),
                false,
                None,
                &Default::default(),
                None,
            )
            .await
            .expect("seed a large item");
    }
    let backup = engine
        .create(
            &account_id,
            "LargeCopySource",
            "large",
            JobPermit::detached(),
        )
        .await
        .expect("create backup");
    let restored = restore(
        &engine,
        &account_id,
        &backup.backup_arn,
        "LargeCopyTarget",
        &RestoreTableOverrides::default(),
    )
    .await
    .expect("restore");
    assert_eq!(restored.table_status, TableStatus::Creating);
    wait_active(
        &engine,
        &account_id,
        "LargeCopyTarget",
        Duration::from_secs(120),
    )
    .await;
    let key_info = engine
        .table_key_info(&account_id, "LargeCopyTarget")
        .await
        .expect("target key info");
    assert_restored(&engine, &key_info, shape, &items).await;
}
