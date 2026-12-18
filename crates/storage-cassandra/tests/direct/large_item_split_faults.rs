// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! What a large item's write leaves when it stops between two of its batches,
//! and what repairs it. A write whose rows do not fit one batch runs them as
//! several, in order; a test hook stops the next such write to an account
//! before one of its batches, with the earlier ones applied.

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{AttributeValue, Item, ProjectionType, TableKeyInfo};
use extenddb_storage::ReadOptions;
use extenddb_storage::backup_catalog::RestoreTargetKey;
use extenddb_storage::error::StorageError;
use extenddb_storage::{BackupCatalog, BulkLoadFile, DataEngine, RestoreEngine};
use extenddb_storage_cassandra::data::write_batches::fault::stop_split_write_before;
use futures::StreamExt;

use crate::backup_engine::{available_index_backup, unique_store};
use crate::helpers::{TestAccount, setup_engine};
use crate::large_item_support::{
    NO_INDEX, Shape, create, future_expiry, query_index, repair_markers, sized_item,
    stream_capture, table_input, ttl_queue,
};
use crate::transact_write_stream_records::records_for_keys;

fn keyspace(key_info: &TableKeyInfo) -> String {
    format!("extenddb_ttl_test_account_{}", key_info.account_id)
}

fn key_of(item: &Item) -> Item {
    ["pk", "sk"]
        .iter()
        .map(|name| ((*name).to_owned(), item[*name].clone()))
        .collect()
}

/// A claimed write on a TTL table that stops after its base row: the item is
/// stored with its claim released, its GSI row, TTL queue row and stream
/// record are missing, and the repair marker it recorded first has been handed
/// to the reconciliation outbox. The outbox pass then queues the item's
/// expiry, and no marker is left.
#[tokio::test]
async fn test_a_claimed_write_stopped_after_its_base_row_is_repaired_for_ttl() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let shape = Shape {
        gsi: true,
        stream: true,
        ttl: true,
        ..NO_INDEX
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, "LargeStopClaimed", shape).await;
    let expiry = future_expiry();
    let item = sized_item("p1", 100_000, Some("g1"), None, Some(&expiry));
    let stream = stream_capture(shape);

    // Batch 0 is the base row, which runs alone at this size.
    stop_split_write_before(&keyspace(&key_info), 1);
    let result = engine
        .put_item(
            &key_info,
            item.clone(),
            false,
            None,
            &ExpressionMaps::default(),
            stream.as_ref(),
        )
        .await;
    assert!(result.is_err(), "the stopped write answers with an error");

    let stored = engine
        .get_item(&key_info, &key_of(&item), ReadOptions::default())
        .await
        .unwrap();
    assert!(stored.as_ref() == Some(&item), "the base row landed");
    assert!(
        query_index(&engine, &key_info, "gsi1", "g", "g1")
            .await
            .is_empty()
    );
    assert!(
        records_for_keys(&engine, &key_info.account_id, &key_info.table_id, &["p1"])
            .await
            .is_empty(),
        "no stream record"
    );
    assert!(
        ttl_queue(&engine, &key_info).await.is_empty(),
        "no TTL queue row"
    );
    assert_eq!(
        repair_markers(&engine, &key_info).await,
        0,
        "the failed write handed its marker to the outbox"
    );

    // The outbox pass, and then the marker pass, which finds no marker.
    extenddb_storage_cassandra::ttl_worker::reconcile_pending_older_than(&engine, 1_000, -1)
        .await
        .expect("reconcile the outbox");
    extenddb_storage_cassandra::ttl_worker::reconcile_inflight_repairs_once(&engine)
        .await
        .expect("reconcile the markers");
    let expires: i64 = expiry.parse().unwrap();
    let queued = ttl_queue(&engine, &key_info).await;
    assert!(
        queued
            .iter()
            .any(|(key, at)| *at == expires && key.contains("p1")),
        "the outbox pass queued the expiry: {queued:?}"
    );
    assert_eq!(
        repair_markers(&engine, &key_info).await,
        0,
        "no marker after the passes"
    );

    // The claim was released, so the next write of the key goes through.
    let mut again = item.clone();
    again.insert("g".to_owned(), AttributeValue::S("g2".to_owned()));
    engine
        .put_item(
            &key_info,
            again.clone(),
            false,
            None,
            &ExpressionMaps::default(),
            None,
        )
        .await
        .expect("a later write of the key");
    assert_eq!(
        query_index(&engine, &key_info, "gsi1", "g", "g2").await,
        vec![again]
    );
}

/// An unclaimed write runs its stream record last: stopped before the record,
/// the item is stored and in both indexes, with no record.
#[tokio::test]
async fn test_an_unclaimed_write_stopped_before_its_record_has_its_index_rows() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let shape = Shape {
        gsi: true,
        lsi: Some(ProjectionType::All),
        stream: true,
        ..NO_INDEX
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, "LargeStopUnclaimed", shape).await;
    let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
    let stream = stream_capture(shape);

    // After the LWT the batches are the GSI row, the LSI row and the record.
    stop_split_write_before(&keyspace(&key_info), 2);
    let result = engine
        .put_item(
            &key_info,
            item.clone(),
            false,
            None,
            &ExpressionMaps::default(),
            stream.as_ref(),
        )
        .await;
    assert!(result.is_err(), "the stopped write answers with an error");

    let stored = engine
        .get_item(&key_info, &key_of(&item), ReadOptions::default())
        .await
        .unwrap();
    assert!(stored.as_ref() == Some(&item), "the base row landed");
    assert_eq!(
        query_index(&engine, &key_info, "gsi1", "g", "g1").await,
        vec![item.clone()]
    );
    assert_eq!(
        query_index(&engine, &key_info, "lsi1", "pk", "p1").await,
        vec![item.clone()]
    );
    assert!(
        records_for_keys(&engine, &key_info.account_id, &key_info.table_id, &["p1"])
            .await
            .is_empty(),
        "the record is the last batch"
    );
}

/// A restore load stopped after an item's base row fails, and loading the
/// file again writes the item with its index rows.
#[tokio::test]
async fn test_a_stopped_restore_load_is_completed_by_loading_the_file_again() {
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
    let store = unique_store();
    let row = available_index_backup(&engine, &account_id, "LargeSource", "nightly", &store).await;
    let (description, claim) = engine
        .claim_restore(
            &account_id,
            table_input("LargeStopLoad", shape),
            &crate::large_item_restore::registration(&row),
        )
        .await
        .expect("register the target");
    let key = RestoreTargetKey {
        account_id: account_id.clone(),
        table_name: description.table_name.clone(),
        table_id: description.table_id.clone(),
    };
    let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
    let load = |reapplying| {
        engine.bulk_load(
            &key,
            &*claim,
            BulkLoadFile {
                file_index: 0,
                start_at: 0,
                reapplying,
            },
            futures::stream::iter(vec![Ok::<Item, StorageError>(item.clone())]).boxed(),
        )
    };

    stop_split_write_before(&format!("extenddb_ttl_test_account_{account_id}"), 1);
    assert!(load(false).await.is_err(), "the stopped load fails");
    let input = table_input("LargeStopLoad", shape);
    let key_info = TableKeyInfo {
        table_name: "LargeStopLoad".to_owned(),
        account_id: account_id.clone(),
        table_id: description.table_id.clone(),
        key_schema: input.key_schema.clone(),
        base_key_schema: input.key_schema,
        attribute_definitions: input.attribute_definitions,
        ..Default::default()
    };
    assert!(
        query_index(&engine, &key_info, "gsi1", "g", "g1")
            .await
            .is_empty()
    );

    assert_eq!(load(true).await.expect("the file loaded again"), 1);
    assert_eq!(
        query_index(&engine, &key_info, "gsi1", "g", "g1").await,
        vec![item.clone()]
    );
    assert_eq!(
        query_index(&engine, &key_info, "lsi1", "pk", "p1").await,
        vec![item]
    );
}

/// A claimed delete on a TTL table keyed by `pk` alone deletes the item's
/// image, by the table and key, before its record. Stopped before the record,
/// the item is gone from the table and the GSI with no REMOVE record, and the
/// key takes a later write.
#[tokio::test]
async fn test_a_stopped_claimed_delete_on_a_hash_key_table_deletes_the_image() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let shape = Shape {
        gsi: true,
        stream: true,
        ttl: true,
        ..NO_INDEX
    };
    let engine = setup_engine().await;
    let (key_info, _guard) =
        crate::large_item_support::create_hash_only(&engine, "LargeStopClaimedHashDelete", shape)
            .await;

    let expiry = future_expiry();
    let mut item = sized_item("p1", 100_000, Some("g1"), None, Some(&expiry));
    item.remove("sk");
    let key: Item = [("pk".to_owned(), item["pk"].clone())]
        .into_iter()
        .collect();
    let stream = stream_capture(shape);
    let maps = ExpressionMaps::default();
    engine
        .put_item(&key_info, item.clone(), false, None, &maps, stream.as_ref())
        .await
        .unwrap();
    assert_eq!(
        query_index(&engine, &key_info, "gsi1", "g", "g1")
            .await
            .len(),
        1
    );

    // Batch 0 holds the tombstones and the image's delete, batch 1 the record.
    stop_split_write_before(&keyspace(&key_info), 1);
    let stopped = engine
        .delete_item(&key_info, &key, false, None, &maps, stream.as_ref())
        .await;
    assert!(stopped.is_err(), "the stopped delete answers with an error");
    assert!(
        engine
            .get_item(&key_info, &key, ReadOptions::default())
            .await
            .unwrap()
            .is_none(),
        "the image is deleted"
    );
    assert!(
        query_index(&engine, &key_info, "gsi1", "g", "g1")
            .await
            .is_empty(),
        "the GSI row is deleted"
    );
    let events: Vec<String> =
        records_for_keys(&engine, &key_info.account_id, &key_info.table_id, &["p1"])
            .await
            .into_iter()
            .map(|(_, event, _)| event)
            .collect();
    assert_eq!(events, vec!["Insert".to_owned()], "no REMOVE record");
    engine
        .put_item(&key_info, item.clone(), false, None, &maps, None)
        .await
        .expect("a later write of the key");
}

/// A delete of a 100,000-byte item on a table with indexes and a stream,
/// stopped before its first batch, answers with an error and has ended its
/// claim (with TTL) or its hold (without TTL) when it answers: the base row
/// keeps the item and no owner, and GetItem returns the item.
async fn stopped_delete_releases_its_owner(name: &str, ttl: bool) {
    let shape = Shape {
        gsi: true,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl,
        ..NO_INDEX
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let expiry = future_expiry();
    let item = sized_item(
        "p1",
        100_000,
        Some("g1"),
        Some("l1"),
        ttl.then_some(expiry.as_str()),
    );
    let stream = stream_capture(shape);
    let maps = ExpressionMaps::default();
    engine
        .put_item(&key_info, item.clone(), false, None, &maps, stream.as_ref())
        .await
        .unwrap();

    stop_split_write_before(&keyspace(&key_info), 0);
    let stopped = engine
        .delete_item(
            &key_info,
            &key_of(&item),
            false,
            None,
            &maps,
            stream.as_ref(),
        )
        .await;
    let cells = crate::large_item_fence_race::base_row_cells(&engine, &key_info).await;
    assert!(stopped.is_err(), "the stopped delete answers with an error");
    assert!(
        !cells.iter().any(|cell| cell.starts_with("prepared_txn_id")),
        "the stopped delete (TTL {ttl}) left its owner: {cells:?}"
    );
    assert_eq!(
        engine
            .get_item(&key_info, &key_of(&item), ReadOptions::default())
            .await
            .unwrap(),
        Some(item),
        "the item is stored"
    );
}

#[tokio::test]
async fn test_a_claimed_delete_stopped_before_its_first_batch_releases_its_claim() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    stopped_delete_releases_its_owner("LargeStoppedClaimedDelete", true).await;
}

#[tokio::test]
async fn test_a_held_delete_stopped_before_its_first_batch_releases_its_hold() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    stopped_delete_releases_its_owner("LargeStoppedHeldDelete", false).await;
}
