// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! What other requests see while a large item's write is between two of its
//! batches, what a delete that stops between two batches leaves, and the
//! order and timestamps of a split write's batches. A test hook stops or
//! pauses the next split write to an account before one of its batches.

use cdrs_tokio::types::IntoRustByName;
use extenddb_core::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::metrics::MetricsCollector;
use extenddb_core::types::{AttributeValue, Item, ProjectionType, TableKeyInfo};
use extenddb_storage::DataEngine;
use extenddb_storage::ReadOptions;
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::data::write_batches::fault::{
    disarm, pause_split_write_before, stop_split_write_before,
};

use crate::helpers::setup_engine;
use crate::large_item_support::{
    NO_INDEX, Shape, assert_deleted, assert_written, create, future_expiry, query_index, s,
    sized_item, stream_capture,
};

fn keyspace(key_info: &TableKeyInfo) -> String {
    format!("extenddb_ttl_test_account_{}", key_info.account_id)
}

fn key_of(item: &Item) -> Item {
    ["pk", "sk"]
        .iter()
        .map(|name| ((*name).to_owned(), item[*name].clone()))
        .collect()
}

/// The rows of `cql` (no bound values), as a count.
async fn count(engine: &CassandraEngine, cql: String) -> usize {
    engine
        .session_arc()
        .query(cql)
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap_or_default()
        .len()
}

/// The `WRITETIME(item_data)` values of `table` in the test keyspace.
async fn writetimes(engine: &CassandraEngine, key_info: &TableKeyInfo, table: &str) -> Vec<i64> {
    let rows = engine
        .session_arc()
        .query(format!(
            "SELECT WRITETIME(item_data) AS stamp FROM {}.{table}",
            keyspace(key_info)
        ))
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap_or_default();
    rows.iter()
        .map(|row| row.get_r_by_name("stamp").unwrap())
        .collect()
}

/// The data table name of index `name` of the table.
async fn index_table(engine: &CassandraEngine, key_info: &TableKeyInfo, name: &str) -> String {
    let rows = engine
        .session_arc()
        .query_with_values(
            format!(
                "SELECT index_id FROM {}.indexes WHERE table_id = ? AND index_name = ?",
                engine.catalog_keyspace()
            ),
            cdrs_tokio::query_values!(key_info.table_id.as_str(), name),
        )
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap();
    let id: String = rows[0].get_r_by_name("index_id").unwrap();
    extenddb_storage_cassandra::data::ddl::index_table_name(&id)
}

/// A large delete on a table without TTL holds the row, then removes the
/// image with its index tombstones and GSI queue rows in one batch. Stopped
/// before that batch, the item is still stored with its index rows, and the
/// client's retry deletes it from the table and both indexes with one REMOVE
/// record.
#[tokio::test]
async fn test_a_stopped_unclaimed_delete_is_finished_by_its_retry() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let shape = Shape {
        gsi: true,
        gsi_queued: true,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: false,
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, "LargeStopDelete", shape).await;
    let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
    let stream = stream_capture(shape);
    let maps = ExpressionMaps::default();
    engine
        .put_item(&key_info, item.clone(), false, None, &maps, stream.as_ref())
        .await
        .unwrap();
    let insert = ("Insert", Some(&item), None);
    assert_written(&engine, &key_info, shape, &item, &[insert]).await;

    // Batch 0 holds the tombstones, the GSI queue row and the image's delete.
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
    assert!(stopped.is_err(), "the stopped delete answers with an error");
    let stored = engine
        .get_item(&key_info, &key_of(&item), ReadOptions::default())
        .await
        .unwrap();
    assert!(stored.as_ref() == Some(&item), "the item is still stored");

    let retried = engine
        .delete_item(
            &key_info,
            &key_of(&item),
            true,
            None,
            &maps,
            stream.as_ref(),
        )
        .await
        .unwrap();
    assert!(
        retried.as_ref() == Some(&item),
        "the retry deletes the item"
    );
    let remove = ("Remove", None, Some(&item));
    assert_deleted(&engine, &key_info, shape, &item, &[insert, remove]).await;
}

/// A claimed delete on a TTL table deletes the item's image before its record
/// and the row. Stopped before the record, the item is gone from the table
/// and both indexes with no REMOVE record, and the key takes a later write.
#[tokio::test]
async fn test_a_stopped_claimed_delete_leaves_no_index_rows() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let shape = Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: true,
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, "LargeStopClaimedDelete", shape).await;
    let expiry = future_expiry();
    let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), Some(&expiry));
    let stream = stream_capture(shape);
    let maps = ExpressionMaps::default();
    engine
        .put_item(&key_info, item.clone(), false, None, &maps, stream.as_ref())
        .await
        .unwrap();
    let insert = ("Insert", Some(&item), None);

    // Batch 0 holds the tombstones and the image's delete, batch 1 the record.
    stop_split_write_before(&keyspace(&key_info), 1);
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
    assert!(stopped.is_err(), "the stopped delete answers with an error");
    assert_deleted(&engine, &key_info, shape, &item, &[insert]).await;

    let retried = engine
        .delete_item(
            &key_info,
            &key_of(&item),
            true,
            None,
            &maps,
            stream.as_ref(),
        )
        .await
        .unwrap();
    assert!(retried.is_none(), "the retry finds no item");
    engine
        .put_item(&key_info, item.clone(), false, None, &maps, None)
        .await
        .expect("a later write of the key");
}

/// An unclaimed write runs its index rows before its GSI queue rows: stopped
/// between them, the LSI row is written and the queue holds nothing.
#[tokio::test]
async fn test_index_rows_run_before_gsi_queue_rows() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let shape = Shape {
        gsi: true,
        gsi_queued: true,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: false,
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, "LargeQueueOrder", shape).await;
    let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
    stop_split_write_before(&keyspace(&key_info), 1);
    let stream = stream_capture(shape);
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
    assert_eq!(
        query_index(&engine, &key_info, "lsi1", "pk", "p1").await,
        vec![item.clone()],
        "the LSI row runs first"
    );
    // A partition left with only its static column reads as a row with no id.
    let queued = engine
        .session_arc()
        .query(format!(
            "SELECT id FROM {}.gsi_pending",
            keyspace(&key_info)
        ))
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap_or_default()
        .iter()
        .filter(|row| {
            let id: Result<uuid::Uuid, _> = row.get_r_by_name("id");
            id.is_ok()
        })
        .count();
    assert_eq!(queued, 0, "the GSI queue row runs after the index rows");
}

/// A claimed write within the budget is one batch: it records no repair
/// marker, so it leaves one reconciliation outbox row, its own.
#[tokio::test]
async fn test_a_small_claimed_write_records_no_marker() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let shape = Shape {
        stream: true,
        ttl: true,
        ..NO_INDEX
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, "SmallClaimed", shape).await;
    let expiry = future_expiry();
    let item = sized_item("p1", 1_000, None, None, Some(&expiry));
    let stream = stream_capture(shape);
    engine
        .put_item(
            &key_info,
            item,
            false,
            None,
            &ExpressionMaps::default(),
            stream.as_ref(),
        )
        .await
        .unwrap();
    let outbox = count(
        &engine,
        format!(
            "SELECT id FROM {}.ttl_reconcile_pending",
            keyspace(&key_info)
        ),
    )
    .await;
    assert_eq!(outbox, 1, "one outbox row, the write's own");
}

/// Every batch of a claimed split write carries the timestamp pinned after
/// its claim: the base row, the GSI row and the LSI row have one write time.
#[tokio::test]
async fn test_every_batch_of_a_claimed_split_write_carries_its_timestamp() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let shape = Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: true,
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, "LargeStamps", shape).await;
    let expiry = future_expiry();
    let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), Some(&expiry));
    let stream = stream_capture(shape);
    engine
        .put_item(
            &key_info,
            item,
            false,
            None,
            &ExpressionMaps::default(),
            stream.as_ref(),
        )
        .await
        .unwrap();
    let base = format!("items_{}", key_info.table_id.replace('-', "_"));
    let mut stamps = writetimes(&engine, &key_info, &base).await;
    stamps.extend(
        writetimes(
            &engine,
            &key_info,
            &index_table(&engine, &key_info, "gsi1").await,
        )
        .await,
    );
    stamps.extend(
        writetimes(
            &engine,
            &key_info,
            &index_table(&engine, &key_info, "lsi1").await,
        )
        .await,
    );
    assert_eq!(
        stamps.len(),
        3,
        "one base row and two index rows: {stamps:?}"
    );
    assert!(
        stamps.iter().all(|stamp| *stamp == stamps[0]),
        "one write time for the base and index rows: {stamps:?}"
    );
}

/// While a claimed split write is paused after its base row, a TTL sweep
/// does not expire the item and a second writer of the key does not land: it
/// waits, or answers TransactionConflict once its retries meet the claim.
/// Once the first write resumes, the second write lands after it and its
/// record follows the first write's.
#[tokio::test]
async fn test_a_paused_claimed_write_holds_its_key() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let shape = Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: true,
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, "LargePausedClaim", shape).await;
    let expired = (chrono::Utc::now().timestamp() - 3_600).to_string();
    let maps = ExpressionMaps::default();
    let stream = stream_capture(shape);
    let first = sized_item("p1", 100_000, Some("g1"), Some("l1"), Some(&expired));
    engine
        .put_item(&key_info, first.clone(), false, None, &maps, None)
        .await
        .unwrap();
    let mut second = first.clone();
    second.insert("g".to_owned(), s("g2"));
    let mut third = second.clone();
    third.insert("g".to_owned(), s("g3"));
    third.insert("ttl".to_owned(), AttributeValue::N(future_expiry()));

    let pause = pause_split_write_before(&keyspace(&key_info), 1);
    let write = engine.put_item(
        &key_info,
        second.clone(),
        false,
        None,
        &maps,
        stream.as_ref(),
    );
    let others = async {
        crate::large_item_fence_race::reached_by(&pause, "the write").await;
        extenddb_storage_cassandra::ttl_worker::sweep_once(&engine, &MetricsCollector::new()).await;
        let stored = engine
            .get_item(&key_info, &key_of(&second), ReadOptions::default())
            .await
            .unwrap();
        let markers = engine
            .session_arc()
            .query(format!(
                "SELECT TTL(table_id) AS left FROM {}.ttl_repair_inflight",
                keyspace(&key_info)
            ))
            .await
            .unwrap()
            .response_body()
            .unwrap()
            .into_rows()
            .unwrap_or_default()
            .iter()
            .map(|row| {
                let left: i32 = row.get_r_by_name("left").unwrap();
                left
            })
            .collect::<Vec<_>>();
        let mut later = Box::pin(engine.put_item(
            &key_info,
            third.clone(),
            false,
            None,
            &maps,
            stream.as_ref(),
        ));
        let early = tokio::time::timeout(std::time::Duration::from_millis(500), &mut later).await;
        // Read before the release: the item the key holds while paused.
        let during = engine
            .get_item(&key_info, &key_of(&second), ReadOptions::default())
            .await
            .unwrap();
        pause.release();
        let later = match early {
            Ok(result) => result,
            Err(_) => later.await,
        };
        (stored, markers, during, later)
    };
    let (written, (stored, markers, during, later)) = tokio::join!(write, others);
    written.expect("the paused write");
    assert!(
        stored.as_ref() == Some(&second),
        "the sweep left the paused item"
    );
    assert!(
        markers.len() == 1 && markers[0] > 3_000 && markers[0] <= 3_600,
        "one marker, expiring within the hour: {markers:?}"
    );
    assert!(
        during.as_ref() == Some(&second),
        "the second writer did not land while the claim was held"
    );
    // The second writer waited and then landed, or met the claim on every
    // attempt and answered TransactionConflict; then it is sent again.
    match later {
        Ok(_) => {}
        Err(extenddb_storage::error::StorageError::TransactionConflict(_)) => {
            engine
                .put_item(
                    &key_info,
                    third.clone(),
                    false,
                    None,
                    &maps,
                    stream.as_ref(),
                )
                .await
                .expect("the second write sent again");
        }
        Err(error) => panic!("the second write: {error:?}"),
    }
    let first_record = ("Modify", Some(&second), Some(&first));
    let second_record = ("Modify", Some(&third), Some(&second));
    assert_written(
        &engine,
        &key_info,
        shape,
        &third,
        &[first_record, second_record],
    )
    .await;
}

/// `SET lk = :l` with the value bound.
fn set_lk(lk: &str) -> (Vec<UpdateAction>, ExpressionMaps) {
    let mut maps = ExpressionMaps::default();
    maps.values.insert(":l".to_owned(), s(lk));
    let action = UpdateAction::Set {
        path: vec![PathElement::Attribute("lk".to_owned())],
        value: Expr::Placeholder(":l".to_owned()),
    };
    (vec![action], maps)
}

/// A strongly consistent LSI read during a move of a large item's LSI key
/// finds the item under one key, at every boundary between the write's
/// batches.
#[tokio::test]
async fn test_an_lsi_read_during_a_move_finds_the_item_once() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    let shape = Shape {
        gsi: true,
        gsi_queued: false,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: false,
    };
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, "LargeLsiMove", shape).await;
    let stream = stream_capture(shape);
    let item = sized_item("p1", 100_000, Some("g1"), Some("l0"), None);
    engine
        .put_item(
            &key_info,
            item.clone(),
            false,
            None,
            &ExpressionMaps::default(),
            stream.as_ref(),
        )
        .await
        .unwrap();
    let mut paused_at = Vec::new();
    for boundary in 1..=6 {
        let (actions, maps) = set_lk(&format!("l{boundary}"));
        let pause = pause_split_write_before(&keyspace(&key_info), boundary);
        let mut update = Box::pin(engine.update_item(
            &key_info,
            &key_of(&item),
            &actions,
            false,
            false,
            None,
            &maps,
            stream.as_ref(),
        ));
        let rows = tokio::select! {
            () = crate::large_item_fence_race::reached_by(&pause, "the write") => {
                let rows = query_index(&engine, &key_info, "lsi1", "pk", "p1").await.len();
                pause.release();
                Some(rows)
            }
            result = &mut update => {
                result.expect("an update that ran before the boundary");
                disarm(&keyspace(&key_info));
                None
            }
        };
        if let Some(rows) = rows {
            update.await.expect("the resumed update");
            paused_at.push((boundary, rows));
        }
    }
    assert!(!paused_at.is_empty(), "the update runs as several batches");
    assert!(
        paused_at.iter().all(|(_, rows)| *rows == 1),
        "lsi1 rows for the item at each paused boundary: {paused_at:?}"
    );
}
