// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A large item's delete holds its row before it writes anything.
//!
//! Past the batch budget a delete takes the row with a lightweight transaction
//! first, then removes the item's index rows with its image in one batch, then
//! writes the REMOVE record, then deletes the row and the hold. A writer, a
//! transaction's PREPARE or the TTL sweep that takes the row first leaves the
//! delete with nothing written; one that comes while the delete holds the row
//! waits. A failure before the image's batch leaves the item and its index rows
//! as they were, and one after it leaves the delete done without its record.

use cdrs_tokio::types::IntoRustByName;
use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{Item, ProjectionType, TableKeyInfo};
use extenddb_storage::ReadOptions;
use extenddb_storage::error::StorageError;
use extenddb_storage::{DataEngine, MetadataEngine};
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::data::write_batches::fault::{
    pause_delete_before_fence, pause_split_write_before, stop_split_write_before,
};

use crate::helpers::setup_engine;
use crate::large_item_fence_race::{
    key_of, keyspace, n_is_one, reached, set_n_two, set_version, set_version_ahead, within_deadline,
};
use crate::large_item_support::{
    NO_INDEX, Shape, assert_deleted, assert_written, create, create_hash_only, future_expiry,
    query_index, s, sized_item, stream_capture,
};
use crate::transact_write_stream_records::records_for_keys;

/// A table with a GSI on `g` (queued when `queued`), an LSI that projects
/// every attribute and a stream.
fn indexed(queued: bool) -> Shape {
    Shape {
        gsi: true,
        gsi_queued: queued,
        lsi: Some(ProjectionType::All),
        stream: true,
        ttl: false,
    }
}

/// The CQL `WHERE` clause of the table's one item.
pub(crate) fn row_of(key_info: &TableKeyInfo) -> String {
    let table = format!(
        "{}.items_{}",
        keyspace(key_info),
        key_info.table_id.replace('-', "_")
    );
    if key_info.key_schema.len() == 2 {
        format!("{table} WHERE pk = 'p1' AND sk_n = 1")
    } else {
        format!("{table} WHERE pk = 'p1'")
    }
}

/// Run `cql`, a lightweight transaction, and answer whether it applied.
pub(crate) async fn lwt(engine: &CassandraEngine, cql: String) -> bool {
    let rows = engine
        .session_arc()
        .query(cql)
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap();
    rows[0].get_r_by_name("[applied]").unwrap()
}

pub(crate) const TXN: &str = "5c1d0000-0000-4000-8000-000000000001";

/// The statement a transaction's PREPARE sends for an existing item.
pub(crate) fn prepare(key_info: &TableKeyInfo) -> String {
    let (table, key) = row_of(key_info)
        .split_once(" WHERE ")
        .map_or_else(|| unreachable!(), |(t, k)| (t.to_owned(), k.to_owned()));
    format!(
        "UPDATE {table} SET prepared_txn_id = {TXN}, prepared_txn_timestamp = 1 \
         WHERE {key} IF prepared_txn_id = null"
    )
}

/// The statement a transaction's rollback sends to release that PREPARE.
pub(crate) fn rollback(key_info: &TableKeyInfo) -> String {
    let (table, key) = row_of(key_info)
        .split_once(" WHERE ")
        .map_or_else(|| unreachable!(), |(t, k)| (t.to_owned(), k.to_owned()));
    format!("UPDATE {table} SET prepared_txn_id = null WHERE {key} IF prepared_txn_id = {TXN}")
}

async fn put(engine: &CassandraEngine, key_info: &TableKeyInfo, shape: Shape, item: &Item) {
    engine
        .put_item(
            key_info,
            item.clone(),
            false,
            None,
            &ExpressionMaps::default(),
            stream_capture(shape).as_ref(),
        )
        .await
        .unwrap();
}

/// A transaction's PREPARE takes the row between the delete's read and its
/// hold, and the transaction then cancels. The delete answers
/// TransactionCanceled and writes nothing: the item keeps its index rows.
async fn a_prepare_that_takes_the_row_first(
    name: &str,
    shape: Shape,
    version: Option<Option<i64>>,
) {
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
    put(&engine, &key_info, shape, &item).await;
    if let Some(version) = version {
        set_version(&engine, &key_info, version).await;
    }
    let pause = pause_delete_before_fence(&keyspace(&key_info));
    let stream = stream_capture(shape);
    let delete = engine.delete_item(
        &key_info,
        &key_of(&item),
        false,
        None,
        &ExpressionMaps::default(),
        stream.as_ref(),
    );
    let holder = async {
        reached(&pause).await;
        let applied = lwt(&engine, prepare(&key_info)).await;
        pause.release();
        applied
    };
    let (deleted, prepared) = tokio::join!(delete, holder);
    assert!(prepared, "the PREPARE takes the row");
    assert!(
        matches!(deleted, Err(StorageError::TransactionCanceled(_))),
        "the delete meets the transaction: {deleted:?}"
    );
    assert!(lwt(&engine, rollback(&key_info)).await, "the rollback");
    let insert = ("Insert", Some(&item), None);
    assert_written(&engine, &key_info, shape, &item, &[insert]).await;
}

#[tokio::test]
async fn test_a_large_delete_that_loses_its_row_to_a_prepare_writes_nothing() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_that_loses_its_row_to_a_prepare_writes_nothing",
        async {
            a_prepare_that_takes_the_row_first("LargePrepareFirst", indexed(false), None).await;
        },
    )
    .await;
}

#[tokio::test]
async fn test_a_large_delete_that_loses_its_row_to_a_prepare_keeps_the_queued_gsi_row() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_that_loses_its_row_to_a_prepare_keeps_the_queued_gsi_row",
        async {
            a_prepare_that_takes_the_row_first("LargePrepareFirstQueued", indexed(true), None)
                .await;
        },
    )
    .await;
}

#[tokio::test]
async fn test_a_large_delete_of_a_counter_version_that_loses_to_a_prepare_writes_nothing() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_of_a_counter_version_that_loses_to_a_prepare_writes_nothing",
        async {
            a_prepare_that_takes_the_row_first(
                "LargePrepareCounter",
                indexed(false),
                Some(Some(7)),
            )
            .await;
        },
    )
    .await;
}

#[tokio::test]
async fn test_a_large_delete_of_a_null_version_that_loses_to_a_prepare_writes_nothing() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_of_a_null_version_that_loses_to_a_prepare_writes_nothing",
        async {
            a_prepare_that_takes_the_row_first("LargePrepareNull", indexed(false), Some(None))
                .await;
        },
    )
    .await;
}

/// TTL is enabled between the delete's read and its hold, so the update that
/// wins takes the claimed path and stamps its index rows with its clock,
/// below the item's version, which is an hour ahead. The delete's retry fails
/// its condition and the updated item keeps its index rows.
#[tokio::test]
async fn test_a_claimed_writer_that_wins_a_large_delete_keeps_its_index_rows() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_claimed_writer_that_wins_a_large_delete_keeps_its_index_rows",
        async {
            let shape = indexed(false);
            let name = "LargeClaimedWinner";
            let engine = setup_engine().await;
            let (key_info, _guard) = create(&engine, name, shape).await;
            let stream = stream_capture(shape);
            let mut item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
            item.insert("n".to_owned(), s("1"));
            put(&engine, &key_info, shape, &item).await;
            set_version_ahead(&engine, &key_info).await;
            let mut updated = item.clone();
            updated.insert("n".to_owned(), s("2"));
            let (condition, delete_maps) = n_is_one();
            let (actions, update_maps) = set_n_two();
            let pause = pause_delete_before_fence(&keyspace(&key_info));
            let delete = engine.delete_item(
                &key_info,
                &key_of(&item),
                false,
                Some(&condition),
                &delete_maps,
                stream.as_ref(),
            );
            let writer = async {
                reached(&pause).await;
                engine
                    .update_ttl(&key_info.account_id, name, "ttl", true)
                    .await
                    .unwrap();
                engine
                    .create_ttl_index(&key_info.account_id, name, "ttl")
                    .await
                    .unwrap();
                let result = engine
                    .update_item(
                        &key_info,
                        &key_of(&item),
                        &actions,
                        false,
                        false,
                        None,
                        &update_maps,
                        stream.as_ref(),
                    )
                    .await;
                pause.release();
                result
            };
            let (deleted, written) = tokio::join!(delete, writer);
            written.expect("the claimed update in the delete's window");
            assert!(
                matches!(deleted, Err(StorageError::ConditionFailed(_))),
                "the delete's retry fails its condition: {deleted:?}"
            );
            let modify = ("Modify", Some(&updated), Some(&item));
            assert_written(
                &engine,
                &key_info,
                shape,
                &updated,
                &[insert_of(&item), modify],
            )
            .await;
        },
    )
    .await;
}

fn insert_of(item: &Item) -> (&'static str, Option<&Item>, Option<&Item>) {
    ("Insert", Some(item), None)
}

/// While a large delete holds the row, a transaction's PREPARE does not
/// apply, a TransactWriteItems Put of the key is canceled for a conflict, and
/// a PutItem of the key does not land; once the delete finishes, the PutItem
/// stores the item again with its index rows.
#[tokio::test]
async fn test_a_held_large_delete_turns_away_a_prepare_and_a_writer() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_held_large_delete_turns_away_a_prepare_and_a_writer",
        async {
            let shape = indexed(false);
            let engine = setup_engine().await;
            let (key_info, _guard) = create(&engine, "LargeHeldDelete", shape).await;
            let stream = stream_capture(shape);
            let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
            put(&engine, &key_info, shape, &item).await;
            // Batch 0 removes the image and its index rows.
            let pause = pause_split_write_before(&keyspace(&key_info), 0);
            let delete = engine.delete_item(
                &key_info,
                &key_of(&item),
                true,
                None,
                &ExpressionMaps::default(),
                stream.as_ref(),
            );
            let others = async {
                reached(&pause).await;
                let prepared = lwt(&engine, prepare(&key_info)).await;
                let maps = ExpressionMaps::default();
                let ops = [extenddb_storage::TransactWriteOp::Put {
                    key_info: &key_info,
                    item: &item,
                    condition: None,
                    maps: &maps,
                    return_values_on_ccf: Default::default(),
                    stream: None,
                }];
                let transaction = engine.transact_write_items(&ops, None).await;
                let mut writer = Box::pin(engine.put_item(
                    &key_info,
                    item.clone(),
                    false,
                    None,
                    &ExpressionMaps::default(),
                    stream.as_ref(),
                ));
                let early =
                    tokio::time::timeout(std::time::Duration::from_millis(500), &mut writer).await;
                let landed_early = matches!(early, Ok(Ok(_)));
                pause.release();
                let written = match early {
                    Ok(result) => result,
                    Err(_) => writer.await,
                };
                (prepared, transaction.map(|_| ()), landed_early, written)
            };
            let (deleted, (prepared, transaction, landed_early, written)) =
                tokio::join!(delete, others);
            assert!(!prepared, "the PREPARE does not take a held row");
            match transaction {
                Err(StorageError::TransactionCanceled(reasons)) => assert!(
                    reasons
                        .iter()
                        .any(|reason| reason.code == "TransactionConflict"),
                    "the transaction is canceled for a conflict: {reasons:?}"
                ),
                other => panic!("a transaction on a held row: {other:?}"),
            }
            assert!(
                !landed_early,
                "the writer does not land while the row is held"
            );
            assert!(
                deleted.unwrap().as_ref() == Some(&item),
                "the delete finishes"
            );
            match written {
                Ok(_) => {}
                Err(StorageError::TransactionConflict(_)) => {
                    put(&engine, &key_info, shape, &item).await;
                }
                Err(error) => panic!("the writer: {error:?}"),
            }
            let remove = ("Remove", None, Some(&item));
            assert_written(
                &engine,
                &key_info,
                shape,
                &item,
                &[insert_of(&item), remove, insert_of(&item)],
            )
            .await;
        },
    )
    .await;
}

/// A large delete stopped before its first batch leaves the item and every
/// index row as they were, and the retry deletes it with one REMOVE record.
#[tokio::test]
async fn test_a_large_delete_stopped_before_its_image_leaves_the_item_indexed() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_stopped_before_its_image_leaves_the_item_indexed",
        async {
            let shape = indexed(true);
            let engine = setup_engine().await;
            let (key_info, _guard) = create(&engine, "LargeStopBeforeImage", shape).await;
            let stream = stream_capture(shape);
            let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
            put(&engine, &key_info, shape, &item).await;
            stop_split_write_before(&keyspace(&key_info), 0);
            let maps = ExpressionMaps::default();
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
            assert_written(&engine, &key_info, shape, &item, &[insert_of(&item)]).await;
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
            assert_deleted(
                &engine,
                &key_info,
                shape,
                &item,
                &[insert_of(&item), remove],
            )
            .await;
        },
    )
    .await;
}

/// A large delete stopped after its first batch has removed the item and its
/// index rows, with no REMOVE record; the retry finds no item, and a later
/// write of the key lands.
#[tokio::test]
async fn test_a_large_delete_stopped_after_its_image_is_done_without_its_record() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_stopped_after_its_image_is_done_without_its_record",
        async {
            let shape = indexed(true);
            let engine = setup_engine().await;
            let (key_info, _guard) = create(&engine, "LargeStopAfterImage", shape).await;
            let stream = stream_capture(shape);
            let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
            put(&engine, &key_info, shape, &item).await;
            stop_split_write_before(&keyspace(&key_info), 1);
            let maps = ExpressionMaps::default();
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
            assert_deleted(&engine, &key_info, shape, &item, &[insert_of(&item)]).await;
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
            put(&engine, &key_info, shape, &item).await;
        },
    )
    .await;
}

/// The pk-only items of a hash-key table: whether the item is stored, its
/// gsi1 rows and the stream's events for it.
async fn hash_state(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
) -> (bool, usize, Vec<String>) {
    let key: Item = [("pk".to_owned(), s("p1"))].into_iter().collect();
    let stored = engine
        .get_item(key_info, &key, ReadOptions::default())
        .await
        .unwrap()
        .is_some();
    let gsi = query_index(engine, key_info, "gsi1", "g", "g1").await.len();
    let events = records_for_keys(engine, &key_info.account_id, &key_info.table_id, &["p1"])
        .await
        .into_iter()
        .map(|(_, event, _)| event)
        .collect();
    (stored, gsi, events)
}

/// On a table keyed by `pk` alone, a large delete stopped before its first
/// batch leaves the item and its GSI row, the retry deletes both with one
/// REMOVE, and a stop after the first batch leaves the delete done.
#[tokio::test]
async fn test_a_large_delete_on_a_hash_key_table_holds_its_row() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_on_a_hash_key_table_holds_its_row",
        async {
            let shape = Shape {
                gsi: true,
                stream: true,
                ..NO_INDEX
            };
            let engine = setup_engine().await;
            let (key_info, _guard) = create_hash_only(&engine, "LargeHashDelete", shape).await;
            let mut item = sized_item("p1", 100_000, Some("g1"), None, None);
            item.remove("sk");
            let key: Item = [("pk".to_owned(), s("p1"))].into_iter().collect();
            let stream = stream_capture(shape);
            let maps = ExpressionMaps::default();
            put(&engine, &key_info, shape, &item).await;
            let insert = "Insert".to_owned();

            stop_split_write_before(&keyspace(&key_info), 0);
            let stopped = engine
                .delete_item(&key_info, &key, false, None, &maps, stream.as_ref())
                .await;
            assert!(stopped.is_err(), "the stopped delete answers with an error");
            assert_eq!(
                hash_state(&engine, &key_info).await,
                (true, 1, vec![insert.clone()]),
                "stopped before its first batch: stored, gsi1 rows, events"
            );
            let retried = engine
                .delete_item(&key_info, &key, true, None, &maps, stream.as_ref())
                .await
                .unwrap();
            assert!(
                retried.as_ref() == Some(&item),
                "the retry deletes the item"
            );
            assert_eq!(
                hash_state(&engine, &key_info).await,
                (false, 0, vec![insert.clone(), "Remove".to_owned()]),
                "after the retry: stored, gsi1 rows, events"
            );

            put(&engine, &key_info, shape, &item).await;
            stop_split_write_before(&keyspace(&key_info), 1);
            let stopped = engine
                .delete_item(&key_info, &key, false, None, &maps, stream.as_ref())
                .await;
            assert!(
                stopped.is_err(),
                "the second stopped delete answers with an error"
            );
            assert_eq!(
                hash_state(&engine, &key_info).await,
                (
                    false,
                    0,
                    vec![insert.clone(), "Remove".to_owned(), insert.clone()]
                ),
                "stopped after its first batch: stored, gsi1 rows, events"
            );
        },
    )
    .await;
}

/// A claimed delete on a TTL table stopped before its first batch leaves the
/// item, its index rows and its TTL queue row; the retry deletes it.
#[tokio::test]
async fn test_a_claimed_large_delete_stopped_before_its_image_keeps_the_ttl_queue_row() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_claimed_large_delete_stopped_before_its_image_keeps_the_ttl_queue_row",
        async {
            let shape = Shape {
                ttl: true,
                ..indexed(false)
            };
            let engine = setup_engine().await;
            let (key_info, _guard) = create(&engine, "LargeClaimedStopTtl", shape).await;
            let stream = stream_capture(shape);
            let expiry = future_expiry();
            let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), Some(&expiry));
            put(&engine, &key_info, shape, &item).await;
            stop_split_write_before(&keyspace(&key_info), 0);
            let maps = ExpressionMaps::default();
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
            assert_written(&engine, &key_info, shape, &item, &[insert_of(&item)]).await;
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
            assert_deleted(
                &engine,
                &key_info,
                shape,
                &item,
                &[insert_of(&item), remove],
            )
            .await;
        },
    )
    .await;
}
