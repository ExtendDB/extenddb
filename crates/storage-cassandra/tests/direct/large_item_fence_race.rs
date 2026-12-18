// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A large item's delete on a table without TTL that loses its row to a
//! concurrent write before it holds the row.
//!
//! Past the batch budget the delete holds the row with a lightweight
//! transaction at the version it read before it writes anything. A write that
//! commits between the read and the hold wins, and the delete is retried from
//! a fresh read. The winner stores `max(previous + 1, now)` as its version and
//! stamps its index rows with it, so a writer whose clock reads below the
//! version it read stamps them one above that version, the stamp a delete's
//! tombstones carry. The test sets the stored version an hour ahead of the
//! clock to make that so, pauses the delete before its hold, and lets an
//! update of a non-key attribute win: the delete has written no tombstone.

use cdrs_tokio::types::IntoRustByName;
use extenddb_core::expression::{CompareOp, Expr, ExpressionMaps, PathElement, UpdateAction};
use extenddb_core::types::{Item, ProjectionType, TableKeyInfo};
use extenddb_storage::DataEngine;
use extenddb_storage::error::StorageError;
use extenddb_storage_cassandra::CassandraEngine;
use extenddb_storage_cassandra::data::write_batches::fault::{
    SplitPause, pause_delete_before_fence,
};

use crate::helpers::setup_engine;
use crate::large_item_support::{
    Shape, assert_deleted, assert_written, create, s, sized_item, stream_capture,
};

pub(crate) fn keyspace(key_info: &TableKeyInfo) -> String {
    format!("extenddb_ttl_test_account_{}", key_info.account_id)
}

pub(crate) fn key_of(item: &Item) -> Item {
    ["pk", "sk"]
        .iter()
        .map(|name| ((*name).to_owned(), item[*name].clone()))
        .collect()
}

/// Wait for a paused delete to reach its pause, failing the test after 30 s
/// when it never does.
pub(crate) async fn reached(pause: &SplitPause) {
    reached_by(pause, "the delete").await;
}

/// [`reached`] for a pause in `what`, the operation the failure names.
pub(crate) async fn reached_by(pause: &SplitPause, what: &str) {
    if tokio::time::timeout(std::time::Duration::from_secs(30), pause.reached())
        .await
        .is_err()
    {
        panic!("{what} did not reach its pause within 30 s");
    }
}

/// Run `test`, failing with `name` when it has not finished in 300 s, so a
/// stalled node fails the test with a message instead of holding the run.
pub(crate) async fn within_deadline<F: std::future::Future>(name: &str, test: F) -> F::Output {
    match tokio::time::timeout(std::time::Duration::from_secs(300), test).await {
        Ok(output) => output,
        Err(_) => panic!("{name} did not finish within 300 s"),
    }
}

/// Move the version of the table's one base row to an hour past the clock,
/// as a write from a host whose clock ran ahead leaves it.
pub(crate) async fn set_version_ahead(engine: &CassandraEngine, key_info: &TableKeyInfo) -> i64 {
    let ahead = chrono::Utc::now().timestamp_micros() + 3_600_000_000;
    set_version(engine, key_info, Some(ahead)).await;
    ahead
}

/// Set the version of the table's one base row to `version`.
pub(crate) async fn set_version(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
    version: Option<i64>,
) {
    let table = format!(
        "{}.items_{}",
        keyspace(key_info),
        key_info.table_id.replace('-', "_")
    );
    let rows = engine
        .session_arc()
        .query(format!("SELECT pk, version FROM {table}"))
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap();
    assert_eq!(rows.len(), 1, "one base row");
    let pk: String = rows[0].get_r_by_name("pk").unwrap();
    let sk = if key_info.key_schema.len() == 2 {
        " AND sk_n = 1"
    } else {
        ""
    };
    engine
        .session_arc()
        .query_with_values(
            format!("UPDATE {table} SET version = ? WHERE pk = ?{sk}"),
            cdrs_tokio::query_values!(version, pk.as_str()),
        )
        .await
        .unwrap();
}

/// `n = :one`, the condition the delete carries.
pub(crate) fn n_is_one() -> (Expr, ExpressionMaps) {
    let mut maps = ExpressionMaps::default();
    maps.values.insert(":one".to_owned(), s("1"));
    let condition = Expr::Compare {
        left: Box::new(Expr::Path(vec![PathElement::Attribute("n".to_owned())])),
        op: CompareOp::Eq,
        right: Box::new(Expr::Placeholder(":one".to_owned())),
    };
    (condition, maps)
}

/// `SET n = :two`, which keeps every index key.
pub(crate) fn set_n_two() -> (Vec<UpdateAction>, ExpressionMaps) {
    let mut maps = ExpressionMaps::default();
    maps.values.insert(":two".to_owned(), s("2"));
    let action = UpdateAction::Set {
        path: vec![PathElement::Attribute("n".to_owned())],
        value: Expr::Placeholder(":two".to_owned()),
    };
    (vec![action], maps)
}

/// A conditional delete paused between its effects and its fence, and an
/// update that commits in that window with its clock behind the item's
/// version. The update wins, the delete's retry fails its condition, and the
/// updated item stays in the table, in both indexes, and in the stream.
async fn a_write_that_wins_the_fence_keeps_its_index_rows(name: &str, shape: Shape) {
    let engine = setup_engine().await;
    let (key_info, _guard) = create(&engine, name, shape).await;
    let stream = stream_capture(shape);
    let mut item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
    item.insert("n".to_owned(), s("1"));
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
    let insert = ("Insert", Some(&item), None);
    assert_written(&engine, &key_info, shape, &item, &[insert]).await;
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
    let update = async {
        reached(&pause).await;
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
    let (deleted, written) = tokio::join!(delete, update);
    written.expect("the update in the delete's window");
    assert!(
        matches!(deleted, Err(StorageError::ConditionFailed(_))),
        "the delete's retry fails its condition: {deleted:?}"
    );
    let modify = ("Modify", Some(&updated), Some(&item));
    assert_written(&engine, &key_info, shape, &updated, &[insert, modify]).await;
}

#[tokio::test]
async fn test_a_write_that_wins_a_large_delete_fence_keeps_its_index_rows() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_write_that_wins_a_large_delete_fence_keeps_its_index_rows",
        async {
            let shape = Shape {
                gsi: true,
                gsi_queued: false,
                lsi: Some(ProjectionType::All),
                stream: true,
                ttl: false,
            };
            a_write_that_wins_the_fence_keeps_its_index_rows("LargeFenceRace", shape).await;
        },
    )
    .await;
}

#[tokio::test]
async fn test_a_write_that_wins_a_large_delete_fence_keeps_its_queued_gsi_row() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_write_that_wins_a_large_delete_fence_keeps_its_queued_gsi_row",
        async {
            let shape = Shape {
                gsi: true,
                gsi_queued: true,
                lsi: Some(ProjectionType::All),
                stream: true,
                ttl: false,
            };
            a_write_that_wins_the_fence_keeps_its_index_rows("LargeFenceRaceQueued", shape).await;
        },
    )
    .await;
}

/// A large delete of a row whose version is a write counter, as a row last
/// written before versions were clock readings holds, removes the item from
/// the table and both indexes and records one REMOVE.
#[tokio::test]
async fn test_a_large_delete_of_a_row_with_a_counter_version_removes_its_index_rows() {
    if crate::helpers::skip_without_cassandra() {
        return;
    }
    within_deadline(
        "test_a_large_delete_of_a_row_with_a_counter_version_removes_its_index_rows",
        async {
            let shape = Shape {
                gsi: true,
                gsi_queued: false,
                lsi: Some(ProjectionType::All),
                stream: true,
                ttl: false,
            };
            let engine = setup_engine().await;
            let (key_info, _guard) = create(&engine, "LargeCounterDelete", shape).await;
            let stream = stream_capture(shape);
            let maps = ExpressionMaps::default();
            let item = sized_item("p1", 100_000, Some("g1"), Some("l1"), None);
            engine
                .put_item(&key_info, item.clone(), false, None, &maps, stream.as_ref())
                .await
                .unwrap();
            set_version(&engine, &key_info, Some(7)).await;
            let deleted = engine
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
                deleted.as_ref() == Some(&item),
                "the delete returns the item"
            );
            let insert = ("Insert", Some(&item), None);
            let remove = ("Remove", None, Some(&item));
            assert_deleted(&engine, &key_info, shape, &item, &[insert, remove]).await;
        },
    )
    .await;
}

/// What the base row of the table's one key holds, read with CQL: `row` for
/// a row marker or any regular cell, then each of the item's image, its
/// version, a transaction's commit marks and an owner that is set, with its
/// write time. A partition that keeps only its static
/// `partition_max_delete_timestamp` holds no row. Empty when the row is gone.
pub(crate) async fn base_row_cells(
    engine: &CassandraEngine,
    key_info: &TableKeyInfo,
) -> Vec<String> {
    let table = format!(
        "{}.items_{}",
        keyspace(key_info),
        key_info.table_id.replace('-', "_")
    );
    let columns = [
        "item_data",
        "version",
        "last_committed_txn_timestamp",
        "created_to_prepare",
        "prepared_txn_id",
        "prepared_txn_timestamp",
    ];
    let sk = (key_info.key_schema.len() == 2).then_some("sk_n");
    let mut select: Vec<String> = sk.iter().map(|sk| (*sk).to_owned()).collect();
    select.extend(columns.iter().map(|c| format!("WRITETIME({c}) AS {c}_at")));
    let rows = engine
        .session_arc()
        .query(format!("SELECT {} FROM {table}", select.join(", ")))
        .await
        .unwrap()
        .response_body()
        .unwrap()
        .into_rows()
        .unwrap_or_default();
    let mut found = Vec::new();
    for row in rows {
        if let Some(sk) = sk {
            let clustering: Option<cdrs_tokio::types::decimal::Decimal> =
                row.get_by_name(sk).ok().flatten();
            if clustering.is_none() {
                continue;
            }
        }
        found.push("row".to_owned());
        for column in columns {
            let at: Option<i64> = row.get_by_name(&format!("{column}_at")).ok().flatten();
            if let Some(at) = at {
                found.push(format!("{column} at {at}"));
            }
        }
    }
    found
}
