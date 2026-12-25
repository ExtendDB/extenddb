// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! Storage-level tests for the removal of the `DELETING` row a PostgreSQL
//! `DeleteTable` commits on the separate data database layout.
//!
//! The removal first waits, at most `DELETE_TABLE_ROW_LOCK_TIMEOUT`
//! (10.25 s), for the `DeleteTable`s of the table queued on the advisory lock
//! before it. A wait that runs out leaves the row `DELETING` for a
//! control-plane pass; a wait that ends in time leaves the rest of the
//! removal without that bound.
//!
//! Each test builds its own throwaway database with the shared scratch fixture
//! and drops it when it passes. Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`,
//! a base URL with no database component, pointing at a server whose role may
//! create and drop databases. Without it every test here reports a skip and
//! passes; with `EXTENDDB_TEST_PG_REQUIRED` set to any value but `0`, the
//! fixture's `base_conn` fails each test instead.

#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use std::time::{Duration, Instant};

use extenddb_core::types::{DeleteTableInput, TableDescription, TableStatus};
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use extenddb_storage_postgres::DELETE_TABLE_ROW_LOCK_TIMEOUT as ROW_LOCK_TIMEOUT;
use extenddb_storage_postgres::RESTORE_LOCK_SEED;
use fixture::{ACCOUNT, Scratch, base_conn, scratch_split, table_input};
use sqlx::PgPool;

const TABLE: &str = "t_delete_table_removal";

fn skip(test: &str) {
    eprintln!(
        "SKIP {test}: EXTENDDB_TEST_PG_CONNECTION_STRING is not set, so there is no PostgreSQL \
         to build a scratch catalog in."
    );
}

fn delete_input() -> DeleteTableInput {
    DeleteTableInput {
        table_name: TABLE.to_owned(),
    }
}

async fn table_status(db: &PgPool) -> Option<String> {
    sqlx::query_scalar("SELECT table_status FROM tables WHERE account_id = $1 AND table_name = $2")
        .bind(ACCOUNT)
        .bind(TABLE)
        .fetch_optional(db)
        .await
        .expect("read the table status")
}

async fn set_delay(db: &PgPool, secs: f64) {
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', $1) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(secs.to_string())
    .execute(db)
    .await
    .expect("set the control-plane delay");
}

type Answer = (Result<TableDescription, StorageError>, Instant);

/// Send a delete of `TABLE` under a timeout of `limit`; the answer comes with
/// the instant it was returned.
fn spawn_delete(s: &Scratch, limit: Duration) -> tokio::task::JoinHandle<Option<Answer>> {
    let engine = s.engine.clone();
    tokio::spawn(async move {
        let answer =
            tokio::time::timeout(limit, engine.delete_table(ACCOUNT, delete_input())).await;
        answer.ok().map(|a| (a, Instant::now()))
    })
}

/// How long the first delete waits on a queue row claim, when the outside
/// session queues on the delete lock, and how long it keeps the lock once it
/// has it (past the removal's bound).
const CLAIM_HOLD: Duration = Duration::from_secs(1);
const QUEUE_AFTER: Duration = Duration::from_millis(300);
const KEY_HOLD: Duration = Duration::from_millis(12_250);

/// A `DeleteTable` on the separate layout that waits 1 s on a queue row
/// claim while an outside session queues on the table's delete lock and then
/// keeps it 12.25 s: the removal's wait for the lock runs out after 10.25 s,
/// the delete answers `DELETING` before the lock comes free and leaves the
/// row `DELETING`, and a control-plane pass after the lock is free removes
/// the row.
#[tokio::test]
async fn a_removal_that_cannot_get_the_delete_lock_leaves_the_row_to_the_control_plane() {
    if base_conn().is_none() {
        skip("a_removal_that_cannot_get_the_delete_lock_leaves_the_row_to_the_control_plane");
        return;
    }
    assert!(KEY_HOLD > ROW_LOCK_TIMEOUT + Duration::from_secs(1));
    let s = scratch_split().await;
    s.engine
        .create_table(ACCOUNT, table_input(TABLE, false))
        .await
        .expect("create the table");
    set_delay(&s.db, 0.0).await;
    let table_id: String =
        sqlx::query_scalar("SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2")
            .bind(ACCOUNT)
            .bind(TABLE)
            .fetch_one(&s.db)
            .await
            .expect("read the table id");
    // A queue row no worker claims, held as a worker's claim holds it, so the
    // delete holds the delete lock while the outside session queues on it.
    let id: i64 = sqlx::query_scalar(
        "INSERT INTO gsi_pending (table_id, worker_partition, old_item, new_item, \
         index_context, ready_at) VALUES ($1, 0, NULL, '{}'::jsonb, '{}'::jsonb, \
         NOW() + interval '1 hour') RETURNING id",
    )
    .bind(&table_id)
    .fetch_one(&s.data)
    .await
    .expect("insert a queue row");
    let mut claim = s.data.begin().await.expect("begin the claim");
    sqlx::query("SELECT id FROM gsi_pending WHERE id = $1 FOR UPDATE")
        .bind(id)
        .fetch_one(&mut *claim)
        .await
        .expect("claim the queue row");
    let releaser = tokio::spawn(async move {
        tokio::time::sleep(CLAIM_HOLD).await;
        claim.rollback().await.expect("release the claim");
    });

    let delete = spawn_delete(&s, CLAIM_HOLD + KEY_HOLD + Duration::from_secs(30));
    tokio::time::sleep(QUEUE_AFTER).await;
    let catalog = s.db.clone();
    let outside = tokio::spawn(async move {
        let mut tx = catalog.begin().await.expect("begin the outside session");
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, $2))")
            .bind(format!("delete_table:{ACCOUNT}/{TABLE}"))
            .bind(RESTORE_LOCK_SEED)
            .execute(&mut *tx)
            .await
            .expect("queue on the delete lock");
        let got = Instant::now();
        tokio::time::sleep(KEY_HOLD).await;
        let freed = Instant::now();
        tx.rollback().await.expect("release the delete lock");
        (got, freed)
    });

    let answer = delete.await.expect("the delete's task");
    let status_at_answer = table_status(&s.db).await;
    let (got, freed) = outside.await.expect("the outside session");
    releaser.await.expect("the claim was released");
    let mut failures = Vec::new();
    match &answer {
        Some((Ok(desc), at)) if desc.table_status == TableStatus::Deleting => {
            eprintln!(
                "the delete answered DELETING {:?} after the outside session got the lock",
                at.saturating_duration_since(got)
            );
            if *at >= freed {
                failures.push(format!(
                    "the delete answered {:?} after the outside session freed the lock, not \
                     when its removal's {ROW_LOCK_TIMEOUT:?} wait ran out",
                    at.saturating_duration_since(freed)
                ));
            }
        }
        other => failures.push(format!("expected DELETING from the delete, got {other:?}")),
    }
    if status_at_answer.as_deref() != Some("DELETING") {
        failures.push(format!(
            "expected the row DELETING when the delete answered, found {status_at_answer:?}"
        ));
    }
    let pass = s.engine.process_control_plane_transitions().await;
    eprintln!("the control-plane pass after the lock was freed: {pass:?}");
    let status = table_status(&s.db).await;
    if status.is_some() {
        failures.push(format!(
            "the row was {status:?} after a control-plane pass ({pass:?})"
        ));
    }
    s.cleanup().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// How long the outside session in the test below holds the table's tag row:
/// past the removal's bound on its wait for the delete lock.
const TAG_HOLD: Duration = Duration::from_millis(11_750);

/// A `DeleteTable` on the separate layout whose removal of the `DELETING`
/// row finds the table's tag row held by another session for 11.75 s, past
/// the 10.25 s bound on the removal's wait for the delete lock: the removal
/// waits for the tag row with no bound, as it did before that wait was
/// added, so the delete answers `DELETING` once the tag row is free and the
/// table's row and tag are gone.
#[tokio::test]
async fn the_removal_waits_for_a_held_tag_row_past_the_delete_lock_bound() {
    if base_conn().is_none() {
        skip("the_removal_waits_for_a_held_tag_row_past_the_delete_lock_bound");
        return;
    }
    assert!(TAG_HOLD > ROW_LOCK_TIMEOUT + Duration::from_secs(1));
    let s = scratch_split().await;
    let created = s
        .engine
        .create_table(ACCOUNT, table_input(TABLE, false))
        .await
        .expect("create the table");
    let table_arn = created.table_arn.clone();
    set_delay(&s.db, 0.0).await;
    sqlx::query("INSERT INTO tags (resource_arn, tag_key, tag_value) VALUES ($1, 'k', 'v')")
        .bind(&table_arn)
        .execute(&s.db)
        .await
        .expect("tag the table");
    let mut held = s.db.begin().await.expect("begin the tag hold");
    sqlx::query("SELECT tag_key FROM tags WHERE resource_arn = $1 FOR UPDATE")
        .bind(&table_arn)
        .fetch_one(&mut *held)
        .await
        .expect("hold the tag row");
    let hold_started = Instant::now();

    let delete = spawn_delete(&s, TAG_HOLD + Duration::from_secs(30));
    tokio::time::sleep_until((hold_started + TAG_HOLD).into()).await;
    let freed = Instant::now();
    held.rollback().await.expect("release the tag row");
    let answer = delete.await.expect("the delete's task");
    let mut failures = Vec::new();
    match &answer {
        Some((Ok(desc), at)) if desc.table_status == TableStatus::Deleting => {
            eprintln!(
                "the delete answered DELETING {:?} after the tag row was freed",
                at.saturating_duration_since(freed)
            );
        }
        other => failures.push(format!(
            "expected DELETING from the delete once the tag row was free, got {other:?}"
        )),
    }
    let status = table_status(&s.db).await;
    if status.is_some() {
        failures.push(format!("the row was {status:?} after the delete answered"));
    }
    let tags: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tags WHERE resource_arn = $1")
        .bind(&table_arn)
        .fetch_one(&s.db)
        .await
        .expect("count the tags");
    if tags != 0 {
        failures.push(format!(
            "{tags} tag rows were left after the delete answered"
        ));
    }
    s.cleanup().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
