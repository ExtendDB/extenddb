// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! Storage-level test for `drop_ttl_index` on a table a reader holds.
//!
//! The index drop needs `ACCESS EXCLUSIVE`, and while it waits, every later
//! lock request on the table queues behind it. It therefore waits only a
//! short time per attempt and retries, so a long reader stalls the table's
//! other requests for at most that time, and the drop completes once the
//! reader is gone.
//!
//! Each test builds its own throwaway database
//! (`common/stream_disable_fixture.rs`), applies the shipped migrations to it,
//! and drops it when it passes. A failing test leaves its database behind,
//! named `eddb_sdis_*`.
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`, a base URL with no database
//! component, pointing at a server whose role may create and drop databases.
//! Without it every test here reports a skip and passes.

#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use std::time::Duration;

use extenddb_storage::MetadataEngine;
use fixture::*;

const TABLE: &str = "t_ttl_index_drop_lock";

fn skip(test: &str) {
    eprintln!(
        "SKIP {test}: EXTENDDB_TEST_PG_CONNECTION_STRING is not set, so there is no PostgreSQL \
         to build a scratch catalog in."
    );
}

/// Create the test table, keyed on `pk`.
async fn table(s: &Scratch) {
    s.engine
        .create_table(ACCOUNT, table_input(TABLE, false))
        .await
        .expect("create the table");
    activate(s, TABLE).await;
}

async fn data_table(db: &PgPool) -> String {
    let id: String =
        sqlx::query_scalar("SELECT table_id FROM tables WHERE account_id = $1 AND table_name = $2")
            .bind(ACCOUNT)
            .bind(TABLE)
            .fetch_one(db)
            .await
            .expect("look up the table id");
    format!("\"_ddb_{id}\"")
}

async fn index_exists(db: &PgPool) -> bool {
    sqlx::query_scalar("SELECT count(*) > 0 FROM pg_class WHERE relname LIKE 'idx_ttl_%'")
        .fetch_one(db)
        .await
        .expect("look up the TTL index")
}

/// `pg_get_indexdef` of the TTL index, if there is one.
async fn index_def(db: &PgPool) -> Option<String> {
    sqlx::query_scalar(
        "SELECT pg_get_indexdef(c.oid) FROM pg_class c \
         WHERE c.relkind = 'i' AND c.relname LIKE 'idx_ttl_%'",
    )
    .fetch_optional(db)
    .await
    .expect("read the TTL index definition")
}

/// The table's catalog `ttl_attribute` and `ttl_index_ready`.
async fn ttl_row(db: &PgPool) -> (Option<String>, Option<bool>) {
    sqlx::query_as(
        "SELECT ttl_attribute, ttl_index_ready FROM tables \
         WHERE account_id = $1 AND table_name = $2",
    )
    .bind(ACCOUNT)
    .bind(TABLE)
    .fetch_one(db)
    .await
    .expect("read the TTL catalog columns")
}

/// Enable TTL on `exp` and build its index.
async fn enable_exp(s: &Scratch) {
    s.engine
        .update_ttl(ACCOUNT, TABLE, "exp", true)
        .await
        .expect("enable TTL");
    s.engine
        .create_ttl_index(ACCOUNT, TABLE, "exp")
        .await
        .expect("build the TTL index");
}

/// A reader: ACCESS SHARE on the data table, held until committed.
async fn hold_reader(db: &PgPool) -> sqlx::Transaction<'static, sqlx::Postgres> {
    let data = data_table(db).await;
    let mut reader = db.begin().await.expect("begin the reader");
    sqlx::query(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {data}")))
        .fetch_one(&mut *reader)
        .await
        .expect("read under the reader");
    reader
}

#[tokio::test(flavor = "multi_thread")]
async fn a_ttl_disable_behind_a_reader_does_not_stall_the_table_and_completes_after() {
    if base_conn().is_none() {
        return skip("a_ttl_disable_behind_a_reader_does_not_stall_the_table_and_completes_after");
    }
    let s = scratch().await;
    table(&s).await;
    enable_exp(&s).await;
    assert!(index_exists(&s.db).await);
    s.engine
        .update_ttl(ACCOUNT, TABLE, "exp", false)
        .await
        .expect("disable TTL");

    let data = data_table(&s.db).await;
    let reader = hold_reader(&s.db).await;

    let engine = std::sync::Arc::new(s.engine.clone());
    let drop_task = {
        let engine = engine.clone();
        tokio::spawn(async move { engine.drop_ttl_index(ACCOUNT, TABLE, "exp").await })
    };
    // Let the drop make several attempts against the reader.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(
        !drop_task.is_finished(),
        "the drop cannot finish under the reader"
    );

    // Without a lock timeout the drop waits for the reader and this read
    // queues behind it; with one, it waits for at most one attempt.
    let probe = tokio::time::timeout(
        Duration::from_secs(2),
        sqlx::query(sqlx::AssertSqlSafe(format!("SELECT count(*) FROM {data}"))).fetch_one(&s.db),
    )
    .await;
    assert!(probe.is_ok(), "a read queued behind the index drop");
    probe.unwrap().expect("the read");

    reader.commit().await.expect("release the reader");
    drop_task
        .await
        .expect("join the drop")
        .expect("the drop completes once the reader is gone");
    assert!(!index_exists(&s.db).await, "the TTL index was dropped");

    drop(engine);
    s.cleanup().await;
}

/// Enable TTL on `exp`, build its index, then disable TTL while a reader
/// holds the table past the drop's budget, so the drop gives up and the
/// `exp` index stays. The reader is released before this returns.
async fn disable_with_a_given_up_drop(s: &Scratch) {
    enable_exp(s).await;
    let reader = hold_reader(&s.db).await;
    s.engine
        .update_ttl(ACCOUNT, TABLE, "exp", false)
        .await
        .expect("disable TTL");
    // Bounded, so a drop that waits for the reader fails here instead of
    // hanging: the reader commits only after the drop returns.
    let gave_up = tokio::time::timeout(
        Duration::from_secs(30),
        s.engine.drop_ttl_index(ACCOUNT, TABLE, "exp"),
    )
    .await
    .expect("the drop gives up within its budget instead of waiting for the reader");
    assert!(gave_up.is_err(), "the drop gives up behind the reader");
    reader.commit().await.expect("release the reader");
    let def = index_def(&s.db).await.expect("the exp index stays");
    assert!(def.contains("'exp'::text"), "{def}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_ttl_worker_drops_an_index_a_disable_left_behind() {
    if base_conn().is_none() {
        return skip("the_ttl_worker_drops_an_index_a_disable_left_behind");
    }
    let s = scratch().await;
    table(&s).await;
    disable_with_a_given_up_drop(&s).await;

    let dropped = s
        .engine
        .drop_leftover_ttl_indexes_for_tests()
        .await
        .expect("the worker's pass");
    assert_eq!(dropped, 1);
    assert!(
        !index_exists(&s.db).await,
        "the leftover TTL index was dropped"
    );
    s.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_re_enable_on_another_attribute_replaces_an_index_a_disable_left_behind() {
    if base_conn().is_none() {
        return skip("a_re_enable_on_another_attribute_replaces_an_index_a_disable_left_behind");
    }
    let s = scratch().await;
    table(&s).await;
    disable_with_a_given_up_drop(&s).await;

    s.engine
        .update_ttl(ACCOUNT, TABLE, "exp2", true)
        .await
        .expect("re-enable TTL on exp2");
    s.engine
        .create_ttl_index(ACCOUNT, TABLE, "exp2")
        .await
        .expect("build the exp2 index");
    let def = index_def(&s.db).await.expect("a TTL index");
    assert!(def.contains("'exp2'::text"), "{def}");
    assert!(!def.contains("'exp'::text"), "{def}");
    assert_eq!(ttl_row(&s.db).await, (Some("exp2".to_owned()), Some(true)));
    s.cleanup().await;
}

/// An enable on another attribute during a disable's retrying drop waits for
/// the drop. If it committed between two attempts, its build could replace
/// the index and a later attempt drop the new one, leaving readiness TRUE
/// over no index.
#[tokio::test(flavor = "multi_thread")]
async fn an_enable_during_a_retrying_disable_drop_waits_for_the_drop() {
    if base_conn().is_none() {
        return skip("an_enable_during_a_retrying_disable_drop_waits_for_the_drop");
    }
    let s = scratch().await;
    table(&s).await;
    enable_exp(&s).await;
    let reader = hold_reader(&s.db).await;
    s.engine
        .update_ttl(ACCOUNT, TABLE, "exp", false)
        .await
        .expect("disable TTL");

    let engine = std::sync::Arc::new(s.engine.clone());
    let disable = {
        let engine = engine.clone();
        tokio::spawn(async move { engine.drop_ttl_index(ACCOUNT, TABLE, "exp").await })
    };
    tokio::time::sleep(Duration::from_millis(600)).await;
    let enable = {
        let engine = engine.clone();
        tokio::spawn(async move {
            engine.update_ttl(ACCOUNT, TABLE, "exp2", true).await?;
            engine.create_ttl_index(ACCOUNT, TABLE, "exp2").await
        })
    };
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        ttl_row(&s.db).await.0,
        None,
        "the enable committed while the disable's drop was still retrying"
    );

    reader.commit().await.expect("release the reader");
    tokio::time::timeout(Duration::from_secs(30), disable)
        .await
        .expect("the disable's drop returns")
        .expect("join the disable")
        .expect("the disable's drop completes once the reader is gone");
    tokio::time::timeout(Duration::from_secs(30), enable)
        .await
        .expect("the enable returns")
        .expect("join the enable")
        .expect("the enable builds its index");
    let def = index_def(&s.db).await.expect("the exp2 index");
    assert!(def.contains("'exp2'::text"), "{def}");
    assert_eq!(ttl_row(&s.db).await, (Some("exp2".to_owned()), Some(true)));

    drop(engine);
    s.cleanup().await;
}

/// A disable's drop that runs after an enable on another attribute has
/// committed and built its index leaves that index and its readiness alone.
#[tokio::test(flavor = "multi_thread")]
async fn a_disable_drop_after_a_later_enable_keeps_the_enable_index() {
    if base_conn().is_none() {
        return skip("a_disable_drop_after_a_later_enable_keeps_the_enable_index");
    }
    let s = scratch().await;
    table(&s).await;
    enable_exp(&s).await;
    s.engine
        .update_ttl(ACCOUNT, TABLE, "exp", false)
        .await
        .expect("disable TTL");
    s.engine
        .update_ttl(ACCOUNT, TABLE, "exp2", true)
        .await
        .expect("enable TTL on exp2");
    s.engine
        .create_ttl_index(ACCOUNT, TABLE, "exp2")
        .await
        .expect("build the exp2 index");

    // The disable's drop, late.
    s.engine
        .drop_ttl_index(ACCOUNT, TABLE, "exp")
        .await
        .expect("the late drop");
    let def = index_def(&s.db).await.expect("the exp2 index stays");
    assert!(def.contains("'exp2'::text"), "{def}");
    assert_eq!(ttl_row(&s.db).await, (Some("exp2".to_owned()), Some(true)));
    s.cleanup().await;
}
