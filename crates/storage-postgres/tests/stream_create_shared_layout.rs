// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! CreateTable with a stream on the shared layout, where the catalog and the
//! data tables are one database and `stream_shards` keeps its foreign key to
//! `tables`.
//!
//! Needs `EXTENDDB_TEST_PG_CONNECTION_STRING` (host-only, e.g.
//! `postgres://user:pass@127.0.0.1:5432`); skips otherwise. Each test builds
//! its own scratch database and drops it afterwards.

#[path = "common/stream_disable_fixture.rs"]
mod fixture;

use fixture::*;

/// The shared layout: the fixture drops the foreign key to match the
/// two-database layout, so put it back.
async fn shared_layout() -> Scratch {
    let s = scratch().await;
    sqlx::query(
        "ALTER TABLE stream_shards ADD CONSTRAINT stream_shards_table_id_fkey \
         FOREIGN KEY (table_id) REFERENCES tables(table_id) ON DELETE CASCADE",
    )
    .execute(&s.db)
    .await
    .expect("restore the shared layout's foreign key");
    s
}

async fn count(s: &Scratch, table: &'static str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
        .fetch_one(&s.db)
        .await
        .expect("count rows")
}

#[tokio::test]
async fn create_with_a_stream_inserts_four_shards() {
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = shared_layout().await;
    let created = s
        .engine
        .create_table(ACCOUNT, table_input("t653", true))
        .await
        .expect("create with a stream");
    let arn = created.latest_stream_arn.expect("stream arn");
    let table_id: String = sqlx::query_scalar("SELECT table_id FROM tables")
        .fetch_one(&s.db)
        .await
        .expect("table id");
    assert_eq!(open_shard_ids(&s, &table_id).await.len(), 4);
    let stream = describe_stream(&s, &arn).await;
    assert!(matches!(stream.stream_status, StreamStatus::Enabled));
    assert_eq!(stream.shards.len(), 4);
    s.cleanup().await;
}

#[tokio::test]
async fn create_that_fails_after_the_catalog_commit_leaves_no_stream_rows() {
    if base_conn().is_none() {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    }
    let s = shared_layout().await;
    // Refuse the data table's DDL once the catalog row is committed.
    sqlx::raw_sql(
        "CREATE FUNCTION refuse_ddl() RETURNS event_trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'refused'; END $$; \
         CREATE EVENT TRIGGER refuse_create ON ddl_command_start \
         WHEN TAG IN ('CREATE TABLE') EXECUTE FUNCTION refuse_ddl();",
    )
    .execute(&s.db)
    .await
    .expect("install the event trigger");
    let err = s
        .engine
        .create_table(ACCOUNT, table_input("t653f", true))
        .await
        .expect_err("the data DDL is refused");
    assert!(matches!(err, StorageError::Internal(_)), "{err:?}");
    assert_eq!(count(&s, "tables").await, 0);
    assert_eq!(count(&s, "stream_shards").await, 0);
    s.cleanup().await;
}
