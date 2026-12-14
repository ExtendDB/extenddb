// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! CreateTable and DeleteTable with a stream on both layouts: the shared one
//! (catalog and data tables in one database) and the two-database one
//! `extenddb init` creates.
//!
//! The window tests hold the data DDL with an event trigger that waits on an
//! advisory lock the test owns, so the window stays open while the test reads.
//!
//! Needs `EXTENDDB_TEST_PG_CONNECTION_STRING` (host-only, with a user and
//! password); skips otherwise.

#[path = "common/stream_disable_fixture.rs"]
mod fixture;

use std::time::Duration;

use extenddb_core::types::DeleteTableInput;
use fixture::*;

/// Hold every CREATE TABLE on the data database until the returned lock is
/// released.
async fn hold_data_ddl(s: &Scratch) -> (sqlx::pool::PoolConnection<sqlx::Postgres>, i64) {
    let key = i64::from(uuid::Uuid::new_v4().as_u128() as u32);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION hold_ddl() RETURNS event_trigger LANGUAGE plpgsql AS \
         $$ BEGIN PERFORM pg_advisory_lock({key}); PERFORM pg_advisory_unlock({key}); END $$; \
         CREATE EVENT TRIGGER hold_create ON ddl_command_start \
         WHEN TAG IN ('CREATE TABLE') EXECUTE FUNCTION hold_ddl();"
    )))
    .execute(&s.data)
    .await
    .expect("install the event trigger");
    let mut lock = s.data.acquire().await.expect("lock connection");
    sqlx::query("SELECT pg_advisory_lock($1)")
        .bind(key)
        .execute(&mut *lock)
        .await
        .expect("take the lock");
    (lock, key)
}

async fn release(mut lock: sqlx::pool::PoolConnection<sqlx::Postgres>, key: i64) {
    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(key)
        .execute(&mut *lock)
        .await
        .expect("release the lock");
}

/// Wait until the catalog row carries its stream label: the window is open.
async fn wait_for_window(s: &Scratch, name: &str) {
    for _ in 0..200 {
        let label: Option<Option<String>> =
            sqlx::query_scalar("SELECT stream_label FROM tables WHERE table_name = $1")
                .bind(name)
                .fetch_optional(&s.db)
                .await
                .expect("read the label");
        if label.flatten().is_some() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("the catalog row never got its stream label");
}

async fn describe_in_window(s: &Scratch, name: &str) -> String {
    s.engine
        .describe_table(
            ACCOUNT,
            DescribeTableInput {
                table_name: name.to_owned(),
            },
        )
        .await
        .expect("describe the table in the window")
        .latest_stream_arn
        .expect("the table shows a stream arn")
}

/// A reader holding a LatestStreamArn can describe and list that stream.
async fn describe_stream_in_the_window(s: Scratch) {
    let (lock, key) = hold_data_ddl(&s).await;
    let create = s.engine.create_table(ACCOUNT, table_input("t653w", true));
    let reader = async {
        wait_for_window(&s, "t653w").await;
        let arn = describe_in_window(&s, "t653w").await;
        let described = s
            .engine
            .describe_stream(
                ACCOUNT,
                &DescribeStreamInput {
                    stream_arn: arn.clone(),
                    limit: None,
                    exclusive_start_shard_id: None,
                },
            )
            .await;
        let (listed, _) = s
            .engine
            .list_streams(ACCOUNT, Some("t653w"), 100, None)
            .await
            .expect("list streams");
        release(lock, key).await;
        (arn, described, listed)
    };
    let (created, (arn, described, listed)) = tokio::join!(create, reader);
    created.expect("create with a stream");
    assert!(
        described.is_ok(),
        "DescribeStream on the LatestStreamArn in the window: {described:?}"
    );
    assert!(
        listed.iter().any(|x| x.stream_arn == arn),
        "ListStreams leaves the LatestStreamArn out in the window"
    );
    s.cleanup().await;
}

/// A disable that is accepted in the window leaves no open shard behind: the
/// create may not insert shards under a label the disable already closed.
async fn disable_in_the_window(s: Scratch) {
    let (lock, key) = hold_data_ddl(&s).await;
    let create = s.engine.create_table(ACCOUNT, table_input("t653d", true));
    let disabler = async {
        wait_for_window(&s, "t653d").await;
        let input = serde_json::json!({
            "TableName": "t653d",
            "StreamSpecification": {"StreamEnabled": false},
        });
        let out = s
            .engine
            .update_table(ACCOUNT, serde_json::from_value(input).expect("input"))
            .await;
        release(lock, key).await;
        out
    };
    let (created, disabled) = tokio::join!(create, disabler);
    created.expect("create with a stream");
    if disabled.is_ok() {
        let table_id: String = sqlx::query_scalar("SELECT table_id FROM tables")
            .fetch_one(&s.db)
            .await
            .expect("table id");
        let open = open_shard_ids(&s, &table_id).await;
        assert!(
            open.is_empty(),
            "the disable was accepted but {} shard(s) stay open: {open:?}",
            open.len()
        );
    }
    s.cleanup().await;
}

async fn count(pool: &PgPool, table: &'static str) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM {table}")))
        .fetch_one(pool)
        .await
        .expect("count rows")
}

async fn create_inserts_four_shards(s: Scratch) {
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

async fn refused_data_ddl_leaves_no_stream_rows(s: Scratch) {
    sqlx::raw_sql(
        "CREATE FUNCTION refuse_ddl() RETURNS event_trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE EXCEPTION 'refused'; END $$; \
         CREATE EVENT TRIGGER refuse_create ON ddl_command_start \
         WHEN TAG IN ('CREATE TABLE') EXECUTE FUNCTION refuse_ddl();",
    )
    .execute(&s.data)
    .await
    .expect("install the event trigger");
    let err = s
        .engine
        .create_table(ACCOUNT, table_input("t653f", true))
        .await
        .expect_err("the data DDL is refused");
    assert!(matches!(err, StorageError::Internal(_)), "{err:?}");
    assert_eq!(count(&s.db, "tables").await, 0);
    assert_eq!(
        count(&s.data, "stream_shards").await,
        0,
        "orphaned stream_shards rows"
    );
    s.cleanup().await;
}

/// DeleteTable keeps the stream: its shards stay, closed, with the record
/// written before the delete.
async fn delete_keeps_the_stream(s: Scratch) {
    let created = s
        .engine
        .create_table(ACCOUNT, table_input("t653k", true))
        .await
        .expect("create with a stream");
    let arn = created.latest_stream_arn.expect("stream arn");
    activate(&s, "t653k").await;
    put(&s, "t653k", "k0", StreamViewType::NewAndOldImages).await;
    s.engine
        .delete_table(
            ACCOUNT,
            DeleteTableInput {
                table_name: "t653k".to_owned(),
            },
        )
        .await
        .expect("delete");
    let stream = describe_stream(&s, &arn).await;
    assert!(matches!(stream.stream_status, StreamStatus::Disabled));
    assert_eq!(stream.shards.len(), 4);
    assert!(open_shard_ids(&s, &created.table_id).await.is_empty());
    assert_eq!(record_count(&s).await, 1);
    s.cleanup().await;
}

macro_rules! on_both_layouts {
    ($name:ident, $body:ident) => {
        mod $name {
            use super::*;

            #[tokio::test]
            async fn shared() {
                if base_conn().is_none() {
                    eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
                    return;
                }
                $body(shared_layout().await).await;
            }

            #[tokio::test]
            async fn two_databases() {
                if base_conn().is_none() {
                    eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
                    return;
                }
                $body(scratch_split().await).await;
            }
        }
    };
}

/// One database for catalog and data tables. Migration 14 drops the foreign
/// key from `stream_shards` to `tables`, so a deleted table keeps its stream.
async fn shared_layout() -> Scratch {
    scratch().await
}

on_both_layouts!(create, create_inserts_four_shards);
on_both_layouts!(refused_ddl, refused_data_ddl_leaves_no_stream_rows);
on_both_layouts!(describe_stream, describe_stream_in_the_window);
on_both_layouts!(disable, disable_in_the_window);
on_both_layouts!(delete, delete_keeps_the_stream);
