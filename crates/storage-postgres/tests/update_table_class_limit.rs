// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! A `TableClass` that `update_table` refuses at the limit of two class
//! changes of a table in 30 days stores the changes dated after the database's
//! `now` as `now`, in the transaction that decides the refusal (#2013).
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`, a base URL with no database
//! component, pointing at a server whose role may create and drop databases.
//! Without it the test reports a skip and passes. With
//! `EXTENDDB_TEST_PG_REQUIRED` set to any value but `0`, the fixture's
//! `base_conn` fails the test instead.

// The fixture re-exports the types the stream disable tests need; this file
// uses its scratch database and table input only.
#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use fixture::{ACCOUNT, activate, base_conn, scratch, table_input};

const TABLE: &str = "t_update_table_class_limit";

#[tokio::test]
async fn a_refusal_at_the_limit_stores_changes_dated_ahead_as_now() {
    if base_conn().is_none() {
        eprintln!(
            "SKIP a_refusal_at_the_limit_stores_changes_dated_ahead_as_now: \
             EXTENDDB_TEST_PG_CONNECTION_STRING is not set, so there is no PostgreSQL to build \
             a scratch catalog in."
        );
        return;
    }
    let s = scratch().await;
    s.engine
        .create_table(ACCOUNT, table_input(TABLE, false))
        .await
        .expect("create the table");
    activate(&s, TABLE).await;
    let now: f64 = sqlx::query_scalar("SELECT EXTRACT(EPOCH FROM NOW())::FLOAT8")
        .fetch_one(&s.db)
        .await
        .expect("read the database clock");
    #[allow(clippy::cast_possible_truncation)]
    let now = now.floor() as i64;
    let ahead = now + 40 * 24 * 60 * 60;
    sqlx::query(
        "UPDATE tables SET table_class_updates = $1, status_transition_at = NULL \
         WHERE account_id = $2 AND table_name = $3",
    )
    .bind(format!("[{ahead},{ahead}]"))
    .bind(ACCOUNT)
    .bind(TABLE)
    .execute(&s.db)
    .await
    .expect("two changes dated 40 days ahead");

    let update =
        serde_json::json!({"TableName": TABLE, "TableClass": "STANDARD_INFREQUENT_ACCESS"});
    let refused = s
        .engine
        .update_table(ACCOUNT, serde_json::from_value(update).expect("input"))
        .await;
    assert!(
        matches!(refused, Err(StorageError::LimitExceeded(_))),
        "{refused:?}"
    );
    let (stored, class): (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT table_class_updates, table_class FROM tables \
         WHERE account_id = $1 AND table_name = $2",
    )
    .bind(ACCOUNT)
    .bind(TABLE)
    .fetch_one(&s.db)
    .await
    .expect("read the row");
    let stored: Vec<i64> =
        serde_json::from_str(&stored.expect("stored changes")).expect("an array");
    assert_eq!(stored.len(), 2, "{stored:?}");
    assert!(
        stored.iter().all(|at| (now..now + 60).contains(at)),
        "{stored:?} not dated at {now}"
    );
    assert_eq!(class, None, "the class stays");
    s.cleanup().await;
}
