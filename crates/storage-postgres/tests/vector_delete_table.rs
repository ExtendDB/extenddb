// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Storage-level tests for DeleteTable on a table whose vector index an
//! UpdateTable is still building.
//!
//! The service refuses the delete until the index is ACTIVE, with the text a
//! table with a CREATING global secondary index gets (measured in us-east-1 on
//! 2026-12-12, twice on each of two tables, with `Backfilling` true; and twice
//! on each of two tables with deletion protection on, which answers the same
//! text rather than the protection refusal). The catalog row is set by hand to
//! each state an UpdateTable build passes through, so these tests need no
//! pgvector.
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`, a base URL with no database
//! component. Without it every test here reports a skip and passes.

#[path = "common/stream_disable_fixture.rs"]
#[allow(unused_imports)]
mod fixture;

use extenddb_core::types::DeleteTableInput;
use fixture::{
    ACCOUNT, Scratch, StorageError, TableDescription, TableEngine, base_conn, scratch, table_input,
};

/// The service's DeleteTable answer while an index build is in flight.
const BUILD_IN_FLIGHT: &str = "Attempt to change a resource which is still in use: Cannot \
                               delete table while indexes are being created, updated, or \
                               deleted.";

fn skip(test: &str) {
    eprintln!("SKIP {test}: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
}

/// A scratch database holding the ACTIVE table `t`, with the control-plane
/// delay set to `delay` seconds after the table is created.
async fn with_table(delay: &str, protected: bool) -> Scratch {
    let s = scratch().await;
    let mut input = table_input("t", false);
    input.deletion_protection_enabled = Some(protected);
    s.engine.create_table(ACCOUNT, input).await.expect("create");
    sqlx::query("UPDATE settings SET value = $1 WHERE key = 'control_plane_delay_seconds'")
        .bind(delay)
        .execute(&s.db)
        .await
        .expect("set the control-plane delay");
    s
}

/// Give `t` a vector index in the given build state, as UpdateTable and its
/// build leave the catalog row.
async fn add_vector_index(s: &Scratch, status: &str, backfilling: Option<bool>) {
    add_vector_index_to(s, "t", status, backfilling).await;
}

async fn add_vector_index_to(s: &Scratch, table: &str, status: &str, backfilling: Option<bool>) {
    sqlx::query(
        "INSERT INTO vector_indexes \
         (table_id, index_id, index_name, dimensions, distance_function, vector_attribute, \
          projection, index_status, backfilling) \
         SELECT table_id, 'vix-' || table_name, 'vix', 3, 'COSINE', \
                '{\"AttributeName\": \"embedding\"}'::jsonb, \
                '{\"ProjectionType\": \"ALL\"}'::jsonb, $1, $2 \
         FROM tables WHERE table_name = $3",
    )
    .bind(status)
    .bind(backfilling)
    .bind(table)
    .execute(&s.db)
    .await
    .expect("insert the vector index row");
}

async fn delete_t(s: &Scratch) -> Result<TableDescription, StorageError> {
    s.engine
        .delete_table(
            ACCOUNT,
            DeleteTableInput {
                table_name: "t".to_owned(),
            },
        )
        .await
}

fn assert_refused(result: Result<TableDescription, StorageError>, case: &str) {
    match result {
        Err(StorageError::IndexesInUse(message)) => assert_eq!(message, BUILD_IN_FLIGHT, "{case}"),
        other => panic!("{case}: expected IndexesInUse, got {other:?}"),
    }
}

async fn table_status(s: &Scratch) -> Option<String> {
    sqlx::query_scalar("SELECT table_status FROM tables WHERE table_name = 't'")
        .fetch_optional(&s.db)
        .await
        .expect("read the table row")
}

async fn flip_active(s: &Scratch) {
    sqlx::query("UPDATE vector_indexes SET index_status = 'ACTIVE', backfilling = NULL")
        .execute(&s.db)
        .await
        .expect("flip the index ACTIVE");
}

/// While the build is allocating (`backfilling` false) or backfilling (true),
/// DeleteTable is refused on the immediate and the deferred path, and the
/// table stays ACTIVE. Once the index is ACTIVE the same request deletes it.
#[tokio::test]
async fn delete_table_during_a_vector_index_build_is_refused() {
    let test = "delete_table_during_a_vector_index_build_is_refused";
    if base_conn().is_none() {
        return skip(test);
    }
    for delay in ["0", "5"] {
        for backfilling in [false, true] {
            let case = format!("delay {delay}, backfilling {backfilling}");
            let s = with_table(delay, false).await;
            add_vector_index(&s, "CREATING", Some(backfilling)).await;
            assert_refused(delete_t(&s).await, &case);
            assert_eq!(table_status(&s).await.as_deref(), Some("ACTIVE"), "{case}");

            flip_active(&s).await;
            delete_t(&s)
                .await
                .unwrap_or_else(|e| panic!("{case}: delete after the build: {e:?}"));
            s.cleanup().await;
        }
    }
}

/// Deletion protection does not change the answer: the service refuses with
/// the in-use text, not the protection ValidationException.
#[tokio::test]
async fn a_protected_table_with_a_vector_build_gets_the_in_use_text() {
    let test = "a_protected_table_with_a_vector_build_gets_the_in_use_text";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = with_table("0", true).await;
    add_vector_index(&s, "CREATING", Some(true)).await;
    assert_refused(delete_t(&s).await, "protected");
    flip_active(&s).await;
    match delete_t(&s).await {
        Err(StorageError::DeletionProtected(_)) => {}
        other => panic!("after the build: expected DeletionProtected, got {other:?}"),
    }
    s.cleanup().await;
}

/// A build whose ACTIVE flip has not committed is still in flight: the
/// DeleteTable that runs beside it is refused rather than dropping the table
/// under the build. Once the flip commits, the delete goes through.
#[tokio::test]
async fn an_uncommitted_active_flip_still_refuses_the_delete() {
    let test = "an_uncommitted_active_flip_still_refuses_the_delete";
    if base_conn().is_none() {
        return skip(test);
    }
    for delay in ["0", "5"] {
        let s = with_table(delay, false).await;
        add_vector_index(&s, "CREATING", Some(true)).await;
        let mut flip = s.db.begin().await.expect("begin the flip");
        sqlx::query("UPDATE vector_indexes SET index_status = 'ACTIVE', backfilling = NULL")
            .execute(&mut *flip)
            .await
            .expect("flip, uncommitted");
        // A delete that does not refuse waits on the open flip's row lock
        // for good, so it is given a deadline.
        let during = tokio::time::timeout(std::time::Duration::from_secs(10), delete_t(&s))
            .await
            .unwrap_or_else(|_| {
                panic!("delay {delay}: DeleteTable did not refuse and blocked behind the open flip")
            });
        assert_refused(during, &format!("delay {delay}, flip open"));
        assert_eq!(table_status(&s).await.as_deref(), Some("ACTIVE"));
        flip.commit().await.expect("commit the flip");
        delete_t(&s)
            .await
            .unwrap_or_else(|e| panic!("delay {delay}: delete after the flip: {e:?}"));
        s.cleanup().await;
    }
}

/// A vector index that CreateTable made is ACTIVE with no `backfilling`, and
/// does not hold the delete up.
#[tokio::test]
async fn an_active_vector_index_does_not_refuse_the_delete() {
    let test = "an_active_vector_index_does_not_refuse_the_delete";
    if base_conn().is_none() {
        return skip(test);
    }
    let s = with_table("0", false).await;
    add_vector_index(&s, "ACTIVE", None).await;
    delete_t(&s).await.expect("delete");
    assert_eq!(table_status(&s).await, None);
    s.cleanup().await;
}

/// A build on another table does not hold this table's delete up.
#[tokio::test]
async fn a_build_on_another_table_does_not_refuse_the_delete() {
    let test = "a_build_on_another_table_does_not_refuse_the_delete";
    if base_conn().is_none() {
        return skip(test);
    }
    for delay in ["0", "5"] {
        let s = with_table(delay, false).await;
        s.engine
            .create_table(ACCOUNT, table_input("u", false))
            .await
            .expect("create u");
        add_vector_index_to(&s, "u", "CREATING", Some(true)).await;
        delete_t(&s)
            .await
            .unwrap_or_else(|e| panic!("delay {delay}: delete of t: {e:?}"));
        s.cleanup().await;
    }
}
