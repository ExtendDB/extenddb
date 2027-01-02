// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Storage-level tests for what the control plane answers while a table is
//! `DELETING`.
//!
//! Amazon DynamoDB answers a second `DeleteTable` and an `UpdateTable` in that
//! window with `ResourceInUseException` and the sentence `Attempt to change a
//! resource which is still in use: Table is being deleted: <name>` (measured
//! 2026-10-24). The window is produced here by `delete_table` itself: with a
//! control-plane delay of one second or more the row is marked `DELETING` with
//! a scheduled transition, and these tests run no poller to finish it.
//!
//! Each test builds its own throwaway database, applies the shipped migrations
//! to it, and drops it when it passes. A failing test leaves its database behind
//! on purpose, named `eddb_delw_*`, so the state that failed can be inspected.
//!
//! Requires `EXTENDDB_TEST_PG_CONNECTION_STRING`, a base URL with no database
//! component (for example `postgresql://postgres@127.0.0.1:5432`), pointing at a
//! server whose role may create and drop databases. Without it every test here
//! reports a skip and passes, the same convention the wire suites use, unless
//! `EXTENDDB_TEST_PG_REQUIRED` is set, as in CI, which makes it a failure.
//!
//! The data-plane tests (`deleting_window/data_plane.rs`) pin the other half of
//! the window. DynamoDB serves `PutItem`, `GetItem`, `Query` and `Scan` on a
//! `DELETING` table for the first seconds of the window, then answers
//! `ResourceNotFoundException` while `DescribeTable` still reads `DELETING`
//! (measured 2026-10-25 and 2026-11-27). ExtendDB serves them for the whole
//! window and answers `ResourceNotFoundException` once the data table is
//! gone. Two `DeleteTable` calls on one `ACTIVE` table get one `200` and one
//! `ResourceInUseException` with the `Table is being deleted` sentence.

#[path = "deleting_window/data_plane.rs"]
mod data_plane;

use std::sync::Arc;

use extenddb_core::types::{
    AttributeDefinition, BillingMode, CreateTableInput, DeleteTableInput, GsiInput,
    KeySchemaElement, KeyType, Projection, ProjectionType, ScalarAttributeType, TableStatus,
    UpdateTableInput,
};
use extenddb_storage::TableEngine;
use extenddb_storage::error::StorageError;
use extenddb_storage_postgres::{PostgresConfig, PostgresEngine};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

#[path = "deleting_window/tags.rs"]
mod tags;
#[path = "deleting_window/ttl.rs"]
mod ttl;

const ACCOUNT: &str = "123456789012";
const REGION: &str = "us-east-1";
const TABLE: &str = "t_deleting_window";

struct Scratch {
    engine: PostgresEngine,
    catalog: PgPool,
    admin: PgPool,
    db_name: String,
}

impl Scratch {
    /// Drop the scratch database. Called only on the success path, so a failure
    /// leaves the database for inspection.
    async fn cleanup(self) {
        let Scratch {
            engine,
            catalog,
            admin,
            db_name,
        } = self;
        drop(engine);
        catalog.close().await;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE IF EXISTS \"{db_name}\" WITH (FORCE)"
        )))
        .execute(&admin)
        .await
        .expect("drop the scratch database");
        admin.close().await;
    }
}

/// The server's base URL from `EXTENDDB_TEST_PG_CONNECTION_STRING`, or
/// `None` to skip. With `EXTENDDB_TEST_PG_REQUIRED` set (CI sets it beside
/// the connection string) a missing or empty URL is a failure, so a typo in
/// the variable's name cannot turn the step green by skipping every test.
fn base_conn() -> Option<String> {
    let conn = std::env::var("EXTENDDB_TEST_PG_CONNECTION_STRING").unwrap_or_default();
    if conn.trim().is_empty() {
        assert!(
            std::env::var_os("EXTENDDB_TEST_PG_REQUIRED").is_none(),
            "EXTENDDB_TEST_PG_REQUIRED is set but EXTENDDB_TEST_PG_CONNECTION_STRING is not"
        );
        return None;
    }
    Some(conn.trim_end_matches('/').to_owned())
}

/// Every `.sql` file under `migrations/` and `data_migrations/`, each
/// directory in filename order.
fn shipped_migrations() -> Vec<String> {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut out = Vec::new();
    for dir in ["migrations", "data_migrations"] {
        let mut files: Vec<_> = std::fs::read_dir(root.join(dir))
            .expect("read the migrations directory")
            .map(|e| e.expect("directory entry").path())
            .filter(|p| p.extension().is_some_and(|e| e == "sql"))
            .collect();
        files.sort();
        for f in files {
            out.push(std::fs::read_to_string(&f).expect("read a migration file"));
        }
    }
    out
}

fn skip(test: &str) {
    eprintln!(
        "SKIP {test}: EXTENDDB_TEST_PG_CONNECTION_STRING is not set, so there is no PostgreSQL \
         to build a scratch catalog in."
    );
}

/// A scratch database with the shipped schema, a zero control-plane delay so
/// `create_table` completes inline, and an engine on it.
async fn scratch() -> Scratch {
    let base = base_conn().expect("caller checks base_conn() first");
    let db_name = format!("eddb_delw_{}", uuid::Uuid::new_v4().simple())[..24].to_owned();

    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!("{base}/postgres"))
        .await
        .expect("connect to the postgres maintenance database");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE DATABASE \"{db_name}\""
    )))
    .execute(&admin)
    .await
    .expect("create the scratch database");

    let url = format!("{base}/{db_name}");
    let catalog = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect to the scratch database");
    for sql in shipped_migrations() {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&catalog)
            .await
            .expect("apply a shipped migration");
    }
    set_delay(&catalog, "0").await;
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('index_propagation_delay_ms', '0') \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .execute(&catalog)
    .await
    .expect("pin the propagation delay to zero");
    sqlx::query("INSERT INTO accounts (account_id, account_name) VALUES ($1, $2)")
        .bind(ACCOUNT)
        .bind(format!("acct-{db_name}"))
        .execute(&catalog)
        .await
        .expect("seed the account row");

    let engine = PostgresEngine::new(
        &PostgresConfig {
            connection_string: url,
            pool_size: 10,
            max_item_size_bytes: 400_000,
        },
        REGION,
    )
    .await
    .expect("open a PostgresEngine on the scratch database");

    Scratch {
        engine,
        catalog,
        admin,
        db_name,
    }
}

/// Write the control-plane delay. The row is written, not only updated:
/// migration 1 seeds no setting.
async fn set_delay(catalog: &PgPool, seconds: &str) {
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('control_plane_delay_seconds', $1) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(seconds)
    .execute(catalog)
    .await
    .expect("set the control-plane delay");
}

async fn status_of(catalog: &PgPool, table: &str) -> Option<String> {
    sqlx::query_scalar("SELECT table_status FROM tables WHERE account_id = $1 AND table_name = $2")
        .bind(ACCOUNT)
        .bind(table)
        .fetch_optional(catalog)
        .await
        .expect("read the table status")
}

fn update_input(table: &str) -> UpdateTableInput {
    UpdateTableInput {
        table_name: table.to_owned(),
        billing_mode: None,
        provisioned_throughput: None,
        deletion_protection_enabled: Some(true),
        global_secondary_index_updates: None,
        attribute_definitions: None,
        stream_specification: None,
        table_class: None,
        on_demand_throughput: None,
        table_throughput_mode: None,
        vector_index_updates: None,
        warm_throughput: None,
        sse_specification: None,
        replica_updates: None,
    }
}

/// Create `table` with a single string hash key, completing inline (delay 0).
async fn create_table_named(s: &Scratch, table: &str) {
    s.engine
        .create_table(
            ACCOUNT,
            CreateTableInput {
                table_name: table.to_owned(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "pk".to_owned(),
                    key_type: KeyType::Hash,
                }],
                attribute_definitions: vec![AttributeDefinition {
                    attribute_name: "pk".to_owned(),
                    attribute_type: ScalarAttributeType::S,
                }],
                billing_mode: Some(BillingMode::PayPerRequest),
                ..Default::default()
            },
        )
        .await
        .expect("create the table");
    assert_eq!(
        status_of(&s.catalog, table).await.as_deref(),
        Some("ACTIVE")
    );
}

/// Create `TABLE` with a string hash key `pk` and a GSI `gsi1` on the string
/// `gk`, completing inline (delay 0).
async fn create_table_with_gsi(s: &Scratch) {
    let s_attr = |name: &str| AttributeDefinition {
        attribute_name: name.to_owned(),
        attribute_type: ScalarAttributeType::S,
    };
    let hash = |name: &str| KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type: KeyType::Hash,
    };
    s.engine
        .create_table(
            ACCOUNT,
            CreateTableInput {
                table_name: TABLE.to_owned(),
                key_schema: vec![hash("pk")],
                attribute_definitions: vec![s_attr("pk"), s_attr("gk")],
                billing_mode: Some(BillingMode::PayPerRequest),
                global_secondary_indexes: Some(vec![GsiInput {
                    index_name: "gsi1".to_owned(),
                    key_schema: vec![hash("gk")],
                    projection: Projection {
                        projection_type: ProjectionType::All,
                        non_key_attributes: None,
                    },
                    provisioned_throughput: None,
                    warm_throughput: None,
                }]),
                ..Default::default()
            },
        )
        .await
        .expect("create the table with gsi1");
}

/// Delete `TABLE` with a delay long enough that the row stays `DELETING` for
/// the rest of the test: the window held open.
async fn start_deleting(s: &Scratch) {
    set_delay(&s.catalog, "600").await;
    let desc = s
        .engine
        .delete_table(
            ACCOUNT,
            DeleteTableInput {
                table_name: TABLE.to_owned(),
            },
        )
        .await
        .expect("the first DeleteTable");
    assert_eq!(desc.table_status, TableStatus::Deleting);
    assert_eq!(
        status_of(&s.catalog, TABLE).await.as_deref(),
        Some("DELETING"),
        "the row must be DELETING for the rest of the test"
    );
}

/// Create `TABLE`, then delete it with the window held open.
async fn open_window(s: &Scratch) {
    create_table_named(s, TABLE).await;
    start_deleting(s).await;
}

/// A second DeleteTable during the window reports the table as being deleted,
/// not as absent, and leaves the row in place for the deletion under way.
#[tokio::test]
async fn a_second_delete_table_during_the_window_is_table_being_deleted() {
    if base_conn().is_none() {
        return skip("a_second_delete_table_during_the_window_is_table_being_deleted");
    }
    let s = scratch().await;
    open_window(&s).await;

    let err = s
        .engine
        .delete_table(
            ACCOUNT,
            DeleteTableInput {
                table_name: TABLE.to_owned(),
            },
        )
        .await
        .expect_err("DeleteTable on a DELETING table");
    assert!(
        matches!(&err, StorageError::TableBeingDeleted(name) if name == TABLE),
        "expected TableBeingDeleted({TABLE:?}), got {err:?}"
    );
    assert_eq!(
        status_of(&s.catalog, TABLE).await.as_deref(),
        Some("DELETING")
    );

    s.cleanup().await;
}

/// UpdateTable during the window reports the table as being deleted, not with
/// the sentence for the other non-ACTIVE statuses, and changes nothing.
#[tokio::test]
async fn update_table_during_the_window_is_table_being_deleted() {
    if base_conn().is_none() {
        return skip("update_table_during_the_window_is_table_being_deleted");
    }
    let s = scratch().await;
    open_window(&s).await;

    let err = s
        .engine
        .update_table(ACCOUNT, update_input(TABLE))
        .await
        .expect_err("UpdateTable on a DELETING table");
    assert!(
        matches!(&err, StorageError::TableBeingDeleted(name) if name == TABLE),
        "expected TableBeingDeleted({TABLE:?}), got {err:?}"
    );
    let protected: bool = sqlx::query_scalar(
        "SELECT deletion_protection_enabled FROM tables WHERE account_id = $1 AND table_name = $2",
    )
    .bind(ACCOUNT)
    .bind(TABLE)
    .fetch_one(&s.catalog)
    .await
    .expect("read the flag");
    assert!(!protected, "a refused UpdateTable must not have written");

    s.cleanup().await;
}

/// A CREATING table that is not a restore target is refused as being
/// created, from the read that refuses it.
#[tokio::test]
async fn update_table_on_a_creating_table_is_table_being_created() {
    if base_conn().is_none() {
        return skip("update_table_on_a_creating_table_is_table_being_created");
    }
    let s = scratch().await;
    open_window(&s).await;
    sqlx::query(
        "UPDATE tables SET table_status = 'CREATING' WHERE account_id = $1 AND table_name = $2",
    )
    .bind(ACCOUNT)
    .bind(TABLE)
    .execute(&s.catalog)
    .await
    .expect("mark CREATING");

    let err = s
        .engine
        .update_table(ACCOUNT, update_input(TABLE))
        .await
        .expect_err("UpdateTable on a CREATING table");
    assert!(
        matches!(&err, StorageError::TableBeingCreated(name) if name == TABLE),
        "expected TableBeingCreated({TABLE:?}), got {err:?}"
    );

    s.cleanup().await;
}

/// DeleteTable of a table that CreateTable is still creating, with and
/// without deletion protection, is refused as being created, and the row
/// stays CREATING.
#[tokio::test]
async fn delete_table_refuses_a_table_that_create_table_is_creating() {
    if base_conn().is_none() {
        return skip("delete_table_refuses_a_table_that_create_table_is_creating");
    }
    let s = scratch().await;
    set_delay(&s.catalog, "600").await;
    for (table, protected) in [("t_made", false), ("t_guarded", true)] {
        s.engine
            .create_table(
                ACCOUNT,
                CreateTableInput {
                    table_name: table.to_owned(),
                    key_schema: vec![KeySchemaElement {
                        attribute_name: "pk".to_owned(),
                        key_type: KeyType::Hash,
                    }],
                    attribute_definitions: vec![AttributeDefinition {
                        attribute_name: "pk".to_owned(),
                        attribute_type: ScalarAttributeType::S,
                    }],
                    billing_mode: Some(BillingMode::PayPerRequest),
                    deletion_protection_enabled: Some(protected),
                    ..Default::default()
                },
            )
            .await
            .expect("create the table");
        let err = s
            .engine
            .delete_table(
                ACCOUNT,
                DeleteTableInput {
                    table_name: table.to_owned(),
                },
            )
            .await
            .expect_err("DeleteTable of a table that CreateTable is creating");
        assert!(
            matches!(&err, StorageError::TableBeingCreated(name) if name == table),
            "{table}: expected TableBeingCreated, got {err:?}"
        );
        assert_eq!(
            status_of(&s.catalog, table).await.as_deref(),
            Some("CREATING"),
            "{table}"
        );
    }

    s.cleanup().await;
}

/// Two concurrent DeleteTable calls on one ACTIVE table: the first locks the
/// row `FOR UPDATE` and marks it DELETING; the second, blocked on that lock,
/// reads the row again after the commit, finds it DELETING, and answers
/// TableBeingDeleted. Ten rounds, a fresh table each; one row per table,
/// DELETING, and its data table present.
#[tokio::test]
async fn two_concurrent_delete_tables_have_one_winner() {
    if base_conn().is_none() {
        return skip("two_concurrent_delete_tables_have_one_winner");
    }
    let s = scratch().await;
    let engine = Arc::new(s.engine.clone());

    for round in 0..10 {
        let table = format!("t_pair_{round}");
        set_delay(&s.catalog, "0").await;
        create_table_named(&s, &table).await;
        set_delay(&s.catalog, "600").await;

        let tasks: Vec<_> = (0..2)
            .map(|_| {
                let engine = Arc::clone(&engine);
                let table = table.clone();
                tokio::spawn(async move {
                    engine
                        .delete_table(ACCOUNT, DeleteTableInput { table_name: table })
                        .await
                })
            })
            .collect();
        let mut ok = 0;
        let mut being_deleted = 0;
        for task in tasks {
            match task.await.expect("task") {
                Ok(_) => ok += 1,
                Err(StorageError::TableBeingDeleted(name)) if name == table => being_deleted += 1,
                Err(other) => panic!("round {round}: unexpected {other:?}"),
            }
        }
        assert_eq!((ok, being_deleted), (1, 1), "round {round}");

        let rows: Vec<(String, String)> = sqlx::query_as(
            "SELECT table_status, table_id FROM tables WHERE account_id = $1 AND table_name = $2",
        )
        .bind(ACCOUNT)
        .bind(&table)
        .fetch_all(&s.catalog)
        .await
        .expect("rows");
        assert_eq!(rows.len(), 1, "round {round}: one catalog row");
        assert_eq!(rows[0].0, "DELETING", "round {round}");
        let present: Option<String> = sqlx::query_scalar("SELECT to_regclass($1)::text")
            .bind(format!("\"_ddb_{}\"", rows[0].1))
            .fetch_one(&s.catalog)
            .await
            .expect("to_regclass");
        assert!(
            present.is_some(),
            "round {round}: the data table is still there"
        );
    }

    drop(engine);
    s.cleanup().await;
}

/// The backup reconciler removes an abandoned restore target through
/// `abort_restore`, which marks its row DELETING and then drops its data
/// table. The target was never served, and the service answers a table it is
/// still restoring as not found, so the data plane keeps answering it that
/// way while the drop waits, where a table DeleteTable marked is served. A
/// transaction holding ACCESS SHARE on the data table keeps the drop waiting.
#[tokio::test]
async fn an_abandoned_restore_target_being_removed_is_not_found() {
    if base_conn().is_none() {
        return skip("an_abandoned_restore_target_being_removed_is_not_found");
    }
    let s = scratch().await;
    create_table_named(&s, TABLE).await;
    // A restore target: CREATING with no scheduled transition.
    let table_id: String = sqlx::query_scalar(
        "UPDATE tables SET table_status = 'CREATING', status_transition_at = NULL \
         WHERE account_id = $1 AND table_name = $2 RETURNING table_id",
    )
    .bind(ACCOUNT)
    .bind(TABLE)
    .fetch_one(&s.catalog)
    .await
    .expect("make the table a restore target");

    register_restore(&s, &table_id, "RUNNING").await;

    let mut holder = s.catalog.begin().await.expect("the holder's transaction");
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "LOCK TABLE \"_ddb_{table_id}\" IN ACCESS SHARE MODE"
    )))
    .execute(&mut *holder)
    .await
    .expect("hold the data table");

    let removal = s.engine.abort_restore(&table_id);
    let check = async {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while status_of(&s.catalog, TABLE).await.as_deref() != Some("DELETING") {
            assert!(
                std::time::Instant::now() < deadline,
                "the removal did not claim the restore target within 30 s"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let key_info = s.engine.table_key_info(ACCOUNT, TABLE).await;
        holder.rollback().await.expect("release the data table");
        key_info
    };
    let (claimed, key_info) = tokio::join!(removal, check);
    assert!(
        claimed.expect("the removal"),
        "the removal claimed the target"
    );
    assert!(
        matches!(&key_info, Err(StorageError::TableNotFound(name)) if name == TABLE),
        "expected TableNotFound({TABLE:?}) while the restore target is removed, got {key_info:?}"
    );
    assert_eq!(
        status_of(&s.catalog, TABLE).await,
        None,
        "the removal dropped the row"
    );

    s.cleanup().await;
}

/// The job record a restore writes beside its target, with `status`.
async fn register_restore(s: &Scratch, table_id: &str, status: &str) {
    sqlx::query(
        "INSERT INTO table_restores (table_id, source_backup_arn, source_table_arn, \
         restore_date_time, status, kind, owner_generation, heartbeat_at) \
         VALUES ($1, 'arn:aws:dynamodb:us-east-1:123456789012:table/src/backup/01', \
         'arn:aws:dynamodb:us-east-1:123456789012:table/src', NOW(), $2, 'legacy', 0, NOW())",
    )
    .bind(table_id)
    .bind(status)
    .execute(&s.catalog)
    .await
    .expect("register the restore");
}

/// A `DELETING` row with a restore record, as `abort_restore` of v1.0.0 and
/// v1.1.0 leaves its claim (transition time `NOW()`): a row that outlives an
/// upgrade when its drop failed, or that a server of those releases writes
/// into a shared catalog. The data plane reads it, and `index_info`, by its
/// restore record: `RUNNING` and `FAILED` are a restore target under removal,
/// not found; `DONE` is a restored table that `DeleteTable` marked, served.
#[tokio::test]
async fn a_restore_target_claimed_by_an_earlier_release_is_not_found() {
    if base_conn().is_none() {
        return skip("a_restore_target_claimed_by_an_earlier_release_is_not_found");
    }
    let s = scratch().await;
    for (table, restore) in [
        ("t_running", "RUNNING"),
        ("t_failed", "FAILED"),
        ("t_done", "DONE"),
    ] {
        create_table_named(&s, table).await;
        let table_id: String = sqlx::query_scalar(
            "UPDATE tables SET table_status = 'DELETING', status_transition_at = NOW() \
             WHERE account_id = $1 AND table_name = $2 RETURNING table_id",
        )
        .bind(ACCOUNT)
        .bind(table)
        .fetch_one(&s.catalog)
        .await
        .expect("claim the table as an earlier release does");
        register_restore(&s, &table_id, restore).await;

        let key_info = s.engine.table_key_info(ACCOUNT, table).await.map(|_| ());
        let index = s
            .engine
            .index_info(ACCOUNT, table, "gsi1")
            .await
            .map(|_| ());
        let gone = || Err(StorageError::TableNotFound(table.to_owned()));
        let (want_key_info, want_index) = if restore == "DONE" {
            (Ok(()), Err(StorageError::IndexNotFound("gsi1".to_owned())))
        } else {
            (gone(), gone())
        };
        assert_eq!(
            format!("{key_info:?}"),
            format!("{want_key_info:?}"),
            "{restore}"
        );
        assert_eq!(format!("{index:?}"), format!("{want_index:?}"), "{restore}");
    }
    s.cleanup().await;
}
