// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `PostgresEngine::new` on a catalog whose `data_database_connection_string`
//! row holds a string that sqlx refuses: the error names the refused part
//! and quotes no value of the row. The test works in a scratch database on
//! the server that `EXTENDDB_TEST_PG_CONNECTION_STRING` names, and drops it
//! at the end.

use extenddb_storage_postgres::{PostgresConfig, PostgresEngine, apply_all_migrations};
use sqlx::postgres::PgPoolOptions;

/// A raw `&` in the password parameter makes `RETPW` the value of
/// `sslmode`.
const REFUSED_ROW: &str =
    "postgresql://extenddb@127.0.0.1:1/extenddb_data?password=SEC&sslmode=RETPW";

/// The server's base URL, or `None` to skip. With `EXTENDDB_TEST_PG_REQUIRED`
/// set to any value but `0`, a job that must reach a server fails here
/// instead.
fn base_conn() -> Option<String> {
    let conn = std::env::var("EXTENDDB_TEST_PG_CONNECTION_STRING").unwrap_or_default();
    if conn.is_empty() {
        let required =
            std::env::var("EXTENDDB_TEST_PG_REQUIRED").is_ok_and(|v| !v.is_empty() && v != "0");
        assert!(
            !required,
            "EXTENDDB_TEST_PG_CONNECTION_STRING is not set, and EXTENDDB_TEST_PG_REQUIRED says \
             this job must reach a PostgreSQL server"
        );
        return None;
    }
    Some(conn.trim_end_matches('/').to_owned())
}

/// The error of `PostgresEngine::new` on a scratch catalog whose data
/// connection string row is `row(base, scratch database name)`, or `None`
/// to skip.
async fn engine_error_with_row(row: impl Fn(&str, &str) -> String) -> Option<String> {
    let Some(base) = base_conn() else {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return None;
    };
    let db_name = format!(
        "eddb_data_row_{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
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
    let catalog_url = format!("{base}/{db_name}");
    let catalog = PgPoolOptions::new()
        .max_connections(1)
        .connect(&catalog_url)
        .await
        .expect("connect to the scratch database");
    apply_all_migrations(&catalog, &catalog)
        .await
        .expect("apply the crate's migrations");
    sqlx::query(
        "INSERT INTO settings (key, value) VALUES ('data_database_connection_string', $1) \
         ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
    )
    .bind(row(&base, &db_name))
    .execute(&catalog)
    .await
    .expect("store the refused row");
    catalog.close().await;

    let config = PostgresConfig {
        connection_string: catalog_url,
        pool_size: 2,
        max_item_size_bytes: 400 * 1024,
    };
    let opened = PostgresEngine::new(&config, "us-east-1").await;
    let text = opened.err().map(|e| e.to_string());

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS \"{db_name}\" WITH (FORCE)"
    )))
    .execute(&admin)
    .await
    .expect("drop the scratch database");
    admin.close().await;
    Some(text.expect("the engine refuses the stored row"))
}

#[tokio::test]
async fn a_stored_data_row_sqlx_refuses_is_named_without_its_value() {
    let Some(text) = engine_error_with_row(|_, _| REFUSED_ROW.to_owned()).await else {
        return;
    };
    assert!(text.contains("data database connection failed"), "{text}");
    assert!(text.contains("sslmode parameter"), "{text}");
    assert!(!text.contains("RETPW"), "{text}");
    assert!(!text.contains("SEC"), "{text}");
    assert!(!text.contains("password="), "{text}");
}

/// A row on the test's own server whose password parameter holds a raw `&`
/// before `user=RETPW`: sqlx reads `RETPW` as the user name, and the server
/// quotes it when it refuses the login.
#[tokio::test]
async fn a_stored_data_row_with_a_user_after_the_password_is_refused() {
    let row = |base: &str, db_name: &str| {
        let mut url = url::Url::parse(base).expect("the base is a URL");
        url.set_password(None).expect("the base has a host");
        url.set_path(db_name);
        url.set_query(Some("password=SEC&user=RETPW"));
        url.to_string()
    };
    let Some(text) = engine_error_with_row(row).await else {
        return;
    };
    assert!(text.contains("data database connection failed"), "{text}");
    assert!(
        text.contains("the user parameter comes after the password parameter"),
        "{text}"
    );
    assert!(!text.contains("RETPW"), "{text}");
    assert!(!text.contains("SEC"), "{text}");
}
