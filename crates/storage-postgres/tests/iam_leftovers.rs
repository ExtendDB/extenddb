// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A deleted principal or account leaves nothing for one created later with
//! its name or id (`extenddb_storage::iam_leftovers_conformance`), and a login
//! name that holds U+0000 is counted and names nobody (#2064). The test
//! works in a scratch database on the server that
//! `EXTENDDB_TEST_PG_CONNECTION_STRING` names, and drops it at the end.

use extenddb_storage::management_store::{
    AdminStore, ManagementStore, PasswordHashStore, RateLimitStore,
};
use extenddb_storage_postgres::{PostgresCatalogStore, apply_all_migrations};
use sqlx::postgres::PgPoolOptions;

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

async fn failures(store: &PostgresCatalogStore, principal: &str, source_ip: &str) -> i64 {
    store
        .count_principal_failures(principal, source_ip, WINDOW_SECONDS)
        .await
        .unwrap_or_else(|e| panic!("count the failures of a name: {e:?}"))
}

/// A login name that holds U+0000 (#2064). PostgreSQL `text` refuses the
/// character, so the stores that read or write a name on the login path must
/// not bind it as sent.
async fn login_name_with_u0000(store: &PostgresCatalogStore, db: &sqlx::PgPool) {

    // Failures are recorded and counted under the name as sent, from the
    // source that sent them.
    let nul = "x\u{0}y";
    for _ in 0..3 {
        store.record_failed_login(nul, Some(SOURCE_IP)).await;
    }
    assert_eq!(failures(&store, nul, SOURCE_IP).await, 3);
    assert_eq!(failures(&store, nul, OTHER_IP).await, 0);

    // Names that differ only in U+0000 or U+0001 are counted apart, and a
    // name without either is stored as itself.
    assert_eq!(failures(&store, "xy", SOURCE_IP).await, 0);
    assert_eq!(failures(&store, "x\u{1}y", SOURCE_IP).await, 0);
    assert_eq!(failures(&store, "x\u{1}\u{1}y", SOURCE_IP).await, 0);
    store.record_failed_login("x\u{1}y", Some(SOURCE_IP)).await;
    store.record_failed_login("plain", Some(SOURCE_IP)).await;
    assert_eq!(failures(&store, "x\u{1}y", SOURCE_IP).await, 1);
    assert_eq!(failures(&store, nul, SOURCE_IP).await, 3);
    let stored: Vec<(String,)> =
        sqlx::query_as("SELECT principal FROM login_attempts WHERE principal = 'plain'")
            .fetch_all(db)
            .await
            .expect("read the rows");
    assert_eq!(stored.len(), 1);

    // The failures of the address count every name, the one with U+0000 too.
    let from_address = store
        .count_ip_failures(SOURCE_IP, WINDOW_SECONDS)
        .await
        .expect("count the failures of the address");
    assert_eq!(from_address, 5);

    // The lookups of a login name answer "no such principal", as for any
    // unknown name, and read nothing.
    assert_eq!(
        store.verify_admin_password(nul, "pw").await.unwrap(),
        None,
        "an admin name with U+0000"
    );
    assert_eq!(store.get_admin_password_hash(nul).await.unwrap(), None);
    assert_eq!(
        store.get_user_password_hash(nul, "someone").await.unwrap(),
        None
    );
    assert_eq!(
        store
            .get_user_password_hash("123456789012", nul)
            .await
            .unwrap(),
        None
    );
    assert!(
        !store
            .verify_iam_user_password(nul, "someone", "pw")
            .await
            .unwrap(),
        "an account id with U+0000"
    );
    assert!(
        !store
            .verify_iam_user_password("123456789012", nul, "pw")
            .await
            .unwrap(),
        "a user name with U+0000"
    );
}

const SOURCE_IP: &str = "192.0.2.20";
const OTHER_IP: &str = "192.0.2.21";
const WINDOW_SECONDS: i64 = 15 * 60;

#[tokio::test]
async fn deleted_principals_and_accounts_leave_nothing() {
    let Some(base) = base_conn() else {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    };
    let db_name = format!(
        "eddb_leftovers_{}",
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
    let db = PgPoolOptions::new()
        .max_connections(2)
        .connect(&format!("{base}/{db_name}"))
        .await
        .expect("connect to the scratch database");
    apply_all_migrations(&db, &db)
        .await
        .expect("apply the crate's migrations");

    let store = PostgresCatalogStore::new(db.clone());
    extenddb_storage::iam_leftovers_conformance::run(&store, "123456789012").await;
    login_name_with_u0000(&store, &db).await;

    drop(store);
    db.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS \"{db_name}\" WITH (FORCE)"
    )))
    .execute(&admin)
    .await
    .expect("drop the scratch database");
    admin.close().await;
}
