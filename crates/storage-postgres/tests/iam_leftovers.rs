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

const SOURCE_IP: &str = "192.0.2.20";
const OTHER_IP: &str = "192.0.2.21";
const WINDOW_SECONDS: i64 = 15 * 60;

/// A password made for this run, so no password is written in the file.
fn fresh_password() -> String {
    format!("pw-{}", uuid::Uuid::new_v4().simple())
}

async fn failures(store: &PostgresCatalogStore, principal: &str, source_ip: &str) -> i64 {
    store
        .count_principal_failures(principal, source_ip, WINDOW_SECONDS)
        .await
        .unwrap_or_else(|e| panic!("count the failures of a name: {e:?}"))
}

/// A login name that holds U+0000 (#2064). `PostgreSQL` `text` refuses the
/// character, so the stores that read or write a name on the login path must
/// not bind it as sent.
async fn login_name_with_u0000(store: &PostgresCatalogStore, db: &sqlx::PgPool) {
    // Failures are recorded and counted under the name as sent, from the
    // source that sent them.
    let nul = "x\u{0}y";
    for _ in 0..3 {
        store.record_failed_login(nul, Some(SOURCE_IP)).await;
    }
    assert_eq!(failures(store, nul, SOURCE_IP).await, 3);
    assert_eq!(failures(store, nul, OTHER_IP).await, 0);

    // Names that differ only in U+0000 or U+0001 are counted apart, and a
    // name without either is stored as itself.
    assert_eq!(failures(store, "xy", SOURCE_IP).await, 0);
    assert_eq!(failures(store, "x\u{1}y", SOURCE_IP).await, 0);
    assert_eq!(failures(store, "x\u{1}\u{1}y", SOURCE_IP).await, 0);
    store.record_failed_login("x\u{1}y", Some(SOURCE_IP)).await;
    store.record_failed_login("plain", Some(SOURCE_IP)).await;
    assert_eq!(failures(store, "x\u{1}y", SOURCE_IP).await, 1);
    assert_eq!(failures(store, nul, SOURCE_IP).await, 3);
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

    // A password made for this run, for names that do not exist.
    let pw = fresh_password();

    // The lookups of a login name answer "no such principal", as for any
    // unknown name, and read nothing.
    assert_eq!(
        store.verify_admin_password(nul, &pw).await.unwrap(),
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
            .verify_iam_user_password(nul, "someone", &pw)
            .await
            .unwrap(),
        "an account id with U+0000"
    );
    assert!(
        !store
            .verify_iam_user_password("123456789012", nul, &pw)
            .await
            .unwrap(),
        "a user name with U+0000"
    );
}

/// A real name with U+0000 added is refused with its own correct password.
/// Dropping the character before the lookup would sign it in.
async fn real_name_with_u0000_and_its_password(store: &PostgresCatalogStore) {
    let pw = fresh_password();
    let hash = bcrypt::hash(&pw, 4).expect("hash a password made for this run");
    store
        .create_admin("real-admin", &hash)
        .await
        .expect("create an admin");
    store
        .create_account("210987654321", "real-account")
        .await
        .expect("create an account");
    store
        .create_user("210987654321", "real-user", Some(&hash))
        .await
        .expect("create a user");
    assert_eq!(
        store
            .verify_admin_password("real-admin", &pw)
            .await
            .unwrap(),
        Some(true)
    );
    assert!(
        store
            .verify_iam_user_password("210987654321", "real-user", &pw)
            .await
            .unwrap()
    );
    for name in ["real-admin\u{0}", "\u{0}real-admin", "real\u{0}-admin"] {
        assert_eq!(
            store.verify_admin_password(name, &pw).await.unwrap(),
            None,
            "admin name {name:?} with its correct password"
        );
        assert_eq!(store.get_admin_password_hash(name).await.unwrap(), None);
    }
    for (case, account, user) in [
        (
            "U+0000 after the user name",
            "210987654321",
            "real-user\u{0}",
        ),
        (
            "U+0000 inside the user name",
            "210987654321",
            "real\u{0}-user",
        ),
        (
            "U+0000 after the account id",
            "210987654321\u{0}",
            "real-user",
        ),
        (
            "U+0000 before the account id",
            "\u{0}210987654321",
            "real-user",
        ),
    ] {
        assert!(
            !store
                .verify_iam_user_password(account, user, &pw)
                .await
                .unwrap(),
            "{case} with its correct password"
        );
        assert_eq!(
            store.get_user_password_hash(account, user).await.unwrap(),
            None
        );
    }
}

/// A scratch database with the crate's migrations applied.
struct Scratch {
    admin: sqlx::PgPool,
    db: sqlx::PgPool,
    name: String,
}

async fn scratch(base: &str) -> Scratch {
    let name = format!(
        "eddb_leftovers_{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!("{base}/postgres"))
        .await
        .expect("connect to the postgres maintenance database");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
        .execute(&admin)
        .await
        .expect("create the scratch database");
    let db = PgPoolOptions::new()
        .max_connections(2)
        .connect(&format!("{base}/{name}"))
        .await
        .expect("connect to the scratch database");
    apply_all_migrations(&db, &db)
        .await
        .expect("apply the crate's migrations");
    Scratch { admin, db, name }
}

async fn finish(s: Scratch) {
    s.db.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS \"{}\" WITH (FORCE)",
        s.name
    )))
    .execute(&s.admin)
    .await
    .expect("drop the scratch database");
    s.admin.close().await;
}

#[tokio::test]
async fn deleted_principals_and_accounts_leave_nothing() {
    let Some(base) = base_conn() else {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    };
    let s = scratch(&base).await;
    let store = PostgresCatalogStore::new(s.db.clone());
    extenddb_storage::iam_leftovers_conformance::run(&store, "123456789012").await;
    drop(store);
    finish(s).await;
}

#[tokio::test]
async fn a_login_name_with_u0000_is_counted_and_names_nobody() {
    let Some(base) = base_conn() else {
        eprintln!("SKIP: EXTENDDB_TEST_PG_CONNECTION_STRING is not set");
        return;
    };
    let s = scratch(&base).await;
    let store = PostgresCatalogStore::new(s.db.clone());
    login_name_with_u0000(&store, &s.db).await;
    real_name_with_u0000_and_its_password(&store).await;
    drop(store);
    finish(s).await;
}
