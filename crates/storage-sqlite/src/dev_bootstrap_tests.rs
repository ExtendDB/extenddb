// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The admin variables at the server's development bootstrap
//! (`SqliteEngine::bootstrap_dev_rows`): an admin that exists is left as it
//! is, whatever the variables hold, and an admin that is written needs
//! variables that pass the management API's checks.

use std::ffi::OsString;

use crate::SqliteEngine;
use crate::server_backend::DevBootstrapError;

async fn engine() -> SqliteEngine {
    let engine = SqliteEngine::new(":memory:", 2, "us-east-1", 409_600)
        .await
        .expect("engine");
    crate::migrations::apply_for_tests(&engine.pool).await;
    engine
}

async fn add_admin(engine: &SqliteEngine, name: &str) {
    sqlx::query("INSERT INTO admin_users (admin_name, password_hash) VALUES (?, 'not-a-hash')")
        .bind(name)
        .execute(&engine.pool)
        .await
        .expect("insert admin");
}

async fn admin_names(engine: &SqliteEngine) -> Vec<String> {
    sqlx::query_scalar("SELECT admin_name FROM admin_users ORDER BY admin_name")
        .fetch_all(&engine.pool)
        .await
        .expect("admin names")
}

fn os(value: &str) -> Option<OsString> {
    Some(OsString::from(value))
}

#[cfg(unix)]
fn not_utf8() -> Option<OsString> {
    use std::os::unix::ffi::OsStringExt;
    Some(OsString::from_vec(vec![b'o', 0xff, b's']))
}

/// The values, built at run time, that the management API refuses.
fn refused_values() -> Vec<(&'static str, Option<OsString>, Option<OsString>)> {
    vec![
        ("name with a dot", os("ops.admin"), None),
        ("65 character name", os(&"a".repeat(65)), None),
        ("73 byte password", os("ops"), os(&"p".repeat(73))),
        ("80 byte password", None, os(&"p".repeat(80))),
    ]
}

/// On a database that already holds the admin the variables name, the start
/// reads them as it did before the checks: it writes nothing and refuses
/// nothing.
#[tokio::test]
async fn an_admin_that_exists_is_left_alone_whatever_the_variables_hold() {
    for (case, user, password) in refused_values() {
        let engine = engine().await;
        let name = user
            .as_ref()
            .and_then(|u| u.to_str())
            .unwrap_or("admin")
            .to_owned();
        add_admin(&engine, &name).await;
        let started = engine.bootstrap_dev_rows(user, password).await;
        assert!(matches!(started, Ok(None)), "{case}: {started:?}");
        assert_eq!(admin_names(&engine).await, vec![name], "{case}");
    }
}

/// With no admin to write, the same values are refused with the text the
/// management API's checks give, and no admin row is written.
#[tokio::test]
async fn an_admin_that_is_missing_is_not_written_from_a_refused_value() {
    for (case, user, password) in refused_values() {
        let engine = engine().await;
        let started = engine.bootstrap_dev_rows(user, password).await;
        let Err(DevBootstrapError::Refused(message)) = started else {
            panic!("{case}: {started:?}");
        };
        assert!(message.contains(" is not valid: "), "{case}: {message}");
        assert!(admin_names(&engine).await.is_empty(), "{case}");
    }
}

/// A value that is not valid UTF-8 names no admin, as before. It is read as
/// unset when the admin `admin` exists, and refused when it is to be written.
#[cfg(unix)]
#[tokio::test]
async fn a_value_that_is_not_utf8_is_refused_only_where_an_admin_is_written() {
    let engine = engine().await;
    add_admin(&engine, "admin").await;
    let started = engine.bootstrap_dev_rows(not_utf8(), not_utf8()).await;
    assert!(matches!(started, Ok(None)), "{started:?}");

    for (user, password, text) in [
        (
            not_utf8(),
            None,
            "EXTENDDB_ADMIN_USER must contain valid UTF-8",
        ),
        (
            None,
            not_utf8(),
            "EXTENDDB_ADMIN_PASSWORD must contain valid UTF-8",
        ),
    ] {
        let engine = self::engine().await;
        let started = engine.bootstrap_dev_rows(user, password).await;
        let Err(DevBootstrapError::Refused(message)) = started else {
            panic!("{started:?}");
        };
        assert_eq!(message, text);
        assert!(admin_names(&engine).await.is_empty());
    }
}

/// Valid values still write the admin, and an unset or empty pair writes the
/// generated `admin`.
#[tokio::test]
async fn valid_values_still_write_the_admin() {
    let engine = engine().await;
    let password: String = ["Made", "up", "pw", "1"].join("-");
    let started = engine.bootstrap_dev_rows(os("ops_1"), os(&password)).await;
    assert!(matches!(started, Ok(None)), "{started:?}");
    assert_eq!(admin_names(&engine).await, vec!["ops_1".to_owned()]);

    for (user, password) in [(None, None), (os(""), os(""))] {
        let engine = self::engine().await;
        let generated = engine
            .bootstrap_dev_rows(user, password)
            .await
            .expect("bootstrap");
        assert_eq!(generated.map(|p| p.len()), Some(24));
        assert_eq!(admin_names(&engine).await, vec!["admin".to_owned()]);
    }
}
