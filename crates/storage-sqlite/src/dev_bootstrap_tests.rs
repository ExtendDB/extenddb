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

/// A value that is not valid UTF-8 names no admin, as before. A start that
/// finds an admin writes none and starts, and refuses the value only where an
/// admin is to be written.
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

/// A start on a database that holds an admin writes no other admin, whether
/// the variables name another admin, are unset or are empty (#2073). The
/// admin the first start wrote stays the only one.
#[tokio::test]
async fn a_start_that_finds_an_admin_writes_no_other_admin() {
    let password: String = ["Made", "up", "pw", "2"].join("-");
    for (case, user, password) in [
        ("another name", os("ops_2"), os(&password)),
        ("another name, no password", os("ops_2"), None),
        ("the default name", os("admin"), None),
        ("unset", None, None),
        ("empty", os(""), os("")),
        ("a name the checks refuse", os("ops.admin"), None),
        (
            "a password the checks refuse",
            os("ops_2"),
            os(&"p".repeat(73)),
        ),
    ] {
        let engine = engine().await;
        add_admin(&engine, "ops_1").await;
        let started = engine.bootstrap_dev_rows(user, password).await;
        assert!(matches!(started, Ok(None)), "{case}: {started:?}");
        assert_eq!(
            admin_names(&engine).await,
            vec!["ops_1".to_owned()],
            "{case}"
        );
    }
}

/// The warnings such a start logs: one for a name the database does not
/// hold, one for a password that was not applied, and one with the rule for a
/// value the checks refuse. None of them repeats a value, and a variable that
/// names a held admin, or is unset or empty, gives none.
#[test]
fn the_warnings_name_the_variable_and_the_admins_held_and_not_the_value() {
    use crate::server_backend::kept_admin_warnings;
    use std::ffi::OsStr;

    let one = vec!["ops_1".to_owned()];
    let two = vec!["ops_1".to_owned(), "ops_3".to_owned()];
    let warn = |user: Option<&str>, password: Option<&str>, admins: &[String]| {
        kept_admin_warnings(user.map(OsStr::new), password.map(OsStr::new), admins)
    };
    let password: String = ["Made", "up", "pw", "3"].join("-");

    let warnings = warn(Some("ops_2"), None, &one);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].starts_with("EXTENDDB_ADMIN_USER names no admin of this database"),
        "{warnings:?}"
    );
    assert!(
        warnings[0].contains("holds the admin ops_1."),
        "{warnings:?}"
    );
    let warnings = warn(Some("ops_2"), None, &two);
    assert!(
        warnings[0].contains("holds the admins ops_1, ops_3."),
        "{warnings:?}"
    );

    let warnings = warn(Some("ops_1"), Some(&password), &one);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    assert!(
        warnings[0].starts_with("EXTENDDB_ADMIN_PASSWORD was not applied"),
        "{warnings:?}"
    );

    let long = "p".repeat(80);
    for (user, password, rule) in [
        (
            Some("ops.admin"),
            None,
            "EXTENDDB_ADMIN_USER is not valid: ",
        ),
        (
            None,
            Some(long.as_str()),
            "EXTENDDB_ADMIN_PASSWORD is not valid: ",
        ),
    ] {
        let warnings = warn(user, password, &one);
        let refusal = warnings.last().expect("a warning");
        assert!(refusal.starts_with(rule), "{warnings:?}");
        assert!(
            refusal.ends_with("so the server starts and writes no admin."),
            "{warnings:?}"
        );
    }

    for (user, password) in [
        (Some("ops_2"), Some(password.as_str())),
        (Some("ops.admin"), Some(long.as_str())),
    ] {
        for warning in warn(user, password, &one) {
            assert!(!warning.contains(user.unwrap()), "{warning}");
            assert!(!warning.contains(password.unwrap()), "{warning}");
        }
    }

    let forged = vec!["nl\nFORGED ERROR".to_owned()];
    let warnings = warn(Some("ops_2"), None, &forged);
    assert!(!warnings[0].contains('\n'), "{warnings:?}");
    assert!(
        warnings[0].contains("holds the admin nl\\nFORGED ERROR."),
        "{warnings:?}"
    );

    for (user, password) in [(Some("ops_3"), None), (Some(""), Some("")), (None, None)] {
        assert_eq!(warn(user, password, &two), Vec::<String>::new());
    }
}
