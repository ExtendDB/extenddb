// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A config file error does not print the password or connection string
//! (issue #1441).
//!
//! `init` reads the config file, and a TOML syntax error or a value of the
//! wrong type used to be printed with the text of the line or the value. The
//! tests use sentinel secrets and fail if a sentinel appears in an error.
//! None needs a running PostgreSQL.

use extenddb_storage_postgres::{PostgresBootstrapper, PostgresStorageConfig, backend};

/// A secret that sits in a quoted string.
const SECRET: &str = "sentinel-secret-1441";
/// A secret that TOML reads as a number.
const NUMBER: &str = "7771441";

/// A config file that is removed when the test ends.
struct ConfigFile(std::path::PathBuf);

impl ConfigFile {
    fn new(name: &str, content: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("extenddb-1441-{}-{name}.toml", std::process::id()));
        std::fs::write(&path, content).expect("write config");
        Self(path)
    }

    fn path(&self) -> &str {
        self.0.to_str().expect("utf-8 path")
    }
}

impl Drop for ConfigFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Both forms of the error, as `init` prints (`Display`) and as a log line
/// with `{:?}` prints it.
fn both(error: &impl std::fmt::Display, debug: &impl std::fmt::Debug) -> String {
    format!("{error} / {debug:?}")
}

fn assert_clean(message: &str) {
    assert!(
        !message.contains(SECRET),
        "the error carries the secret: {message}"
    );
    assert!(
        !message.contains(NUMBER),
        "the error carries the number: {message}"
    );
}

const SECTION: &str = "[storage.postgres]\n";

async fn init_error(name: &str, content: &str) -> String {
    let file = ConfigFile::new(name, content);
    match PostgresBootstrapper::from_config(file.path(), &[]).await {
        Ok(_) => panic!("the config must be refused"),
        Err(e) => both(&e, &e),
    }
}

/// A syntax error on the `connection_string` line names the line and not its text.
#[tokio::test]
async fn init_syntax_error_on_the_connection_string_line_has_no_secret() {
    let url = format!("postgresql://u:{SECRET}@h:5432/d");
    for (name, line) in [
        ("unterminated", format!("connection_string = \"{url}\n")),
        ("bare", format!("connection_string = {url}\n")),
        ("junk", format!("connection_string = \"{url}\" junk\n")),
    ] {
        let message = init_error(name, &format!("{SECTION}{line}")).await;
        assert_clean(&message);
        assert!(message.contains("line 2"), "{message}");
    }
}

/// A connection string of the wrong type is refused with the key name and no value.
#[test]
fn serve_connection_string_of_the_wrong_type_has_no_value() {
    let table: toml::Table =
        toml::from_str(&format!("connection_string = {NUMBER}\n")).expect("table");
    let message = match (backend().storage_config)(&table) {
        Ok(_) => panic!("the section must be refused"),
        Err(e) => e,
    };
    assert_clean(&message);
    assert!(message.contains("connection_string"), "{message}");
    assert!(message.contains("expected a string"), "{message}");
}

/// The connection string stays out of `{:?}`.
#[test]
fn debug_of_the_config_hides_the_connection_string() {
    let table: toml::Table = toml::from_str(&format!(
        "connection_string = \"postgresql://u:{SECRET}@h:5432/d\"\npool_size = 7\n"
    ))
    .expect("table");
    let config: PostgresStorageConfig = table.try_into().expect("config");
    let shown = format!("{config:?} {config:#?}");
    assert_clean(&shown);
    assert!(shown.contains("<redacted>"), "{shown}");
    assert!(shown.contains("pool_size"), "{shown}");
}

/// `PgConnectOptions` prints its password with `{:?}`; the migration target
/// that holds it must not.
#[test]
fn debug_of_the_migration_target_hides_the_password() {
    use sqlx::postgres::PgConnectOptions;

    let options = PgConnectOptions::new().host("h").password(SECRET);
    let mut target = extenddb_storage_postgres::migrations::PostgresTarget::new(options, "data");
    target.data_connection_row = Some(format!("postgresql://u:{SECRET}@h:5432/d"));
    let shown = format!("{target:?} {target:#?}");
    assert_clean(&shown);
    assert!(shown.contains("data_database"), "{shown}");
}
