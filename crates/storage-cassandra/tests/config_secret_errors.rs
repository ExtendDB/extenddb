// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A config file error does not print the password or connection string
//! (issue #1441).
//!
//! `init` reads the config file, and a TOML syntax error or a value of the
//! wrong type used to be printed with the text of the line or the value. The
//! tests use sentinel secrets and fail if a sentinel appears in an error.
//! None needs a running Cassandra.

use extenddb_storage_cassandra::{CassandraBootstrapper, CassandraStorageConfig, backend};

use extenddb_storage::config_secret_support::{ConfigFile, NUMBER, SECRET, assert_clean, both};

const SECTION: &str = "[storage.cassandra]\ncontact_points = [\"h:9042\"]\n";

async fn init_error(name: &str, content: &str) -> String {
    let file = ConfigFile::new(name, content);
    match CassandraBootstrapper::from_config(file.path(), &[]).await {
        Ok(_) => panic!("the config must be refused"),
        Err(e) => both(&e, &e),
    }
}

/// A syntax error on the `password` line names the line and not its text.
#[tokio::test]
async fn init_syntax_error_on_the_password_line_has_no_secret() {
    for (name, line) in [
        ("unterminated", format!("password = \"{SECRET}\n")),
        ("bare", format!("password = {SECRET}\n")),
        ("junk", format!("password = \"{SECRET}\" junk\n")),
    ] {
        let message = init_error(name, &format!("{SECTION}{line}")).await;
        assert_clean(&message);
        assert!(message.contains("line 3"), "{message}");
    }
}

/// An unclosed array makes the parser report the next line, which holds the
/// password.
#[tokio::test]
async fn init_syntax_error_reported_on_the_password_line_has_no_secret() {
    let content =
        format!("[storage.cassandra]\ncontact_points = [\"h:9042\"\npassword = \"{SECRET}\"\n");
    let message = init_error("unclosed", &content).await;
    assert_clean(&message);
    assert!(message.contains("line 3"), "{message}");
}

/// A password of the wrong type is refused with the key name and no value.
#[tokio::test]
async fn init_password_of_the_wrong_type_has_no_value() {
    let message = init_error("number", &format!("{SECTION}password = {NUMBER}\n")).await;
    assert_clean(&message);
    assert!(message.contains("password"), "{message}");
    assert!(message.contains("expected a string"), "{message}");
}

/// `serve` reads the section through the backend's own deserializer.
#[test]
fn serve_password_of_the_wrong_type_has_no_value() {
    let table: toml::Table = toml::from_str(&format!(
        "contact_points = [\"h:9042\"]\npassword = {NUMBER}\n"
    ))
    .expect("table");
    let message = match (backend().storage_config)(&table) {
        Ok(_) => panic!("the section must be refused"),
        Err(e) => e,
    };
    assert_clean(&message);
    assert!(message.contains("password"), "{message}");
}

/// The password and the connection string built from it stay out of `{:?}`.
#[test]
fn debug_of_the_config_hides_the_password() {
    let table: toml::Table = toml::from_str(&format!(
        "contact_points = [\"h:9042\"]\nusername = \"u\"\npassword = \"{SECRET}\"\n"
    ))
    .expect("table");
    let mut config: CassandraStorageConfig = table.try_into().expect("config");
    config.ensure_cached_connection_string();
    assert!(
        config
            .cached_connection_string
            .as_deref()
            .is_some_and(|c| c.contains(SECRET))
    );
    let shown = format!("{config:?} {config:#?}");
    assert_clean(&shown);
    assert!(shown.contains("<redacted>"), "{shown}");
    assert!(shown.contains("contact_points"), "{shown}");
}
