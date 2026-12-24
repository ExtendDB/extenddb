// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A config file error does not print the password or connection string
//! (issue #1441).
//!
//! `init` reads the config file, and a TOML syntax error or a value of the
//! wrong type used to be printed with the text of the line or the value. The
//! tests use sentinel secrets and fail if a sentinel appears in an error.
//! None needs a running MongoDB.

use extenddb_storage_mongodb::{MongoBootstrapper, MongoStorageConfig, backend};

use extenddb_storage::config_secret_support::{ConfigFile, NUMBER, SECRET, assert_clean, both};

const SECTION: &str = "[storage.mongodb]\n";

async fn init_error(name: &str, content: &str) -> String {
    let file = ConfigFile::new(name, content);
    match MongoBootstrapper::from_config(file.path(), &[]).await {
        Ok(_) => panic!("the config must be refused"),
        Err(e) => both(&e, &e),
    }
}

/// A syntax error on the `connection_string` line names the line and not its text.
#[tokio::test]
async fn init_syntax_error_on_the_connection_string_line_has_no_secret() {
    let url = format!("mongodb://u:{SECRET}@127.0.0.1:27017/");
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
        "connection_string = \"mongodb://u:{SECRET}@h:27017/\"\nmax_connections = 7\n"
    ))
    .expect("table");
    let config: MongoStorageConfig = table.try_into().expect("config");
    let shown = format!("{config:?} {config:#?}");
    assert_clean(&shown);
    assert!(shown.contains("<redacted>"), "{shown}");
    assert!(shown.contains("max_connections"), "{shown}");
}

/// `destroy` prints the endpoint the bootstrapper reports. A connection string
/// with a password shows its user and not the password.
#[tokio::test]
async fn destroy_endpoint_has_no_password() {
    use extenddb_storage::bootstrapper::Bootstrapper;

    let url = format!(
        "mongodb://alice:{SECRET}@127.0.0.1:1/?serverSelectionTimeoutMS=300&connectTimeoutMS=300"
    );
    let file = ConfigFile::new(
        "endpoint",
        &format!("{SECTION}connection_string = \"{url}\"\n"),
    );
    let bootstrapper = MongoBootstrapper::from_config(file.path(), &[])
        .await
        .expect("the driver connects lazily");
    let endpoint = bootstrapper.endpoint_info();
    assert_clean(&endpoint);
    assert!(endpoint.contains("alice"), "{endpoint}");
    assert!(endpoint.contains("127.0.0.1:1"), "{endpoint}");
}

/// A URI with no credentials, whose query holds `:` and an `@` written as
/// `%40`, is printed as configured, and one with credentials loses only the
/// password. A raw `@` after the first `?` reads as the end of a password
/// that holds a `?` (and an `@`, when one stands before the `?` too), and
/// such a string is refused without being shown.
#[tokio::test]
async fn destroy_endpoint_keeps_a_query_that_holds_an_at_sign() {
    use extenddb_storage::bootstrapper::Bootstrapper;

    for (url, shown) in [
        (
            "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=300&connectTimeoutMS=300&appName=x:y%40z"
                .to_owned(),
            "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=300&connectTimeoutMS=300&appName=x:y%40z"
                .to_owned(),
        ),
        (
            format!(
                "mongodb://alice:p%40{SECRET}@127.0.0.1:1/?serverSelectionTimeoutMS=300&appName=x:y%40z"
            ),
            "mongodb://alice:<redacted>@127.0.0.1:1/?serverSelectionTimeoutMS=300&appName=x:y%40z"
                .to_owned(),
        ),
    ] {
        let file = ConfigFile::new(
            "endpoint-query",
            &format!("{SECTION}connection_string = \"{url}\"\n"),
        );
        let bootstrapper = MongoBootstrapper::from_config(file.path(), &[])
            .await
            .expect("the driver connects lazily");
        let endpoint = bootstrapper.endpoint_info();
        assert_clean(&endpoint);
        assert_eq!(endpoint, shown);
    }
    let file = ConfigFile::new(
        "endpoint-query-raw-at",
        &format!(
            "{SECTION}connection_string = \"mongodb://u:27017/db?appName={SECRET}@127.0.0.1:1/\"\n"
        ),
    );
    let Err(error) = MongoBootstrapper::from_config(file.path(), &[]).await else {
        panic!("a raw `@` only after the first `?` was accepted");
    };
    let error = error.to_string();
    assert_clean(&error);
    assert!(
        error.contains("holds an `@` only after its first `?`"),
        "{error}"
    );
    let file = ConfigFile::new(
        "endpoint-query-raw-at-both",
        &format!(
            "{SECTION}connection_string = \"mongodb://alice:p%40{SECRET}@127.0.0.1:1/?appName=x:y@z\"\n"
        ),
    );
    let Err(error) = MongoBootstrapper::from_config(file.path(), &[]).await else {
        panic!("a raw `@` both before and after the first `?` was accepted");
    };
    let error = error.to_string();
    assert_clean(&error);
    assert!(
        error.contains("holds an `@` both before and after its first `?`"),
        "{error}"
    );
}

/// The migration target holds the connection string and does not print it.
#[test]
fn debug_of_the_migration_target_hides_the_connection_string() {
    let target = extenddb_storage_mongodb::migrations::MongoTarget::new(format!(
        "mongodb://alice:{SECRET}@h:27017/"
    ));
    assert_clean(&format!("{target:?} {target:#?}"));
}
