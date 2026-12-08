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

/// A URI with no credentials, whose query holds `@` and `:`, is printed as
/// configured, and one with credentials loses only the password.
#[tokio::test]
async fn destroy_endpoint_keeps_a_query_that_holds_an_at_sign() {
    use extenddb_storage::bootstrapper::Bootstrapper;

    for (url, shown) in [
        (
            "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=300&connectTimeoutMS=300&appName=x:y@z"
                .to_owned(),
            "mongodb://127.0.0.1:1/?serverSelectionTimeoutMS=300&connectTimeoutMS=300&appName=x:y@z"
                .to_owned(),
        ),
        (
            format!(
                "mongodb://alice:p%40{SECRET}@127.0.0.1:1/?serverSelectionTimeoutMS=300&appName=x:y@z"
            ),
            "mongodb://alice:<redacted>@127.0.0.1:1/?serverSelectionTimeoutMS=300&appName=x:y@z"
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
}

/// The migration target holds the connection string and does not print it.
#[test]
fn debug_of_the_migration_target_hides_the_connection_string() {
    let target = extenddb_storage_mongodb::migrations::MongoTarget::new(format!(
        "mongodb://alice:{SECRET}@h:27017/"
    ));
    assert_clean(&format!("{target:?} {target:#?}"));
}
