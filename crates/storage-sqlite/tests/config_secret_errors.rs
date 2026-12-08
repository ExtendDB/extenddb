// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A config file error does not print the password or connection string
//! (issue #1441).
//!
//! `init` reads the config file, and a TOML syntax error or a value of the
//! wrong type used to be printed with the text of the line or the value. The
//! tests use sentinel secrets and fail if a sentinel appears in an error.
//! None needs a running SQLite.

use extenddb_storage_sqlite::SqliteBootstrapper;

use extenddb_storage::config_secret_support::{ConfigFile, SECRET, assert_clean, both};

/// `init` parses the whole file, so a syntax error beside another section's
/// password line must not print that line.
#[tokio::test]
async fn init_syntax_error_on_a_password_line_has_no_secret() {
    let content =
        format!("[storage.sqlite]\npath = \":memory:\"\n[other]\npassword = \"{SECRET}\n");
    let file = ConfigFile::new("password-line", &content);
    let message = match SqliteBootstrapper::from_config(file.path(), &[]).await {
        Ok(_) => panic!("the config must be refused"),
        Err(e) => both(&e, &e),
    };
    assert_clean(&message);
    assert!(message.contains("line 4"), "{message}");
}
