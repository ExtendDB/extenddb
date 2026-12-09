// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `extenddb serve` on PostgreSQL prints a `storage: postgres (...)` line
//! before it connects. That line shows the connection string with its
//! password hidden, whatever the form of the string: a URL whose password
//! holds `@` and `:`, a URL whose secret query key holds a tab, line feed or
//! carriage return, or a value that is no URL, libpq's `key=value` form
//! included.
//! No PostgreSQL server is needed: the line is printed before the first
//! connection.

#![cfg(feature = "postgres")]

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

const SECRET: &str = "SENTINEL7771441";

/// The directory of the command's config, removed when the test ends.
struct ConfigDir(PathBuf);

impl Drop for ConfigDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Run `serve` with `connection_string` in the config file, or in the
/// environment when `in_env`, and return the `storage:` line it printed.
fn storage_line(connection_string: &str, in_env: bool) -> String {
    let dir = std::env::temp_dir().join(format!(
        "extenddb-banner-{}-{}",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let _cleanup = ConfigDir(dir.clone());
    let config = dir.join("extenddb.toml");
    let body = if in_env {
        "[storage.postgres]\n".to_owned()
    } else {
        format!("[storage.postgres]\nconnection_string = {connection_string:?}\n")
    };
    std::fs::write(&config, body).unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_extenddb"));
    command
        .arg("serve")
        .arg("--foreground")
        .arg("-p")
        .arg("0")
        .arg("--config")
        .arg(&config)
        .current_dir(&dir)
        .env("HOME", &dir)
        .env_remove("EXTENDDB__STORAGE__POSTGRES__CONNECTION_STRING")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if in_env {
        command.env(
            "EXTENDDB__STORAGE__POSTGRES__CONNECTION_STRING",
            connection_string,
        );
    }
    let mut child = command.spawn().unwrap();
    let mut readers = Vec::new();
    let (tx, rx) = mpsc::channel::<String>();
    for stream in [
        Box::new(child.stdout.take().unwrap()) as Box<dyn std::io::Read + Send>,
        Box::new(child.stderr.take().unwrap()),
    ] {
        let tx = tx.clone();
        readers.push(std::thread::spawn(move || {
            for line in BufReader::new(stream).lines().map_while(Result::ok) {
                let _ = tx.send(line);
            }
        }));
    }
    drop(tx);
    let mut printed = Vec::new();
    let mut found = None;
    while let Ok(line) = rx.recv_timeout(Duration::from_secs(30)) {
        if line.trim_start().starts_with("storage:") {
            found = Some(line.clone());
        }
        printed.push(line);
        if found.is_some() {
            break;
        }
    }
    let _ = child.kill();
    let _ = child.wait();
    while let Ok(line) = rx.recv_timeout(Duration::from_millis(500)) {
        printed.push(line);
    }
    let all = printed.join("\n");
    assert!(!all.contains(SECRET), "the password was printed:\n{all}");
    found.unwrap_or_else(|| panic!("no storage line:\n{all}"))
}

#[test]
fn a_url_password_that_holds_at_and_colon_is_hidden() {
    let line = storage_line(
        &format!("postgresql://u:pa@ss:{SECRET}@h.invalid:5432/d"),
        false,
    );
    assert_eq!(
        line.trim(),
        "storage: postgres (postgresql://u:***@h.invalid:5432/d)"
    );
}

#[test]
fn a_url_that_no_url_parser_accepts_is_hidden() {
    let line = storage_line(
        &format!("postgresql://u:SE/{SECRET}@h1.invalid:5432,h2.invalid:5432/d?sslmode=require"),
        false,
    );
    assert_eq!(
        line.trim(),
        "storage: postgres (postgresql://u:***@h1.invalid:5432,h2.invalid:5432/d?sslmode=require)"
    );
}

#[test]
fn a_socket_url_password_parameter_is_hidden() {
    let line = storage_line(
        &format!("postgresql:///d?host=/tmp&password={SECRET}"),
        false,
    );
    assert_eq!(
        line.trim(),
        "storage: postgres (postgresql:///d?host=/tmp&password=***)"
    );
}

#[test]
fn a_query_password_after_a_url_password_is_hidden() {
    let line = storage_line(
        &format!("postgresql://u:PW@h.invalid/d?sslmode=require&password={SECRET}"),
        false,
    );
    assert_eq!(
        line.trim(),
        "storage: postgres (postgresql://u:***@h.invalid/d?sslmode=require&password=***)"
    );
}

#[test]
fn a_secret_key_split_by_a_tab_or_line_break_is_hidden() {
    for (key, shown) in [
        ("pass\tword", "password"),
        ("pass\nword", "password"),
        ("password\r", "password"),
        ("\tpassword", "password"),
        ("ssl\npass\rword", "sslpassword"),
    ] {
        let line = storage_line(
            &format!("postgresql://u@h.invalid/d?sslmode=require&{key}={SECRET}"),
            false,
        );
        assert_eq!(
            line.trim(),
            format!("storage: postgres (postgresql://u@h.invalid/d?sslmode=require&{shown}=***)"),
            "{key:?}"
        );
    }
}

#[test]
fn a_keyword_form_string_is_not_shown() {
    let line = storage_line(&format!("host=127.0.0.1 user=edb password={SECRET}"), false);
    assert_eq!(line.trim(), "storage: postgres (***)");
}

#[test]
fn a_string_of_neither_form_from_the_environment_is_not_shown() {
    let line = storage_line(SECRET, true);
    assert_eq!(line.trim(), "storage: postgres (***)");
}
