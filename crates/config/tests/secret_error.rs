// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A config file that does not parse is refused without printing the line
//! (issue #1441).
//!
//! `serve` loads the file with the `config` crate, whose message quotes the
//! line the syntax error is on. That line can hold a password or a connection
//! string.

const SECRET: &str = "sentinel-secret-1441";

fn load_error(content: &str) -> String {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join("extenddb.toml");
    std::fs::write(&path, content).expect("write config");
    match extenddb_config::load(path.to_str().expect("utf-8 path")) {
        Ok(_) => panic!("the config must be refused"),
        Err(e) => format!("{e:#} / {e:?}"),
    }
}

#[test]
fn syntax_error_on_a_secret_line_names_the_line_and_not_its_text() {
    for line in [
        format!("password = \"{SECRET}\n"),
        format!("password = {SECRET}\n"),
        format!("password = \"{SECRET}\" junk\n"),
        format!("connection_string = \"postgresql://u:{SECRET}@h:5432/d\n"),
    ] {
        let message = load_error(&format!("[storage.x]\n{line}"));
        assert!(
            !message.contains(SECRET),
            "the error carries the secret: {message}"
        );
        assert!(message.contains("line 2,"), "{message}");
        assert!(message.contains("extenddb.toml"), "{message}");
    }
}

#[test]
fn syntax_error_on_a_line_without_a_secret_still_names_the_line() {
    let message = load_error("[server]\nport = \"x\n");
    assert!(message.contains("line 2,"), "{message}");
}
