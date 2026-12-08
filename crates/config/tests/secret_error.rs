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
    load_error_in("extenddb.toml", content)
}

fn load_error_in(file_name: &str, content: &str) -> String {
    let dir = tempfile::tempdir().expect("temp dir");
    let path = dir.path().join(file_name);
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

/// `serve` reads JSON, YAML and RON config files by extension. A syntax error
/// in one keeps the kind and the position that 1.1.0 printed, and not the
/// text of the file.
#[test]
fn json_syntax_error_keeps_its_kind_and_position() {
    let message = load_error_in(
        "extenddb.json",
        &format!("{{\"storage\": {{\"password\": \"{SECRET}\" \"x\": 1}}}}"),
    );
    assert!(!message.contains(SECRET), "{message}");
    assert!(
        message.contains("expected `,` or `}` at line 1 column 49"),
        "{message}"
    );
    assert!(message.contains("extenddb.json"), "{message}");
}

#[test]
fn yaml_syntax_error_keeps_its_kind_and_position() {
    let message = load_error_in(
        "extenddb.yaml",
        &format!("storage:\n  password: {SECRET}\n  key: [unclosed\nnext: 1\n"),
    );
    assert!(!message.contains(SECRET), "{message}");
    assert!(message.contains(" line 4 column "), "{message}");
    assert!(message.contains(" at byte "), "{message}");
    assert!(message.contains("extenddb.yaml"), "{message}");
}

/// The scanner's message for a character it does not expect names the
/// character, and for a duplicated key names the key.
#[test]
fn yaml_message_that_repeats_the_file_does_not() {
    let message = load_error_in(
        "extenddb.yml",
        &format!("password: {SECRET}\n@{SECRET}: 1\n"),
    );
    assert!(!message.contains(SECRET), "{message}");
    assert!(!message.contains("`@'"), "{message}");
    assert!(
        message.contains("unexpected character at byte"),
        "{message}"
    );
    assert!(message.contains(" line 2 column 1"), "{message}");

    let message = load_error_in("extenddb.yaml", &format!("{SECRET}: 1\n{SECRET}: 2\n"));
    assert!(!message.contains(SECRET), "{message}");
    assert!(
        message.contains("duplicated key in mapping at byte"),
        "{message}"
    );
}

#[test]
fn ron_syntax_error_keeps_its_kind_and_position() {
    let message = load_error_in(
        "extenddb.ron",
        &format!("{{\"storage\": {{\"password\": \"{SECRET}\" \"x\": 1}}}}"),
    );
    assert!(!message.contains(SECRET), "{message}");
    assert!(message.contains("1:49: Expected comma"), "{message}");
    assert!(message.contains("extenddb.ron"), "{message}");

    // An unexpected byte is quoted by the parser; only the position stays.
    let message = load_error_in(
        "extenddb.ron",
        &format!("{{\"password\": \"{SECRET}\", ^}}"),
    );
    assert!(!message.contains(SECRET), "{message}");
    assert!(!message.contains('^'), "{message}");
    assert!(
        message.contains("1:38: syntax error (the text is not shown)"),
        "{message}"
    );
}

/// JSON5 quotes the offending line, so it keeps the fixed text.
#[test]
fn json5_syntax_error_does_not_quote_the_line() {
    let message = load_error_in(
        "extenddb.json5",
        &format!("{{ password: \"{SECRET}\" x: 1 }}"),
    );
    assert!(!message.contains(SECRET), "{message}");
    assert!(message.contains("the line is not shown"), "{message}");
}
